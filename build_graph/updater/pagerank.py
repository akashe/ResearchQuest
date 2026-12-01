"""Global PageRank computed in this Python process, not in Neo4j.

The 4GB VM can't comfortably run GDS over the whole graph next to Neo4j's own
heap and the Paperverse containers. Here the graph is streamed out of Neo4j
as two integer arrays (~1.1M nodes / ~4.5M edges -> ~100MB), ranked with numpy
in a few seconds, and written back in batches.

Scores are standard PageRank in citation direction (a paper gains rank from
the papers that cite it), then divided by the maximum so they stay in [0, 1]
like the values main.cpp produced. Paperverse and the MCP server only sort by
this property, so the scale matching matters less than the order.
"""

import logging
from array import array

import numpy as np

logger = logging.getLogger(__name__)


def pagerank(src: np.ndarray, dst: np.ndarray, n: int, damping=0.85, tol=1e-10, max_iter=200):
    """src/dst: int arrays of node indices for edges src -> dst (src cites dst)."""
    if n == 0:
        return np.zeros(0)
    out_deg = np.bincount(src, minlength=n).astype(np.float64)
    dangling = out_deg == 0
    inv_out = np.zeros(n)
    inv_out[~dangling] = 1.0 / out_deg[~dangling]
    r = np.full(n, 1.0 / n)
    for it in range(max_iter):
        contrib = r[src] * inv_out[src]
        new = np.bincount(dst, weights=contrib, minlength=n)
        # Papers with no (in-graph) references spread their rank evenly.
        new = damping * (new + r[dangling].sum() / n) + (1.0 - damping) / n
        delta = np.abs(new - r).sum()
        r = new
        if delta < tol:
            logger.info(f"PageRank converged after {it + 1} iterations (L1 delta {delta:.2e})")
            break
    else:
        logger.warning(f"PageRank hit max_iter={max_iter} (L1 delta {delta:.2e})")
    return r


def load_graph(driver, fetch_size=50000):
    """Returns (node_ids, src_idx, dst_idx) using Neo4j internal ids."""
    nodes = array("q")
    with driver.session(fetch_size=fetch_size) as s:
        for rec in s.run("MATCH (p:Paper) RETURN id(p) AS i"):
            nodes.append(rec[0])
    node_ids = np.frombuffer(nodes, dtype=np.int64).copy()
    node_ids.sort()

    src, dst = array("q"), array("q")
    with driver.session(fetch_size=fetch_size) as s:
        for rec in s.run("MATCH (a:Paper)-[:CITES]->(b:Paper) RETURN id(a) AS s, id(b) AS t"):
            src.append(rec[0])
            dst.append(rec[1])
    src = np.searchsorted(node_ids, np.frombuffer(src, dtype=np.int64))
    dst = np.searchsorted(node_ids, np.frombuffer(dst, dtype=np.int64))
    logger.info(f"Loaded graph for PageRank: {len(node_ids)} nodes, {len(src)} edges")
    return node_ids, src, dst


def write_scores(driver, node_ids, scores, batch_size=10000):
    q = "UNWIND $rows AS row MATCH (p:Paper) WHERE id(p) = row[0] SET p.pageRank = row[1]"
    for i in range(0, len(node_ids), batch_size):
        rows = [[int(a), float(b)] for a, b in zip(node_ids[i:i + batch_size], scores[i:i + batch_size])]
        with driver.session() as s:
            s.execute_write(lambda tx: tx.run(q, rows=rows).consume())


def recompute_global_pagerank(driver):
    node_ids, src, dst = load_graph(driver)
    r = pagerank(src, dst, len(node_ids))
    if len(r):
        r = r / r.max()
    write_scores(driver, node_ids, r)
    logger.info("Global pageRank written.")
    return len(node_ids), len(src)
