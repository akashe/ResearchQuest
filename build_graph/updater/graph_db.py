"""Neo4j writes for the updater: schema migration, node upserts, edge upserts."""

import logging
from datetime import date

from neo4j import GraphDatabase, NotificationMinimumSeverity

from . import config

logger = logging.getLogger(__name__)

CONSTRAINT_NAME = "paper_id_unique"
LEGACY_INDEX_NAME = "paper_id_index"


def connect(uri=None, user=None, password=None):
    if not (password or config.NEO4J_PASSWORD):
        raise SystemExit("NEO4J_PASSWORD is not set")
    return GraphDatabase.driver(
        uri or config.NEO4J_URI, auth=(user or config.NEO4J_USER, password or config.NEO4J_PASSWORD),
        connection_timeout=60,
        # id() is deprecated in Neo4j 5 but still the fastest node handle;
        # silence the warning spam.
        notifications_min_severity=NotificationMinimumSeverity.OFF,
    )


def make_run_query(driver):
    def run_query(query, params=None):
        with driver.session() as s:
            return [r.data() for r in s.run(query, params or {})]
    return run_query


def ensure_schema(run_query):
    """Make Paper.id unique so MERGE is safe and fast.

    The original loader only created a plain index (paper_id_index) and
    removed duplicates after loading. A uniqueness constraint can't coexist
    with a plain index on the same property, and can't be created while
    duplicates exist, so: check for duplicates, drop the plain index, create
    the constraint. If duplicates exist, keep the plain index and warn."""
    constraints = run_query("SHOW CONSTRAINTS YIELD name WHERE name = $n RETURN name", {"n": CONSTRAINT_NAME})
    if constraints:
        return "constraint"

    dupes = run_query("""
        MATCH (p:Paper) WITH p.id AS id, count(*) AS c WHERE c > 1
        RETURN count(*) AS dupes
    """)[0]["dupes"]
    if dupes:
        logger.warning(f"{dupes} duplicate Paper.id values exist — keeping the plain index. "
                       "Run remove_duplicate_nodes() from neo4j_operations_mcp.py, then re-run.")
        run_query(f"CREATE INDEX {LEGACY_INDEX_NAME} IF NOT EXISTS FOR (p:Paper) ON (p.id)")
        return "index"

    if run_query("SHOW INDEXES YIELD name WHERE name = $n RETURN name", {"n": LEGACY_INDEX_NAME}):
        logger.info(f"Dropping plain index {LEGACY_INDEX_NAME} to replace it with a uniqueness constraint")
        run_query(f"DROP INDEX {LEGACY_INDEX_NAME}")
    run_query(f"CREATE CONSTRAINT {CONSTRAINT_NAME} IF NOT EXISTS FOR (p:Paper) REQUIRE p.id IS UNIQUE")
    run_query("CALL db.awaitIndexes(600)")
    logger.info(f"Created uniqueness constraint {CONSTRAINT_NAME}")
    return "constraint"


def existing_ids(run_query, ids):
    if not ids:
        return set()
    rows = run_query("UNWIND $ids AS id MATCH (p:Paper {id: id}) RETURN p.id AS id", {"ids": list(ids)})
    return {r["id"] for r in rows}


def passes_prune(year, citation_count, current_year=None, backfill=False):
    """build_graph/prune_data.py's keep_paper() + prune_year, for one paper.

    backfill=True treats the paper as age<=1 (keep unconditionally) as long
    as it has a valid year >= PRUNE_MIN_YEAR. Age is normally computed against
    today, which is correct for a paper discovered this week — but wrong for
    a paper from a stale window being caught up on much later: by the time we
    get to it, it may already have aged past the "keep everything" bracket
    and need citations it hasn't had time to earn yet, even though it would
    have been kept immediately had the updater been running back then. Use
    this for a one-time backfill of a period the graph missed; leave it off
    for the normal weekly run, where "age" and "just discovered" coincide."""
    if year is None:
        return False
    if year < config.PRUNE_MIN_YEAR:
        return False
    if backfill:
        return True
    current_year = current_year or date.today().year
    age = current_year - year
    c = citation_count or 0
    if age <= 1:
        return True
    if age == 2:
        return c > 5
    if age == 3:
        return c > 20
    if age == 4:
        return c > 50
    return c > 100


UPSERT_NODES = """
UNWIND $rows AS row
MERGE (p:Paper {id: row.id})
ON CREATE SET
    p.label = row.label,
    p.abstract = row.abstract,
    p.url = row.url,
    p.year = row.year,
    p.pageRank = 0.0,
    p.added_at = datetime()
SET p.citationCount = row.citationCount,
    p.arxiv_id = row.arxiv_id,
    p.published_date = coalesce(row.published_date, p.published_date),
    p.tldr = coalesce(row.tldr, p.tldr)
"""

UPSERT_EDGES = """
UNWIND $rows AS row
MATCH (a:Paper {id: row[0]})
MATCH (b:Paper {id: row[1]})
MERGE (a)-[:CITES]->(b)
"""


def _batched(rows, n):
    for i in range(0, len(rows), n):
        yield rows[i:i + n]


def upsert_nodes(driver, rows, batch_size=500):
    for chunk in _batched(rows, batch_size):
        with driver.session() as s:
            s.execute_write(lambda tx: tx.run(UPSERT_NODES, rows=chunk).consume())


def upsert_edges(driver, pairs, batch_size=2000):
    """pairs: list of (citing_id, referenced_id). Pairs whose endpoints aren't
    both in the graph are skipped by the MATCHes. Returns edges created."""
    created = 0
    for chunk in _batched([list(p) for p in pairs], batch_size):
        with driver.session() as s:
            summary = s.execute_write(lambda tx: tx.run(UPSERT_EDGES, rows=chunk).consume())
            created += summary.counters.relationships_created
    return created


def graph_counts(run_query):
    # Label/type counts come from Neo4j's count store, so these are instant.
    n = run_query("MATCH (p:Paper) RETURN count(p) AS n")[0]["n"]
    e = run_query("MATCH ()-[r:CITES]->() RETURN count(r) AS e")[0]["e"]
    return n, e
