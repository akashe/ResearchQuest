"""End-to-end test against a real Neo4j + GDS. Wipes the target database.

    NEO4J_TEST_URI=bolt://localhost:7687 NEO4J_TEST_PASSWORD=... pytest tests/test_integration.py

Never point this at the production database.
"""

import copy
import json
import os
import random
from datetime import date

import pytest

from conftest import FIXTURES
from updater import arxiv_oai, graph_db, update_graph
from updater.s2 import S2Client

URI = os.getenv("NEO4J_TEST_URI")
pytestmark = pytest.mark.skipif(not URI, reason="NEO4J_TEST_URI not set")

N_SEED = 20000
TOPIC = "transformer"


@pytest.fixture(scope="module")
def driver():
    d = graph_db.connect(URI, "neo4j", os.getenv("NEO4J_TEST_PASSWORD", "testpassword"))
    yield d
    d.close()


@pytest.fixture(scope="module")
def run_query(driver):
    return graph_db.make_run_query(driver)


def seed_legacy_graph(run_query):
    """A graph shaped like the one load_data_if_missing() creates: CREATE'd
    nodes, a plain (non-unique) index on Paper.id, main.cpp-style pageRank."""
    run_query("MATCH ()-[r]->() CALL { WITH r DELETE r } IN TRANSACTIONS OF 50000 ROWS")
    run_query("MATCH (n) CALL { WITH n DELETE n } IN TRANSACTIONS OF 50000 ROWS")
    for row in run_query("SHOW CONSTRAINTS YIELD name RETURN name"):
        run_query(f"DROP CONSTRAINT {row['name']}")
    for row in run_query("SHOW INDEXES YIELD name, type WHERE type <> 'LOOKUP' RETURN name"):
        run_query(f"DROP INDEX {row['name']}")
    run_query("""
        UNWIND range(0, $n - 1) AS i
        CALL { WITH i
          CREATE (:Paper {id: 'seed_' + i,
                          label: CASE WHEN i % 10 = 0 THEN 'A transformer study ' + i ELSE 'Paper about graphs ' + i END,
                          abstract: 'Synthetic abstract ' + i, year: 2018 + i % 8, citationCount: i % 500,
                          url: 'https://example.org/' + i, pageRank: rand()})
        } IN TRANSACTIONS OF 5000 ROWS
    """, {"n": N_SEED})
    run_query("CREATE INDEX paper_id_index IF NOT EXISTS FOR (p:Paper) ON (p.id)")
    run_query("CALL db.awaitIndexes(300)")
    # Power-law-ish citations: newer ids cite random older ids, skewed to low ids.
    run_query("""
        UNWIND range(1, $n - 1) AS i
        CALL { WITH i
          MATCH (a:Paper {id: 'seed_' + i})
          UNWIND range(1, 4) AS k
          WITH a, toInteger(floor((rand() ^ 3) * i)) AS j
          MATCH (b:Paper {id: 'seed_' + j})
          MERGE (a)-[:CITES]->(b)
        } IN TRANSACTIONS OF 2000 ROWS
    """, {"n": N_SEED})
    # A legacy topic: property present, no (:Topic) record.
    run_query("MATCH (p:Paper) WHERE p.id IN ['seed_1', 'seed_2'] SET p.pageRank_legacy_topic = 0.5")


def fake_harvest(since, until):
    yield from arxiv_oai.parse_page((FIXTURES / "oai_page1.xml").read_text())[0]
    yield from arxiv_oai.parse_page((FIXTURES / "oai_page2.xml").read_text())[0]


class FakeS2:
    """Serves the recorded S2 batch fixture, with reference ids rewired onto
    the seeded graph (plus one reference between two new papers)."""
    def __init__(self):
        fx = json.loads((FIXTURES / "s2_batch.json").read_text())
        rnd = random.Random(1)
        self.papers = {}
        for aid, p in zip(fx["ids"], fx["response"]):
            p = copy.deepcopy(p)
            p["references"] = [{"paperId": f"seed_{rnd.randrange(N_SEED)}"} for _ in p.get("references") or []]
            self.papers[aid] = p
        self.papers["2611.01335"]["references"].append({"paperId": self.papers["2611.02857"]["paperId"]})
        self.calls = self.throttled = 0

    def papers_by_arxiv_id(self, ids):
        self.calls += 1
        return {a: self.papers[a] for a in ids if a in self.papers}


def args(tmp_path, **kw):
    a = update_graph.parse_args(["--state", str(tmp_path / "state.json")])
    for k, v in kw.items():
        setattr(a, k, v)
    return a


def test_full_update_cycle(driver, run_query, tmp_path):
    import topic_subgraph

    seed_legacy_graph(run_query)
    # A topic built through the shared builder gets registered...
    topic_subgraph.create_topic_subgraph(run_query, TOPIC, TOPIC, True)
    topic_before = run_query(f"MATCH (p:Paper) WHERE p.pageRank_{TOPIC} IS NOT NULL RETURN count(p) AS c")[0]["c"]
    assert topic_before == N_SEED // 10
    assert run_query("CALL gds.graph.list() YIELD graphName RETURN graphName") == []  # projection dropped

    with pytest.raises(SystemExit):  # first run needs --since
        update_graph.run(args(tmp_path), driver=driver, harvest_fn=fake_harvest, s2_client=FakeS2())

    stats = update_graph.run(args(tmp_path, since="2026-11-24"), driver=driver, harvest_fn=fake_harvest,
                             s2_client=FakeS2(), today=date(2026, 11, 30))

    # Schema migrated from plain index to uniqueness constraint.
    assert stats["schema"] == "constraint"
    assert run_query("SHOW INDEXES YIELD name WHERE name = 'paper_id_index' RETURN name") == []

    # 15 new submissions; 2611.08469 has no references yet and stays queued.
    assert stats["new_papers"] == 15 and stats["nodes_after"] == N_SEED + 15
    state = json.loads((tmp_path / "state.json").read_text())
    assert list(state["pending"]) == ["2611.08469"] and state["last_harvest_until"] == "2026-11-30"
    new = run_query("MATCH (p:Paper) WHERE p.arxiv_id IS NOT NULL RETURN p.label AS label, p.abstract AS abstract, "
                    "p.year AS year, p.tldr AS tldr, p.pageRank AS pr")
    assert len(new) == 15 and all(n["year"] == 2026 and 0 <= n["pr"] <= 1 for n in new)
    assert not any('"' in n["label"] or "\n" in n["abstract"] for n in new)
    assert stats["edges_created"] == stats["edges_after"] - stats["edges_before"] > 0
    assert run_query("MATCH (a:Paper {arxiv_id:'2611.01335'})-[:CITES]->(b:Paper {arxiv_id:'2611.02857'}) "
                     "RETURN count(*) AS c")[0]["c"] == 1

    # Global pageRank: same ranking as GDS's own PageRank on the same graph.
    run_query("CALL gds.graph.project('pr_check', 'Paper', 'CITES')")
    gds = run_query("CALL gds.pageRank.stream('pr_check', {maxIterations: 200, tolerance: 1e-10}) "
                    "YIELD nodeId, score RETURN gds.util.asNode(nodeId).id AS id, score")
    run_query("CALL gds.graph.drop('pr_check')")
    ours = {r["id"]: r["pr"] for r in run_query("MATCH (p:Paper) RETURN p.id AS id, p.pageRank AS pr")}
    assert max(ours.values()) == pytest.approx(1.0)
    gds_top = [r["id"] for r in sorted(gds, key=lambda r: -r["score"])[:50]]
    ours_top = sorted(ours, key=lambda k: -ours[k])[:50]
    assert len(set(gds_top) & set(ours_top)) >= 45
    gmax = max(r["score"] for r in gds)
    assert max(abs(ours[r["id"]] - r["score"] / gmax) for r in gds) < 0.02

    # Topics: legacy one removed, registered one rebuilt (and new papers
    # mentioning "transformer" picked up).
    assert stats["legacy_topics_removed"] == ["legacy_topic"]
    assert stats["topics_rebuilt"] == [TOPIC]
    topic_after = run_query(f"MATCH (p:Paper) WHERE p.pageRank_{TOPIC} IS NOT NULL RETURN count(p) AS c")[0]["c"]
    new_in_topic = run_query(f"MATCH (p:Paper) WHERE p.pageRank_{TOPIC} IS NOT NULL AND p.arxiv_id IS NOT NULL "
                             "RETURN count(p) AS c")[0]["c"]
    assert new_in_topic > 0 and topic_after == topic_before + new_in_topic

    # Rerun over the same window: nothing duplicated.
    stats2 = update_graph.run(args(tmp_path, since="2026-11-24"), driver=driver, harvest_fn=fake_harvest,
                              s2_client=FakeS2(), today=date(2026, 11, 30))
    assert stats2["new_papers"] == 0 and stats2["edges_created"] == 0
    assert stats2["nodes_after"] == stats["nodes_after"] and stats2["edges_after"] == stats["edges_after"]
    assert run_query("MATCH (p:Paper) WITH p.id AS id, count(*) AS c WHERE c > 1 RETURN count(*) AS d")[0]["d"] == 0

    # Without --since, the next run starts from the saved watermark minus overlap.
    stats3 = update_graph.run(args(tmp_path, skip_pagerank=True, skip_topics=True, dry_run=True), driver=driver,
                              harvest_fn=fake_harvest, s2_client=FakeS2(), today=date(2026, 12, 7))
    assert stats3["new_papers"] == 0


def test_dry_run_writes_nothing(driver, run_query, tmp_path):
    before = graph_db.graph_counts(run_query)
    run_query("MATCH (p:Paper) WHERE p.arxiv_id IS NOT NULL DETACH DELETE p")
    mid = graph_db.graph_counts(run_query)
    stats = update_graph.run(args(tmp_path, since="2026-11-24", dry_run=True), driver=driver,
                             harvest_fn=fake_harvest, s2_client=FakeS2(), today=date(2026, 11, 30))
    assert stats["new_papers"] == 15
    assert graph_db.graph_counts(run_query) == mid and not (tmp_path / "state.json").exists()
    assert before[0] == mid[0] + 15
