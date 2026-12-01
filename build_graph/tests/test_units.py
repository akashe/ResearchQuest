import json
from datetime import date

import numpy as np
import pytest

from conftest import FIXTURES
from updater import arxiv_oai, graph_db, update_graph
from updater.clean import clean_abstract, clean_title
from updater.pagerank import pagerank
from updater.s2 import S2Client


# ---------- arXiv OAI-PMH ----------

def test_parse_page_records_and_token():
    recs, token = arxiv_oai.parse_page((FIXTURES / "oai_page1.xml").read_text())
    assert len(recs) == 25 and token == "TESTTOKEN"
    r = recs[0]
    assert r["id"] == "1804.01972" and r["categories"] == ["cs.PF"]
    assert "Miss ratio curve" in r["abstract"] and "today's literature" in r["abstract"]  # entity decoded


def test_parse_last_page_has_no_token():
    recs, token = arxiv_oai.parse_page((FIXTURES / "oai_page2.xml").read_text())
    assert token is None and len(recs) == 15
    assert all(r["id"].startswith("2611.") for r in recs)


def test_parse_no_records_and_deleted():
    xml = ('<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><error code="noRecordsMatch">x</error></OAI-PMH>')
    assert arxiv_oai.parse_page(xml) == ([], None)
    xml = ('<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><ListRecords><record><header status="deleted">'
           '<identifier>oai:arXiv.org:2611.00001</identifier></header></record></ListRecords></OAI-PMH>')
    assert arxiv_oai.parse_page(xml)[0] == [{"id": "2611.00001", "deleted": True}]


class FakeResp:
    def __init__(self, text="", status=200, payload=None, headers=None):
        self.text, self.status_code, self._payload, self.headers = text, status, payload, headers or {}

    def json(self):
        return self._payload

    def raise_for_status(self):
        raise RuntimeError(self.status_code)


class FakeOAISession:
    def __init__(self):
        self.calls = []

    def get(self, url, params, timeout):
        self.calls.append(params)
        if len(self.calls) == 1:
            return FakeResp(status=503, headers={"Retry-After": "0"})
        page = "oai_page1.xml" if "resumptionToken" not in params else "oai_page2.xml"
        return FakeResp((FIXTURES / page).read_text())


def test_harvest_paginates_and_retries():
    sess = FakeOAISession()
    recs = list(arxiv_oai.harvest(date(2026, 11, 26), date(2026, 11, 26), sets=("cs",), session=sess, page_delay=0))
    assert len(recs) == 40
    assert sess.calls[-1] == {"verb": "ListRecords", "resumptionToken": "TESTTOKEN"}


def test_new_submission_and_relevance_filters():
    since = date(2026, 11, 24)
    assert arxiv_oai.is_new_submission({"id": "2611.01335"}, since)
    assert arxiv_oai.is_new_submission({"id": "2610.00001"}, since)  # one month slack
    assert not arxiv_oai.is_new_submission({"id": "1804.01972"}, since)
    assert not arxiv_oai.is_new_submission({"id": "cs/0101001"}, since)
    assert arxiv_oai.is_new_submission({"id": "2612.00001"}, date(2027, 1, 3))  # year boundary
    assert arxiv_oai.is_relevant({"categories": ["math.OC", "cs.LG"]})
    assert not arxiv_oai.is_relevant({"categories": ["cs.RO"]})


def test_harvest_candidates_filters():
    def fake_harvest(since, until):
        for page in ("oai_page1.xml", "oai_page2.xml"):
            yield from arxiv_oai.parse_page((FIXTURES / page).read_text())[0]
        yield {"id": "2611.01335", "deleted": True}
    cands, stats = update_graph.harvest_candidates(date(2026, 11, 24), date(2026, 11, 26), harvest_fn=fake_harvest)
    assert stats["deleted"] == 1
    assert len(cands) == 15 and all(c["id"].startswith("2611.") for c in cands)
    cands, _ = update_graph.harvest_candidates(date(2026, 11, 24), date(2026, 11, 26), True, fake_harvest)
    assert any(c["id"] == "2104.02754" for c in cands)  # revision of an old, relevant paper


# ---------- cleaning ----------

def test_cleaning_matches_existing_pipeline():
    assert clean_title('A "quoted"\n  title \\ here') == "A quoted title / here"
    assert clean_abstract('We use \\emph{x} and "y".\n  Next line.') == "We use /emph{x} and 'y'. Next line."


# ---------- Semantic Scholar ----------

class FakeS2Session:
    def __init__(self, payload, fail_first=2):
        self.payload, self.fail_first, self.calls = payload, fail_first, 0

    def request(self, method, url, params=None, json=None, headers=None, timeout=None):
        self.calls += 1
        if self.calls <= self.fail_first:
            return FakeResp(status=429)
        by_id = {f"ARXIV:{a}": p for a, p in zip(self.payload["ids"], self.payload["response"])}
        return FakeResp(payload=[by_id.get(i) for i in json["ids"]])


def test_s2_batch_retries_429_and_maps_ids():
    fx = json.loads((FIXTURES / "s2_batch.json").read_text())
    slept = []
    client = S2Client(session=FakeS2Session(fx), sleep=slept.append, min_interval=0)
    papers = client.papers_by_arxiv_id(fx["ids"] + ["2611.99999"], batch_size=10)
    assert len(papers) == len(fx["ids"]) and "2611.99999" not in papers
    assert client.throttled == 2 and slept[:2] == [2.0, 4.0]
    assert len(papers["2302.09019"]["references"]) == 339


class FakeTruncatingSession:
    """One paper's batch response under-reports references vs its own
    referenceCount (what the live batch endpoint does for high-reference
    papers); serves the rest via the paginated single-paper endpoint."""
    def __init__(self):
        self.requests = []

    def request(self, method, url, params=None, json=None, headers=None, timeout=None):
        self.requests.append((method, url, params, json))
        if url.endswith("/paper/batch"):
            return FakeResp(payload=[{"paperId": "big1", "year": 2020, "citationCount": 1,
                                       "referenceCount": 2250,
                                       "references": [{"paperId": f"r{i}"} for i in range(1000)]}])
        assert url.endswith("/paper/big1/references")
        offset = params["offset"]
        if offset == 1000:
            return FakeResp(payload={"data": [{"paperId": f"r{i}"} for i in range(1000, 1800)], "next": 1800})
        if offset == 1800:
            return FakeResp(payload={"data": [{"paperId": f"r{i}"} for i in range(1800, 2250)]})
        raise AssertionError(f"unexpected offset {offset}")


def test_s2_pages_references_past_the_batch_endpoints_cap():
    client = S2Client(session=FakeTruncatingSession(), sleep=lambda s: None, min_interval=0)
    papers = client.papers_by_arxiv_id(["2611.00001"], batch_size=10)
    refs = papers["2611.00001"]["references"]
    assert len(refs) == 2250 and refs[0]["paperId"] == "r0" and refs[-1]["paperId"] == "r2249"
    assert [r[1].rsplit("/", 1)[-1] for r in client.session.requests] == ["batch", "references", "references"]


def test_s2_no_pagination_when_batch_already_returned_everything():
    fx = json.loads((FIXTURES / "s2_batch.json").read_text())
    session = FakeS2Session(fx, fail_first=0)
    client = S2Client(session=session, sleep=lambda s: None, min_interval=0)
    client.papers_by_arxiv_id(fx["ids"], batch_size=len(fx["ids"]))
    assert session.calls == 1  # no referenceCount in this fixture -> no follow-up GETs


# ---------- row building / pruning ----------

def test_passes_prune_matches_prune_data():
    y = 2026
    assert graph_db.passes_prune(2026, 0, y) and graph_db.passes_prune(2025, 0, y)
    assert not graph_db.passes_prune(2024, 5, y) and graph_db.passes_prune(2024, 6, y)
    assert not graph_db.passes_prune(2023, 20, y) and graph_db.passes_prune(2023, 21, y)
    assert not graph_db.passes_prune(2022, 50, y) and graph_db.passes_prune(2022, 51, y)
    assert not graph_db.passes_prune(2019, 100, y) and graph_db.passes_prune(2019, 101, y)
    assert not graph_db.passes_prune(2017, 10_000, y) and not graph_db.passes_prune(None, 5, y)


def test_passes_prune_backfill_skips_age_based_thresholds():
    # A paper from 2019 with 0 citations: today's age-based rule would prune
    # it (age 7, needs >100), but a 2019 paper being caught up on today would
    # have been kept unconditionally had the updater been running back then.
    assert not graph_db.passes_prune(2019, 0, 2026, backfill=False)
    assert graph_db.passes_prune(2019, 0, 2026, backfill=True)
    # The year floor and missing-year rejection still apply regardless.
    assert not graph_db.passes_prune(2017, 10_000, 2026, backfill=True)
    assert not graph_db.passes_prune(None, 0, 2026, backfill=True)


def test_build_rows_queue_and_prune():
    cands = [
        {"id": "2611.00001", "title": "New", "abstract": "a", "categories": ["cs.LG"]},
        {"id": "2611.00002", "title": "Unknown to S2", "abstract": "b", "categories": ["cs.LG"]},
        {"id": "2611.00003", "title": "No refs yet", "abstract": "c", "categories": ["cs.LG"]},
        {"id": "2104.00004", "title": "Old, low cites", "abstract": "d", "categories": ["cs.LG"]},
    ]
    s2 = {
        "2611.00001": {"paperId": "p1", "year": 2026, "citationCount": 0, "tldr": {"text": "t"},
                       "references": [{"paperId": "old"}, {"paperId": None}, {"paperId": "p1"}]},
        "2611.00003": {"paperId": "p3", "year": 2026, "citationCount": 0, "references": []},
        "2104.00004": {"paperId": "p4", "year": 2021, "citationCount": 3, "references": [{"paperId": "x"}]},
    }
    pending = {"2611.00002": {"title": "Unknown to S2", "abstract": "b", "attempts": 5}}
    rows, edges, stats = update_graph.build_rows(cands, s2, set(), pending, 2026)
    assert [r["id"] for r in rows] == ["p1", "p3"]
    assert rows[0]["tldr"] == "t" and rows[0]["arxiv_id"] == "2611.00001"
    assert edges == [("p1", "old")]  # null and self references dropped
    assert stats["pruned"] == 1 and stats["no_refs_yet"] == 1
    assert "2611.00002" not in pending and stats["dropped_from_queue"] == 1  # hit max attempts
    assert pending["2611.00003"]["reason"] == "no_refs_yet"

    # Same candidates, backfill=True: the low-cited 2021 paper (age 5, needs
    # >100 citations normally) is kept instead of pruned.
    rows_bf, _, stats_bf = update_graph.build_rows(cands, s2, set(), dict(pending), 2026, backfill=True)
    assert [r["id"] for r in rows_bf] == ["p1", "p3", "p4"] and stats_bf["pruned"] == 0


# ---------- PageRank ----------

def test_pagerank_direction_and_normalisation():
    # 1, 2, 3 all cite 0; 0 cites nothing. 0 must rank highest.
    src, dst = np.array([1, 2, 3]), np.array([0, 0, 0])
    r = pagerank(src, dst, 4)
    assert abs(r.sum() - 1) < 1e-9
    assert r.argmax() == 0 and r[0] > 3 * r[1]


def test_pagerank_matches_power_iteration_reference():
    rng = np.random.default_rng(0)
    n, m = 300, 1500
    src, dst = rng.integers(0, n, m), rng.integers(0, n, m)
    keep = src != dst
    src, dst = src[keep], dst[keep]
    # Dense reference implementation (unique edges like CITES).
    pairs = sorted(set(zip(src.tolist(), dst.tolist())))
    src, dst = np.array([p[0] for p in pairs]), np.array([p[1] for p in pairs])
    M = np.zeros((n, n))
    for s, t in pairs:
        M[t, s] = 1
    out = M.sum(axis=0)
    G = np.where(out > 0, M / np.where(out > 0, out, 1), 1.0 / n)
    G = 0.85 * G + 0.15 / n
    v = np.full(n, 1 / n)
    for _ in range(500):
        v = G @ v
    np.testing.assert_allclose(pagerank(src, dst, n), v, atol=1e-9)


def test_s2_outage_leaves_papers_queued_without_spending_attempts():
    class Down:
        def request(self, *a, **k):
            return FakeResp(status=503)
    client = S2Client(session=Down(), sleep=lambda s: None, min_interval=0, max_attempts=3)
    assert client.papers_by_arxiv_id(["2611.00001", "2611.00002"]) == {}
    assert client.failed_ids == {"2611.00001", "2611.00002"}
    pending = {"2611.00002": {"title": "t", "abstract": "a", "attempts": 5}}
    cands = [{"id": "2611.00001", "title": "t", "abstract": "a"}, {"id": "2611.00002", "title": "t", "abstract": "a"}]
    rows, edges, stats = update_graph.build_rows(cands, {}, set(), pending, 2026, client.failed_ids)
    assert rows == [] and stats["s2_unreachable"] == 2
    assert pending["2611.00002"]["attempts"] == 5 and pending["2611.00001"]["attempts"] == 0
