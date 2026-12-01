"""Weekly incremental update of the ResearchQuest citation graph.

    python -m updater.update_graph [--since YYYY-MM-DD] [--dry-run] ...
    (run from build_graph/, or via the `updater` docker compose service)

Steps:
  1. Harvest arXiv OAI-PMH records stamped since the last run (sets cs, stat),
     keep the categories the graph covers, and keep only new submissions.
  2. Look them up in Semantic Scholar in batches, together with their
     reference lists. Papers S2 doesn't know yet (it lags arXiv by a few days)
     stay in a pending queue and are retried on later runs.
  3. MERGE the papers into Neo4j and MERGE CITES edges to referenced papers
     that are already in the graph.
  4. Recompute the global pageRank property (numpy, outside Neo4j).
  5. Rebuild every registered topic (pageRank_<topic>) so new papers are
     included; remove legacy topic properties that have no stored query.
State lives in a small JSON file (see state.py), saved only after Neo4j
writes succeed, so a failed run is simply redone by the next one.
"""

import argparse
import logging
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from . import arxiv_oai, config, graph_db, pagerank, state as state_mod
from .clean import clean_abstract, clean_title
from .s2 import S2Client

try:
    import topic_subgraph
except ImportError:  # running from a repo checkout: topic_subgraph.py is at the repo root
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    import topic_subgraph

logger = logging.getLogger("updater")

OVERLAP_DAYS = 2  # re-read a little of the previous window; MERGE makes repeats harmless


def harvest_candidates(since, until, include_revisions=False, harvest_fn=arxiv_oai.harvest):
    seen, out, stats = set(), [], {"harvested": 0, "irrelevant": 0, "revisions_skipped": 0, "deleted": 0}
    for rec in harvest_fn(since, until):
        stats["harvested"] += 1
        if rec.get("deleted"):
            stats["deleted"] += 1
            continue
        if rec["id"] in seen:
            continue  # cross-listed in both cs and stat
        seen.add(rec["id"])
        if not arxiv_oai.is_relevant(rec):
            stats["irrelevant"] += 1
            continue
        if not include_revisions and not arxiv_oai.is_new_submission(rec, since):
            stats["revisions_skipped"] += 1
            continue
        out.append(rec)
    return out, stats


def build_rows(candidates, s2_papers, in_graph, pending, current_year=None, unresolved=frozenset(), backfill=False):
    """Turn S2 results into node rows + edge pairs and update the pending queue.
    Pure function (no I/O) so it can be unit-tested."""
    node_rows, edges = [], []
    stats = {"not_in_s2": 0, "pruned": 0, "no_refs_yet": 0, "dropped_from_queue": 0, "s2_unreachable": 0}
    for rec in candidates:
        aid = rec["id"]
        paper = s2_papers.get(aid)
        entry = pending.get(aid) or {"title": rec["title"], "abstract": rec["abstract"],
                                      "categories": rec.get("categories", []), "attempts": 0}

        if aid in unresolved:
            # The S2 call itself failed — not S2's answer, so it doesn't count
            # as an attempt.
            stats["s2_unreachable"] += 1
            entry.setdefault("reason", "s2_unreachable")
            pending[aid] = entry
            continue

        if paper is None:
            stats["not_in_s2"] += 1
            entry["attempts"] += 1
            entry["reason"] = "not_in_s2"
            if entry["attempts"] >= config.PENDING_MAX_ATTEMPTS:
                pending.pop(aid, None)
                stats["dropped_from_queue"] += 1
            else:
                pending[aid] = entry
            continue

        pid = paper["paperId"]
        ym = arxiv_oai.id_month(aid)
        year = paper.get("year") or (ym[0] if ym else None)
        citations = paper.get("citationCount") or 0
        if pid not in in_graph and not graph_db.passes_prune(year, citations, current_year, backfill):
            stats["pruned"] += 1
            pending.pop(aid, None)
            continue

        tldr = paper.get("tldr")
        node_rows.append({
            "id": pid,
            "label": clean_title(rec["title"]),
            "abstract": clean_abstract(rec["abstract"]),
            "url": paper.get("url") or f"https://www.semanticscholar.org/paper/{pid}",
            "year": year,
            "citationCount": citations,
            "arxiv_id": aid,
            "published_date": paper.get("publicationDate"),
            "tldr": tldr.get("text") if isinstance(tldr, dict) else None,
        })
        refs = [r["paperId"] for r in (paper.get("references") or []) if r and r.get("paperId")]
        edges.extend((pid, ref) for ref in refs if ref != pid)

        if refs:
            pending.pop(aid, None)
        else:
            # S2 often lists a brand-new paper before it has parsed its
            # references; keep it queued so the edges are added later.
            stats["no_refs_yet"] += 1
            entry["attempts"] += 1
            entry["reason"] = "no_refs_yet"
            if entry["attempts"] >= config.PENDING_MAX_ATTEMPTS:
                pending.pop(aid, None)
                stats["dropped_from_queue"] += 1
            else:
                pending[aid] = entry
    return node_rows, edges, stats


def refresh_topics(run_query):
    registered = {t["name"]: t for t in topic_subgraph.registered_topics(run_query)}
    present = topic_subgraph.topic_property_names(run_query)
    removed = [n for n in present if n not in registered]
    for name in removed:
        # Built before topics were recorded: the query is unknown, so the
        # topic can't be rebuilt. Removing it makes the app/MCP rebuild it
        # (and register it) the next time someone asks for it.
        logger.info(f"Removing legacy topic '{name}' (no stored query)")
        topic_subgraph.clear_topic_property(run_query, name)
    rebuilt = []
    for t in registered.values():
        try:
            topic_subgraph.create_topic_subgraph(run_query, t["query"], t["name"], t["validate_relationships"])
            rebuilt.append(t["name"])
        except Exception:
            logger.exception(f"Rebuilding topic '{t['name']}' failed; continuing")
    return {"topics_rebuilt": rebuilt, "legacy_topics_removed": removed}


def run(args, driver=None, harvest_fn=arxiv_oai.harvest, s2_client=None, today=None):
    started = time.time()
    state = state_mod.load(args.state)
    today = today or datetime.now(timezone.utc).date()

    if args.since:
        since = date.fromisoformat(args.since)
    elif state["last_harvest_until"]:
        since = date.fromisoformat(state["last_harvest_until"]) - timedelta(days=OVERLAP_DAYS)
    else:
        raise SystemExit("First run: pass --since YYYY-MM-DD (e.g. the date the graph data was built).")
    until = date.fromisoformat(args.until) if args.until else today
    logger.info(f"Harvest window {since} .. {until}")

    candidates, stats = harvest_candidates(since, until, args.include_revisions, harvest_fn)
    known = {c["id"] for c in candidates}
    for aid, entry in state["pending"].items():
        if aid not in known:
            candidates.append({"id": aid, "title": entry["title"], "abstract": entry["abstract"],
                               "categories": entry.get("categories", [])})
    if args.max_papers:
        candidates = candidates[:args.max_papers]
    stats["candidates"] = len(candidates)
    logger.info(f"{len(candidates)} candidate papers ({len(state['pending'])} from the pending queue)")

    s2 = s2_client or S2Client()
    s2_papers = s2.papers_by_arxiv_id([c["id"] for c in candidates])
    stats["s2_calls"], stats["s2_throttled"] = s2.calls, s2.throttled

    own_driver = driver is None
    driver = driver or graph_db.connect()
    run_query = graph_db.make_run_query(driver)
    try:
        in_graph = graph_db.existing_ids(run_query, [p["paperId"] for p in s2_papers.values()])
        pending = dict(state["pending"])
        node_rows, edges, row_stats = build_rows(candidates, s2_papers, in_graph, pending, today.year,
                                                 getattr(s2, "failed_ids", frozenset()), args.backfill)
        stats.update(row_stats)
        stats["new_papers"] = sum(1 for r in node_rows if r["id"] not in in_graph)
        stats["updated_papers"] = len(node_rows) - stats["new_papers"]
        stats["edge_candidates"] = len(edges)
        stats["pending_after"] = len(pending)

        if args.dry_run:
            logger.info(f"Dry run — nothing written. Stats: {stats}")
            return stats

        nodes_before, edges_before = graph_db.graph_counts(run_query)
        stats["schema"] = graph_db.ensure_schema(run_query)
        graph_db.upsert_nodes(driver, node_rows)
        stats["edges_created"] = graph_db.upsert_edges(driver, edges)
        nodes_after, edges_after = graph_db.graph_counts(run_query)
        stats.update(nodes_before=nodes_before, nodes_after=nodes_after,
                     edges_before=edges_before, edges_after=edges_after)

        # Progress is saved as soon as the graph data is in, so a failure in
        # the (repeatable) ranking steps below doesn't redo the harvest.
        state["pending"] = pending
        state["last_harvest_until"] = until.isoformat()
        state_mod.save(args.state, state)

        if not args.skip_pagerank:
            t = time.time()
            pagerank.recompute_global_pagerank(driver)
            stats["pagerank_seconds"] = round(time.time() - t, 1)
        if not args.skip_topics:
            stats.update(refresh_topics(run_query))
    finally:
        if own_driver:
            driver.close()

    stats["seconds"] = round(time.time() - started, 1)
    state["last_run"] = {"finished_at": datetime.now(timezone.utc).isoformat(), "window": [str(since), str(until)],
                         **{k: v for k, v in stats.items() if not isinstance(v, list)}}
    state_mod.save(args.state, state)
    logger.info(f"Update finished: {stats}")
    return stats


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--since", help="Harvest from this date (default: last run minus %d days)" % OVERLAP_DAYS)
    p.add_argument("--until", help="Harvest until this date (default: today, UTC)")
    p.add_argument("--state", default=config.STATE_PATH, help="State file path (default: %(default)s)")
    p.add_argument("--dry-run", action="store_true", help="Harvest + resolve, report, write nothing")
    p.add_argument("--include-revisions", action="store_true",
                   help="Also consider older papers that got a new version in the window (more S2 calls)")
    p.add_argument("--backfill", action="store_true",
                   help="Keep every new paper with a valid year (skip the citation-count thresholds that only "
                        "make sense for a paper being evaluated at its own age, not years late). Use for a "
                        "one-time catch-up on a stale window; leave off for the normal weekly run.")
    p.add_argument("--max-papers", type=int, help="Cap the number of candidates (testing)")
    p.add_argument("--skip-pagerank", action="store_true")
    p.add_argument("--skip-topics", action="store_true")
    return p.parse_args(argv)


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("neo4j").setLevel(logging.WARNING)
    run(parse_args(argv))


if __name__ == "__main__":
    main()
