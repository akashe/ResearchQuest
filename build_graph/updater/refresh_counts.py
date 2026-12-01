"""Refresh citationCount for papers already in the graph (meant to run monthly).

    python -m updater.refresh_counts [--max-batches N]

Walks Paper.id in order, 500 ids per Semantic Scholar batch call. ~1.1M papers
is ~2,200 calls; keyless, with throttling, that can take several hours, so the
position is saved after every batch and the next run resumes there. When the
walk reaches the end, the cursor resets and global pageRank is recomputed
(citation counts don't change pageRank, but this keeps the job self-contained).
"""

import argparse
import logging

from . import config, graph_db, state as state_mod
from .s2 import S2Client

logger = logging.getLogger("updater.refresh")

SET_COUNTS = "UNWIND $rows AS row MATCH (p:Paper {id: row[0]}) SET p.citationCount = row[1]"


def run(args, driver=None, s2_client=None):
    state = state_mod.load(args.state)
    s2 = s2_client or S2Client()
    own = driver is None
    driver = driver or graph_db.connect()
    run_query = graph_db.make_run_query(driver)
    updated = batches = 0
    try:
        cursor = state.get("refresh_cursor") or ""
        while args.max_batches is None or batches < args.max_batches:
            ids = [r["id"] for r in run_query(
                "MATCH (p:Paper) WHERE p.id > $c RETURN p.id AS id ORDER BY p.id LIMIT $n",
                {"c": cursor, "n": config.S2_BATCH_COUNTS_ONLY})]
            if not ids:
                logger.info("Reached the end of the graph; cursor reset.")
                state["refresh_cursor"] = None
                state_mod.save(args.state, state)
                break
            counts = s2.citation_counts(ids)
            rows = [[pid, c] for pid, c in counts.items()]
            with driver.session() as s:
                s.execute_write(lambda tx: tx.run(SET_COUNTS, rows=rows).consume())
            updated += len(rows)
            batches += 1
            cursor = ids[-1]
            state["refresh_cursor"] = cursor
            state_mod.save(args.state, state)
            logger.info(f"Batch {batches}: {len(rows)}/{len(ids)} counts updated (cursor {cursor[:8]}…)")
    finally:
        if own:
            driver.close()
    logger.info(f"Refreshed {updated} citation counts in {batches} batches")
    return {"updated": updated, "batches": batches}


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("neo4j").setLevel(logging.WARNING)
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--state", default=config.STATE_PATH)
    p.add_argument("--max-batches", type=int, help="Stop after N batches (resumes next run)")
    run(p.parse_args(argv))


if __name__ == "__main__":
    main()
