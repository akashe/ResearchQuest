# build_graph

Two ways the citation graph gets data:

1. **Initial build (offline, once)** — the original pipeline, run on a laptop:
   `get_arxiv_metadata_from_kaggle.py` → `get_semantic_paper_ids_for_arxiv_papers.py`
   → `get_citation_details.py` (reference lists) → `prune_data.py` → `main.cpp`
   (graph + CSV export) → loaded into Neo4j by `load_data_if_missing()`.
2. **Incremental updates (scheduled, on the VM)** — `updater/`, described below.
   It writes straight into Neo4j; none of the files from step 1 are needed.

## The updater

```
arXiv OAI-PMH ──► filter (categories, new submissions) ──► Semantic Scholar batch
 (sets cs, stat)                                           (metadata + reference ids,
                                                             no API key needed)
        ──► MERGE papers + CITES edges into Neo4j
        ──► global pageRank (numpy, outside Neo4j)
        ──► rebuild registered topics (pageRank_<topic>)
```

| Module | What it does |
|---|---|
| `updater/arxiv_oai.py` | Harvests `oaipmh.arxiv.org/oai` (`export.arxiv.org/oai2` now redirects there). Unlike the search API, OAI-PMH is a deterministic, date-stamped feed: every record changed in the window comes back exactly once. The feed re-sends old papers whenever they get a new version; those are skipped by arXiv id (`YYMM.`), because `<created>` in the current feed is the latest version's date, not v1's. |
| `updater/s2.py` | `POST /paper/batch` with `references.paperId`: up to 100 papers *and* their reference lists per call, instead of one call per paper. Keyless calls are throttled hard (roughly half get 429), so every call retries with backoff. A batch that never gets through leaves its papers queued for the next run. |
| `updater/clean.py` | Same text cleanup the existing data went through (Kaggle script + `main.cpp` CSV export): collapse whitespace, drop `"` from titles, `"`→`'` in abstracts, `\`→`/`. |
| `updater/graph_db.py` | One-time migration of the plain `paper_id_index` to a uniqueness constraint (`paper_id_unique`), then `MERGE` upserts. Existing papers only get `citationCount` (and the new fields below) updated; their `pageRank` / topic scores are never touched by the upsert. Also applies `prune_data.py`'s age/citation thresholds to anything that isn't brand new. |
| `updater/pagerank.py` | Global `pageRank`: standard PageRank in citation direction, scaled to max = 1 (same range as before, so Paperverse's sort-by-pageRank keeps working). Runs in the updater process, not GDS: measured at 1.1M nodes / 4.4M edges, **102 s and 327 MB peak**, with Neo4j at the VM's 1.5 GB heap / 512 MB page cache. |
| `updater/update_graph.py` | The weekly job (entry point). |
| `updater/refresh_counts.py` | Resumable citation-count refresh for existing papers, 500 per call. |
| `updater/recompute_pagerank.py` | Only recompute global `pageRank`. |
| `updater/state.py` | `data/updater/updater_state.json`: harvest watermark + queue of papers Semantic Scholar doesn't know yet / hasn't parsed references for yet. No database. Saved only after Neo4j writes succeed, so a failed run is simply redone. |

New papers also get `arxiv_id`, `published_date` and `tldr` — the fields Paperverse's
paper tooltip already reads but that were never populated — plus `added_at`.

### Topics

A topic's papers are "whatever matches its search terms", so after new papers
arrive a topic has to be re-projected, not just re-ranked. The search terms
were never stored, so `topic_subgraph.py` (now shared by the app, the MCP
server and the updater) records each build as `(:Topic {name, query, ...})`,
and the updater rebuilds every registered topic. Topics built before this change
have no stored query: the first update **removes their `pageRank_<topic>`
properties**, and they get rebuilt (and registered) the next time someone asks
for them in the app or via MCP. The in-memory GDS projection is now dropped
right after the scores are written, so projections don't accumulate on the VM.

### Numbers from a live test (2026-11-26, one day of arXiv)

1,573 records harvested → 483 outside the categories, 230 revisions of older papers
skipped → ~860 new relevant papers/day. 300 of them resolved in 7 batch calls
(4 throttled) in ~30 s; 9% had no references in Semantic Scholar yet and stayed queued.
Expect a weekly run of a few thousand papers to take minutes, plus ~2 min of PageRank
and the topic rebuilds.

## Running it

Locally (from `build_graph/`, with `NEO4J_URI` / `NEO4J_PASSWORD` set):

```bash
pip install -r requirements-updater.txt
python -m updater.update_graph --since 2026-11-01 --dry-run   # report only
python -m updater.update_graph --since 2026-11-01             # first run
python -m updater.update_graph                                # later runs: resume from state
```

Flags: `--until`, `--state`, `--include-revisions` (also consider old papers that got
a new version — more Semantic Scholar calls), `--max-papers`, `--skip-pagerank`,
`--skip-topics`. Optional `S2_API_KEY` env var if you ever get a key.

Tests (the integration test **wipes** the database it points at — local only):

```bash
pytest tests/test_units.py
docker run -d --name rq-neo4j -p 7687:7687 -e NEO4J_AUTH=neo4j/testpassword \
  -e NEO4J_PLUGINS='["graph-data-science"]' -e NEO4J_dbms_security_procedures_unrestricted='gds.*' \
  neo4j:5-community
NEO4J_TEST_URI=bolt://localhost:7687 NEO4J_TEST_PASSWORD=testpassword pytest tests
```

## Deploying on the VM (runbook)

Assumes the repo is checked out at `/opt/researchquest` with its `.env` (adjust
`WorkingDirectory` in `deploy/systemd/*.service` otherwise). `DC` below is
`docker compose -f docker-compose.yml -f docker-compose.prod.yml`.

1. **Back up first.** Community Edition dumps need the database stopped (~a minute of downtime):
   ```bash
   cd /opt/researchquest && git pull
   docker volume ls | grep neo4j_data          # note the exact volume name
   $DC stop neo4j
   docker run --rm -v <neo4j_data volume>:/data -v /root/backups:/backups neo4j:5-community \
     neo4j-admin database dump neo4j --to-path=/backups
   $DC up -d
   ```
2. **Pick the first `--since`** — roughly when the graph data was built (newest papers in it):
   ```bash
   docker exec -it researchquest-neo4j cypher-shell -u neo4j -p "$NEO4J_PASSWORD" \
     "MATCH (p:Paper) RETURN p.year AS year, count(*) AS n ORDER BY year DESC LIMIT 3"
   ```
   If that's many months back, backfill a month at a time (`--since … --until …`) so
   each run stays a manageable size.
3. **Build and dry-run:**
   ```bash
   $DC --profile update build updater
   $DC --profile update run --rm updater updater.update_graph --since 2026-06-01 --dry-run
   ```
4. **First real run** (same command without `--dry-run`). It migrates the id index to a
   uniqueness constraint (stops with a warning if duplicate ids exist), recomputes global
   `pageRank` and removes legacy topic properties.
5. **Schedule it:**
   ```bash
   cp deploy/systemd/researchquest-*.service deploy/systemd/researchquest-*.timer /etc/systemd/system/
   systemctl daemon-reload
   systemctl enable --now researchquest-update.timer          # Sundays 03:17 UTC
   systemctl enable --now researchquest-refresh-counts.timer  # optional, Wednesdays
   systemctl list-timers 'researchquest-*'
   journalctl -u researchquest-update -n 100                  # logs of the last run
   ```
   The updater container is capped at 768 MB and runs at low CPU/IO priority.
