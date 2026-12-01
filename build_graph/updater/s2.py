"""Semantic Scholar Graph API client — batch endpoint only.

One POST /paper/batch returns up to 500 papers, and can include each paper's
reference list (fields=references.paperId). That replaces the old
one-request-per-paper /paper/{id}/references crawl, which is impractical
without an API key: the keyless pool is shared by everyone and a large share of
requests come back 429, so every call here retries with backoff.
"""

import logging
import time

import requests

from . import config

logger = logging.getLogger(__name__)

PAPER_FIELDS = "paperId,externalIds,url,year,citationCount,publicationDate,tldr,references.paperId"
COUNT_FIELDS = "paperId,citationCount"


class S2Client:
    def __init__(self, session=None, api_key=config.S2_API_KEY, max_attempts=12,
                 base_wait=2.0, max_wait=120.0, min_interval=1.1, sleep=time.sleep):
        self.session = session or requests.Session()
        self.headers = {"x-api-key": api_key} if api_key else {}
        self.max_attempts = max_attempts
        self.base_wait = base_wait
        self.max_wait = max_wait
        self.min_interval = min_interval  # stay at ~1 req/s even when not throttled
        self.sleep = sleep
        self._last_call = 0.0
        self.calls = 0
        self.throttled = 0
        self.failed_ids = set()

    def _post(self, ids, fields):
        url = f"{config.S2_API_URL}/paper/batch"
        for attempt in range(self.max_attempts):
            wait_needed = self.min_interval - (time.monotonic() - self._last_call)
            if wait_needed > 0:
                self.sleep(wait_needed)
            self._last_call = time.monotonic()
            self.calls += 1
            try:
                r = self.session.post(url, params={"fields": fields}, json={"ids": ids},
                                      headers=self.headers, timeout=120)
            except requests.RequestException as e:
                r, err = None, e
            if r is not None and r.status_code == 200:
                return r.json()
            if r is not None and r.status_code == 400:
                # Raised e.g. when no id in the batch is valid at all.
                logger.warning(f"S2 400 for batch of {len(ids)}: {r.text[:200]}")
                return [None] * len(ids)
            if r is not None and r.status_code == 429:
                self.throttled += 1
            retry_after = r.headers.get("Retry-After") if r is not None else None
            wait = float(retry_after) if retry_after and retry_after.isdigit() else \
                min(self.base_wait * 2 ** attempt, self.max_wait)
            status = r.status_code if r is not None else err
            logger.info(f"S2 batch attempt {attempt + 1} failed ({status}); retrying in {wait:.0f}s")
            self.sleep(wait)
        raise RuntimeError(f"S2 batch failed after {self.max_attempts} attempts")

    def papers_by_arxiv_id(self, arxiv_ids, batch_size=config.S2_BATCH_WITH_REFS):
        """dict arxiv_id -> S2 paper dict (missing papers are absent)."""
        out = {}
        self.failed_ids = set()  # ids whose batch never got through (throttling/outage)
        for i in range(0, len(arxiv_ids), batch_size):
            chunk = arxiv_ids[i:i + batch_size]
            try:
                resp = self._post([f"ARXIV:{a}" for a in chunk], PAPER_FIELDS)
            except RuntimeError as e:
                logger.warning(f"{e}; {len(chunk)} papers left for the next run")
                self.failed_ids.update(chunk)
                continue
            for aid, paper in zip(chunk, resp):
                if paper and paper.get("paperId"):
                    out[aid] = paper
            logger.info(f"S2: resolved {len(out)}/{min(i + batch_size, len(arxiv_ids))} arXiv ids so far")
        return out

    def citation_counts(self, paper_ids, batch_size=config.S2_BATCH_COUNTS_ONLY):
        """dict paperId -> citationCount for one batch-sized list."""
        resp = self._post(list(paper_ids), COUNT_FIELDS)
        return {pid: p["citationCount"] for pid, p in zip(paper_ids, resp)
                if p and p.get("citationCount") is not None}
