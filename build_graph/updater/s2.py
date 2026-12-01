"""Semantic Scholar Graph API client.

One POST /paper/batch returns up to 500 papers, and can include each paper's
reference list (fields=references.paperId). That replaces the old
one-request-per-paper /paper/{id}/references crawl, which is impractical
without an API key: the keyless pool is shared by everyone and a large share of
requests come back 429, so every call here retries with backoff.

The batch endpoint's nested references.paperId list is capped (undocumented;
observed truncating around 1000) and has no offset/limit of its own — a
paper with more references than the cap silently gets a partial list from
/paper/batch. referenceCount (the paper's real total, also requested) is
compared against what came back; on a mismatch, the rest are fetched from the
single-paper /paper/{id}/references endpoint, which does paginate (same
endpoint and offset/limit quirk as the original get_citation_details.py).
"""

import logging
import time

import requests

from . import config

logger = logging.getLogger(__name__)

PAPER_FIELDS = ("paperId,externalIds,url,year,citationCount,publicationDate,tldr,"
                "referenceCount,references.paperId")
COUNT_FIELDS = "paperId,citationCount"
REFERENCES_PAGE_LIMIT = 1000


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

    def _request(self, method, url, **kwargs):
        for attempt in range(self.max_attempts):
            wait_needed = self.min_interval - (time.monotonic() - self._last_call)
            if wait_needed > 0:
                self.sleep(wait_needed)
            self._last_call = time.monotonic()
            self.calls += 1
            try:
                r = self.session.request(method, url, headers=self.headers, timeout=120, **kwargs)
            except requests.RequestException as e:
                r, err = None, e
            if r is not None and r.status_code == 200:
                return r.json()
            if r is not None and r.status_code == 400:
                return None  # e.g. no id in a batch is valid, or a bad offset past the end
            if r is not None and r.status_code == 429:
                self.throttled += 1
            retry_after = r.headers.get("Retry-After") if r is not None else None
            wait = float(retry_after) if retry_after and retry_after.isdigit() else \
                min(self.base_wait * 2 ** attempt, self.max_wait)
            status = r.status_code if r is not None else err
            logger.info(f"S2 {method} attempt {attempt + 1} failed ({status}); retrying in {wait:.0f}s")
            self.sleep(wait)
        raise RuntimeError(f"S2 {method} {url} failed after {self.max_attempts} attempts")

    def _post(self, ids, fields):
        resp = self._request("POST", f"{config.S2_API_URL}/paper/batch",
                             params={"fields": fields}, json={"ids": ids})
        return resp if resp is not None else [None] * len(ids)

    def _paginate_references(self, paper_id, already_have):
        """Page through /paper/{id}/references (paperId only) starting after
        the `already_have` references the batch call already returned, up to
        Semantic Scholar's offset+limit<=9999 ceiling (same quirk as the
        original get_citation_details.py)."""
        references, offset, limit = [], already_have, REFERENCES_PAGE_LIMIT
        while True:
            resp = self._request("GET", f"{config.S2_API_URL}/paper/{paper_id}/references",
                                 params={"offset": offset, "limit": limit, "fields": "paperId"})
            if resp is None or "data" not in resp:
                break
            references.extend(resp["data"])
            next_offset = resp.get("next")
            if not next_offset:
                break
            offset = next_offset
            if offset == 9000:
                limit = 999  # S2 caps offset+limit at 9999
        return references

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
                if not (paper and paper.get("paperId")):
                    continue
                refs = paper.get("references") or []
                total = paper.get("referenceCount")
                if total is not None and total > len(refs):
                    logger.info(f"{aid}: batch returned {len(refs)}/{total} references, paging the rest")
                    try:
                        paper["references"] = refs + self._paginate_references(paper["paperId"], len(refs))
                    except RuntimeError as e:
                        logger.warning(f"{e}; keeping the {len(refs)} references already in hand")
                out[aid] = paper
            logger.info(f"S2: resolved {len(out)}/{min(i + batch_size, len(arxiv_ids))} arXiv ids so far")
        return out

    def citation_counts(self, paper_ids, batch_size=config.S2_BATCH_COUNTS_ONLY):
        """dict paperId -> citationCount for one batch-sized list."""
        resp = self._post(list(paper_ids), COUNT_FIELDS)
        return {pid: p["citationCount"] for pid, p in zip(paper_ids, resp)
                if p and p.get("citationCount") is not None}
