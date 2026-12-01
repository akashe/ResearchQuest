"""Harvest arXiv metadata via OAI-PMH (ListRecords, metadataPrefix=arXiv).

Unlike the search API (export.arxiv.org/api/query), OAI-PMH is a
deterministic, date-stamped feed: every record created or changed in
[from, until] is returned exactly once, paged with resumption tokens.
"""

import logging
import re
import time
import xml.etree.ElementTree as ET
from datetime import date

import requests

from . import config

logger = logging.getLogger(__name__)

NS = {"oai": "http://www.openarchives.org/OAI/2.0/", "arxiv": "http://arxiv.org/OAI/arXiv/"}
NEW_STYLE_ID = re.compile(r"^(\d{2})(\d{2})\.\d{4,5}$")


def parse_page(xml_text: str):
    """Returns (records, resumption_token). Token is None on the last page."""
    root = ET.fromstring(xml_text)
    err = root.find("oai:error", NS)
    if err is not None:
        if err.get("code") == "noRecordsMatch":
            return [], None
        raise RuntimeError(f"OAI-PMH error {err.get('code')}: {err.text}")

    records = []
    for rec in root.iterfind(".//oai:record", NS):
        header = rec.find("oai:header", NS)
        identifier = header.findtext("oai:identifier", default="", namespaces=NS)
        if header.get("status") == "deleted":
            records.append({"id": identifier.rsplit(":", 1)[-1], "deleted": True})
            continue
        meta = rec.find("oai:metadata/arxiv:arXiv", NS)
        if meta is None:
            continue
        records.append({
            "id": meta.findtext("arxiv:id", default="", namespaces=NS).strip(),
            "title": meta.findtext("arxiv:title", default="", namespaces=NS),
            "abstract": meta.findtext("arxiv:abstract", default="", namespaces=NS),
            "categories": meta.findtext("arxiv:categories", default="", namespaces=NS).split(),
            # NB: in the current arXiv feed <created> is the date of the latest
            # version, not of v1 — don't use it to decide whether a paper is new.
            "created": meta.findtext("arxiv:created", default="", namespaces=NS),
            "updated": meta.findtext("arxiv:updated", default="", namespaces=NS),
            "deleted": False,
        })

    token_el = root.find(".//oai:resumptionToken", NS)
    token = (token_el.text or "").strip() if token_el is not None else ""
    return records, (token or None)


def _get(session, params, max_attempts=8):
    for attempt in range(max_attempts):
        try:
            r = session.get(config.OAI_URL, params=params, timeout=120)
        except requests.RequestException as e:
            wait = min(2 ** attempt * 5, 300)
            logger.warning(f"OAI request failed ({e}); retrying in {wait}s")
            time.sleep(wait)
            continue
        if r.status_code == 200:
            return r.text
        if r.status_code in (429, 500, 502, 503, 504):
            retry_after = r.headers.get("Retry-After")
            wait = int(retry_after) if retry_after and retry_after.isdigit() else min(2 ** attempt * 5, 300)
            logger.warning(f"OAI HTTP {r.status_code}; retrying in {wait}s")
            time.sleep(wait)
            continue
        r.raise_for_status()
    raise RuntimeError("OAI-PMH: too many failed attempts")


def harvest(from_date: date, until_date: date, sets=config.OAI_SETS, session=None, page_delay=None):
    """Yield every record in the given sets with a datestamp in [from, until]."""
    session = session or requests.Session()
    page_delay = config.OAI_PAGE_DELAY_S if page_delay is None else page_delay
    for set_spec in sets:
        params = {"verb": "ListRecords", "metadataPrefix": "arXiv", "set": set_spec,
                  "from": from_date.isoformat(), "until": until_date.isoformat()}
        pages = 0
        while True:
            records, token = parse_page(_get(session, params))
            pages += 1
            yield from records
            if not token:
                break
            params = {"verb": "ListRecords", "resumptionToken": token}
            time.sleep(page_delay)
        logger.info(f"OAI set '{set_spec}': {pages} page(s) harvested")


def id_month(arxiv_id: str):
    """(year, month) a new-style arXiv id was first submitted in, else None."""
    m = NEW_STYLE_ID.match(arxiv_id)
    if not m:
        return None
    return 2000 + int(m.group(1)), int(m.group(2))


def is_relevant(record) -> bool:
    return bool(set(record.get("categories", [])) & config.RELEVANT_CATEGORIES)


def is_new_submission(record, since: date) -> bool:
    """True if the paper's v1 was submitted in since's month or later (with one
    month of slack). The feed also re-sends old papers whenever they get a new
    version; those are skipped unless --include-revisions is passed."""
    ym = id_month(record["id"])
    if ym is None:
        return False
    y, m = since.year, since.month - 1
    if m == 0:
        y, m = y - 1, 12
    return ym >= (y, m)
