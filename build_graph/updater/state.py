"""Small JSON state file — no database needed. Holds the harvest watermark and
the queue of papers waiting on Semantic Scholar. Written atomically (temp file
+ rename) and only after the Neo4j writes it describes have succeeded, so a
crashed run is simply redone next time."""

import json
import os
import tempfile

DEFAULT_STATE = {
    "last_harvest_until": None,  # ISO date of the last fully processed harvest window
    "pending": {},               # arxiv_id -> {title, abstract, categories, attempts, reason}
    "refresh_cursor": None,      # last Paper.id processed by refresh_counts
    "last_run": None,
}


def load(path):
    if not os.path.exists(path):
        return json.loads(json.dumps(DEFAULT_STATE))
    with open(path) as f:
        state = json.load(f)
    for k, v in DEFAULT_STATE.items():
        state.setdefault(k, v)
    return state


def save(path, state):
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".state-", suffix=".json")
    with os.fdopen(fd, "w") as f:
        json.dump(state, f, indent=1, sort_keys=True)
    os.replace(tmp, path)
