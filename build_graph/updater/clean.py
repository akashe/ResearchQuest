"""Text normalisation for new nodes, matching what the existing graph data went
through: get_arxiv_metadata_from_kaggle.py (drop newlines, drop '"' from
titles) followed by main.cpp's CSV export ('"' -> "'", '\\' -> '/')."""

import re

_WS = re.compile(r"\s+")


def _collapse(text: str) -> str:
    # OAI-PMH abstracts are hard-wrapped; collapse all whitespace runs to one space.
    return _WS.sub(" ", text or "").strip()


def clean_title(title: str) -> str:
    return _collapse(title).replace('"', "").replace("\\", "/")


def clean_abstract(abstract: str) -> str:
    return _collapse(abstract).replace('"', "'").replace("\\", "/")
