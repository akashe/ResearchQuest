import os

# Same category set the original Kaggle filter used
# (build_graph/get_arxiv_metadata_from_kaggle.py).
RELEVANT_CATEGORIES = {"cs.CV", "cs.AI", "cs.LG", "cs.CL", "cs.NE", "stat.ML", "cs.IR"}

# OAI-PMH sets that contain those categories (cross-lists included).
OAI_SETS = ("cs", "stat")
# export.arxiv.org/oai2 now 301-redirects here.
OAI_URL = os.getenv("ARXIV_OAI_URL", "https://oaipmh.arxiv.org/oai")
OAI_PAGE_DELAY_S = 3  # arXiv asks harvesters to pause between requests

S2_API_URL = os.getenv("S2_API_URL", "https://api.semanticscholar.org/graph/v1")
S2_API_KEY = os.getenv("S2_API_KEY")  # optional; keyless works, just slower
# Batches carrying nested reference lists are kept small: the responses get
# big and the keyless pool throttles hard (~40-60% of calls get 429).
S2_BATCH_WITH_REFS = 100
S2_BATCH_COUNTS_ONLY = 500

# Same thresholds as build_graph/prune_data.py (keep_paper + prune_year).
PRUNE_MIN_YEAR = 2018

# How many runs an arXiv paper stays queued while Semantic Scholar doesn't know
# it yet, or knows it but has no references parsed yet.
PENDING_MAX_ATTEMPTS = 6

NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD")

STATE_PATH = os.getenv("UPDATER_STATE_PATH", "data/updater_state.json")
