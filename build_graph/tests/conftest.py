import sys
from pathlib import Path

BUILD_GRAPH = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BUILD_GRAPH))
sys.path.insert(0, str(BUILD_GRAPH.parent))  # repo root, for topic_subgraph
FIXTURES = Path(__file__).resolve().parent / "fixtures"
