"""Recompute only the global pageRank property.

    python -m updater.recompute_pagerank
"""

import logging

from . import graph_db, pagerank


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("neo4j").setLevel(logging.WARNING)
    driver = graph_db.connect()
    try:
        pagerank.recompute_global_pagerank(driver)
    finally:
        driver.close()


if __name__ == "__main__":
    main()
