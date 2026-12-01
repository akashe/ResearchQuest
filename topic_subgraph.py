"""
Topic subgraph construction, shared by the Streamlit app (neo4j_operations.py),
the MCP server (neo4j_operations_mcp.py) and the graph updater
(build_graph/updater). Takes a `run_query(query, params=None) -> list[dict]`
callable so each caller keeps its own driver/credentials setup.

A topic is: the papers matching a fulltext query over title+abstract, plus the
CITES edges between them, ranked with GDS PageRank. The score is written to
the node property `pageRank_<topic_name>`.

Every build is also recorded as a (:Topic {name, query, validate_relationships})
node. That registry is what lets the scheduled updater rebuild topics after new
papers arrive — without it, the original query text is lost and the topic
can't be reproduced.
"""

import re
import logging

logger = logging.getLogger(__name__)

FULLTEXT_INDEX = "paperAbstractIndex"
TOPIC_NAME_RE = re.compile(r"^[A-Za-z0-9_]+$")


def validate_topic_name(topic_name: str) -> str:
    # topic_name is interpolated into Cypher as a property name
    # (pageRank_<topic_name>), so it must be a plain identifier.
    if not TOPIC_NAME_RE.match(topic_name or ""):
        raise ValueError(
            f"Invalid topic name {topic_name!r}: use only letters, digits and underscores."
        )
    return topic_name


def ensure_fulltext_index(run_query):
    exists = run_query(f'SHOW FULLTEXT INDEXES WHERE name = "{FULLTEXT_INDEX}"')
    if not exists:
        logger.info("Creating fulltext index for paper titles/abstracts.")
        run_query(f"CREATE FULLTEXT INDEX {FULLTEXT_INDEX} FOR (p:Paper) ON EACH [p.label, p.abstract]")
        # CREATE FULLTEXT INDEX only starts background population; querying it
        # right away (gds.graph.project.cypher does) can fail with "Expected
        # index to come online within a reasonable time" on ~1M nodes.
        run_query(f"CALL db.awaitIndex('{FULLTEXT_INDEX}', 300)")


def build_lucene_query(topic: str) -> str:
    """Comma-separated phrases -> quoted Lucene OR query (plus lowercase variants).
    Same behaviour the app and MCP server have always used."""
    terms = [t.strip() for t in topic.split(",")]
    terms.extend([t.lower() for t in terms])
    return '"' + '" OR "'.join(terms) + '"'


def clear_topic_property(run_query, topic_name: str):
    """Remove pageRank_<topic_name> from every node. Done in batches so it never
    becomes one huge transaction on the 4GB VM. Must be run from an auto-commit
    session (session.run), which every run_query in this repo is."""
    validate_topic_name(topic_name)
    run_query(f"""
        MATCH (p:Paper) WHERE p.pageRank_{topic_name} IS NOT NULL
        CALL {{ WITH p REMOVE p.pageRank_{topic_name} }} IN TRANSACTIONS OF 10000 ROWS
    """)


def drop_projection_if_exists(run_query, graph_name: str):
    exists = run_query("CALL gds.graph.exists($g) YIELD exists RETURN exists", {"g": graph_name})
    if exists and exists[0]["exists"]:
        run_query("CALL gds.graph.drop($g, false) YIELD graphName RETURN graphName", {"g": graph_name})


def create_topic_subgraph(run_query, topic: str, topic_name: str,
                          validate_relationships: bool = True) -> int:
    """(Re)build one topic. Returns the number of papers in the topic."""
    validate_topic_name(topic_name)
    ensure_fulltext_index(run_query)

    graph_name = f"subgraph_{topic_name}"

    # Clear the previous build unconditionally. The old code only cleared it
    # when the in-memory GDS graph still existed, which isn't the case after a
    # Neo4j restart — papers that dropped out of the topic then kept a stale
    # score.
    drop_projection_if_exists(run_query, graph_name)
    clear_topic_property(run_query, topic_name)

    lucene = build_lucene_query(topic).replace('"', '\\"')
    proj_q = f'''
    CALL gds.graph.project.cypher(
      "{graph_name}",
      "
        CALL db.index.fulltext.queryNodes('{FULLTEXT_INDEX}', \\'{lucene}\\')
        YIELD node RETURN id(node) AS id
      ",
      "
        CALL db.index.fulltext.queryNodes('{FULLTEXT_INDEX}', \\'{lucene}\\')
        YIELD node AS a
        WITH collect(id(a)) AS ids
        MATCH (x:Paper)-[:CITES]->(y:Paper)
        WHERE id(x) IN ids AND id(y) IN ids
        RETURN id(x) AS source, id(y) AS target
      ",
      {{ validateRelationships: {str(validate_relationships).lower()} }}
    )
    YIELD nodeCount, relationshipCount
    RETURN nodeCount, relationshipCount
    '''
    logger.info(f"Projecting topic '{topic_name}' with query: {topic}")
    proj = run_query(proj_q)
    logger.info(f"Projection: {proj}")

    try:
        pr = run_query(
            f'CALL gds.pageRank.write("{graph_name}", {{ writeProperty: "pageRank_{topic_name}" }}) '
            "YIELD nodePropertiesWritten RETURN nodePropertiesWritten"
        )
    finally:
        # Nothing reads the in-memory projection after the scores are written,
        # and leaving it around holds memory on a small VM indefinitely.
        drop_projection_if_exists(run_query, graph_name)

    paper_count = pr[0]["nodePropertiesWritten"] if pr else 0
    run_query(
        """
        MERGE (t:Topic {name: $name})
        SET t.query = $query,
            t.validate_relationships = $validate,
            t.paper_count = $count,
            t.built_at = datetime()
        """,
        {"name": topic_name, "query": topic, "validate": bool(validate_relationships), "count": paper_count},
    )
    logger.info(f"Topic '{topic_name}' built: {paper_count} papers.")
    return paper_count


def registered_topics(run_query) -> list[dict]:
    return run_query(
        "MATCH (t:Topic) RETURN t.name AS name, t.query AS query, "
        "coalesce(t.validate_relationships, true) AS validate_relationships ORDER BY t.name"
    )


def topic_property_names(run_query) -> list[str]:
    """Topic names that have a pageRank_<name> property key in the database.
    db.propertyKeys() is cheap but may list keys no node uses any more, so
    each is confirmed with an existence check."""
    keys = run_query("CALL db.propertyKeys() YIELD propertyKey RETURN propertyKey")
    names = []
    for row in keys:
        key = row["propertyKey"]
        if key.startswith("pageRank_") and TOPIC_NAME_RE.match(key[len("pageRank_"):]):
            name = key[len("pageRank_"):]
            if run_query(f"MATCH (p:Paper) WHERE p.pageRank_{name} IS NOT NULL RETURN 1 LIMIT 1"):
                names.append(name)
    return names
