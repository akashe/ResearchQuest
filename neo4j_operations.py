import streamlit as st
from neo4j import GraphDatabase
from custom_logging import logger
from pprint import pformat
import csv
import time
import re
from tqdm import tqdm
import json
from topic_subgraph import create_topic_subgraph as _create_topic_subgraph

# Load Neo4j credentials from Streamlit secrets
uri = st.secrets["neo4j"]["uri"]
user = st.secrets["neo4j"]["user"]
password = st.secrets["neo4j"]["password"]


# Initialize Neo4j Driver
driver = GraphDatabase.driver(uri, auth=(user, password), connection_timeout=300)

def run_query(query, params=None):
    with driver.session() as session:
        result = session.run(query, params or {})
        return [record.data() for record in result]
    
# Helper to execute a query in batch
def run_batch_query(query, rows):
    with driver.session() as session:
        session.execute_write(lambda tx: tx.run(query, rows=rows).consume())
    

def check_data_presence():
    # Existence checks (LIMIT 1), not full counts — MATCH (:Paper)-[r:CITES]->(:Paper)
    # RETURN count(r) has to verify both relationship endpoints carry the Paper
    # label, so it can't use Neo4j's count-store fast path and instead touches
    # every one of the ~4.5M relationships (~2.3s measured). LIMIT 1 stops at
    # the first match instead (~0.3s measured) — this function only needs to
    # know presence/absence, not the exact number.
    has_node = len(run_query("MATCH (n:Paper) RETURN n LIMIT 1")) > 0
    has_edge = len(run_query("MATCH (:Paper)-[r:CITES]->(:Paper) RETURN r LIMIT 1")) > 0

    logger.info(f"Has nodes: {has_node}, Has edges: {has_edge}")
    return has_node and has_edge


# Load CSV in chunks and send to Neo4j
def load_nodes_in_batches(csv_file_path, batch_size=500):
    query = """
    UNWIND $rows AS row
    CREATE (:Paper {
        id: row.id,
        label: row.label,
        year: toInteger(row.year),
        citationCount: toInteger(row.citationCount),
        url: row.url,
        pageRank: toFloat(row.pageRank),
        abstract: row.abstract
    })
    """
    with open(csv_file_path, newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        batch = []
        for row in tqdm(reader, desc="Loading nodes"):
            batch.append(row)
            if len(batch) >= batch_size:
                run_batch_query(query, batch)
                batch = []
        if batch:
            run_batch_query(query, batch)

def create_index_on_paper_id():
    query = """
    CREATE INDEX paper_id_index IF NOT EXISTS FOR (p:Paper) ON (p.id);
    """
    with driver.session() as session:
        session.run(query)
    print("✅ Index on Paper.id created (or already exists).")


def remove_duplicate_nodes():
    query = """
    MATCH (p:Paper)
    WITH p.id AS pid, p
    ORDER BY id(p)
    WITH pid, collect(p) AS nodes
    WHERE size(nodes) > 1
    UNWIND nodes[1..] AS toDelete
    CALL {
    WITH toDelete
    DETACH DELETE toDelete
    } IN TRANSACTIONS OF 100 ROWS
    """
    with driver.session() as session:
        session.run(query)
    print("✅ Removed duplicate nodes with same id")


def load_edges_in_batches(csv_file_path, batch_size=500):
    query = """
    UNWIND $rows AS row
    MATCH (source:Paper {id: row.source_id})
    MATCH (target:Paper {id: row.target_id})
    CREATE (source)-[:CITES]->(target)
    """
    with open(csv_file_path, newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        batch = []
        for row in tqdm(reader, desc="Loading edges"):
            batch.append(row)
            if len(batch) >= batch_size:
                run_batch_query(query, batch)
                batch = []
        if batch:
            run_batch_query(query, batch)

def remove_duplicate_edges():
    query = """
    MATCH (a:Paper)-[r:CITES]->(b:Paper)
    WITH a, b, collect(r) AS rels
    WHERE size(rels) > 1
    UNWIND rels[1..] AS redundant
    CALL {
    WITH redundant
    DELETE redundant
    } IN TRANSACTIONS OF 100 ROWS
    """
    with driver.session() as session:
        session.run(query)
    print("✅ Removed duplicate CITES edges")

def load_data_if_missing():
    if not check_data_presence():
        logger.info("No data found. Importing nodes and edges...")

        load_nodes_in_batches("data/citation_nodes_full.csv", batch_size=500)
        time.sleep(5)  # Wait for nodes to be created before creating index
        create_index_on_paper_id()
        time.sleep(5) 
        remove_duplicate_nodes()
        time.sleep(5) 
        load_edges_in_batches("data/citation_edges_full.csv", batch_size=500)
        time.sleep(5) 
        remove_duplicate_edges()
        time.sleep(5) 
        logger.info("Data load complete.")
    else:
        logger.info("Data already exists in Neo4j.")


def create_topic_subgraph(topic, topic_name, graph_name=None, validate_relationships=True):
    """Build/rebuild a topic subgraph. graph_name is derived from topic_name and
    kept only for call-site compatibility. See topic_subgraph.py."""
    return _create_topic_subgraph(run_query, topic, topic_name, validate_relationships)


def check_top_papers_from_last_3_years(topic_name, no_of_papers=20, from_year=2022):
    """
    Check if the top 20 papers from the last 3 years are already computed.
    """
    q = f"""
    MATCH (p:Paper)
    WHERE p.pageRank_{topic_name} IS NOT NULL AND p.year >= {from_year}
    WITH p.year AS year, p
    ORDER BY p.pageRank_{topic_name} DESC
    WITH year, collect(p)[0..{no_of_papers}] AS topPapers
    UNWIND topPapers AS p
    RETURN year, p.label AS title, p.pageRank_{topic_name} AS pageRank, p.citationCount as CitationCount, p.url AS URL, p.abstract AS Abstract, p.id AS ID
    ORDER BY year ASC, pageRank DESC;
    """
    
    data = run_query(q)
    return data

def get_year_wise_distribution(topic_name):
    """
    Get year-wise distribution of papers for a given topic.
    """
    q = f"""
    MATCH (p:Paper)
    WHERE p.pageRank_{topic_name} IS NOT NULL
    RETURN p.year AS year, count(*) AS paperCount
    ORDER BY year ASC;
    """
    
    data = run_query(q)
    return data


def get_state_of_the_art_analysis(year_cutoff, topic_name, top_papers_each_year=500):
    """
    Get state of the art analysis for papers after a specific year.
    """
    q = f"""
    MATCH (p:Paper)
    WHERE p.year > {year_cutoff} AND p.pageRank_{topic_name} IS NOT NULL
    RETURN p.label AS title, p.year AS year, p.citationCount as CitationCount, p.pageRank_{topic_name} AS subgraphPageRank, p.url AS URL, p.abstract AS Abstract, p.id as ID
    ORDER BY subgraphPageRank DESC
    LIMIT {top_papers_each_year};
    """
    
    data = run_query(q)
    return data