from __future__ import annotations

import logging
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import List

from prefect import flow, get_run_logger

# reuse your existing tasks
from run_cypher import create_connection, execute_cypher


# ---------- XML PARSER ----------

def load_queries_from_xml(xml_file: str) -> List[str]:
    """Extract Cypher queries from Liquibase XML changelog"""
    path = Path(xml_file)

    if not path.exists():
        raise FileNotFoundError(f"{xml_file} not found")

    tree = ET.parse(path)
    root = tree.getroot()

    queries = []

    # handle Liquibase namespace (important!)
    ns = {"lb": "http://www.liquibase.org/xml/ns/dbchangelog"}

    # find all changeSets
    for change_set in root.findall(".//lb:changeSet", ns):
        cypher_tags = change_set.findall(".//lb:cypher", ns)

        for cypher in cypher_tags:
            if cypher.text and cypher.text.strip():
                queries.append(cypher.text.strip())

    return queries


# ---------- PREFECT FLOW ----------

@flow(name="run-liquibase-xml", log_prints=True)
def run_liquibase_xml_flow(
    mdb_id: str,
    xml_file: str,
):
    logger = get_run_logger()
    logger.setLevel(logging.INFO)

    logger.info(f"Loading XML changelog: {xml_file}")

    queries = load_queries_from_xml(xml_file)

    if not queries:
        raise ValueError("No Cypher queries found in XML")

    logger.info(f"Total queries extracted: {len(queries)}")

    # connect to MDB
    mdb = create_connection(mdb_id, writeable=True)

    # execute queries
    for i, q in enumerate(queries):
        logger.info(f"Running query {i+1}/{len(queries)}")
        try:
            execute_cypher(mdb, q, params={})
        except Exception:
            logger.exception(f"Query {i+1} failed")
            raise

    logger.info("All XML queries executed successfully.")