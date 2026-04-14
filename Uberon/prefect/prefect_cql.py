from pathlib import Path
from typing import List

from prefect import flow, get_run_logger
from run_cypher import create_connection, execute_cypher


def load_queries(file_path: str) -> List[str]:
    """Load Cypher queries from a .cql file"""
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"{file_path} not found")

    with open(path, "r") as f:
        content = f.read()

    # Split by semicolon (basic approach)
    queries = [q.strip() for q in content.split(";") if q.strip()]
    return queries


@flow(name="run-cypher-file", log_prints=True)
def run_cypher_file_flow(
    mdb_id: str,
    file_path: str,
):
    logger = get_run_logger()

    logger.info(f"Loading queries from {file_path}")
    queries = load_queries(file_path)

    logger.info(f"Total queries: {len(queries)}")

    mdb = create_connection(mdb_id, writeable=True)

    for i, q in enumerate(queries):
        logger.info(f"Running query {i+1}/{len(queries)}")
        execute_cypher(mdb, q, params={})

    logger.info("All queries executed successfully.")