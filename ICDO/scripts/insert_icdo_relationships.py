import json
import os
import time
from datetime import datetime
from neo4j import GraphDatabase

# ---------- CONFIG ----------
URI = "bolt://localhost:7687"
USERNAME = ""
PASSWORD = "hello"

MAPPING_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/ICDO/data/icdo_synonym_mapping.json"

BATCH_SIZE = 500
DRY_RUN = True

LOG_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/ICDO/logs/04_batch_insert_icdo_relationships.cql"


# ---------- Logging Helpers ----------

def init_log():
    if os.path.exists(LOG_FILE):
        os.remove(LOG_FILE)

    with open(LOG_FILE, "w") as f:
        f.write("// ICDO Relationship Mapping\n")
        f.write(f"// Generated: {datetime.now()}\n\n")
        f.write("BEGIN\n\n")


def finalize_log():
    with open(LOG_FILE, "a") as f:
        f.write("\nCOMMIT\n")


def format_value(value):
    if value is None:
        return "null"
    if isinstance(value, str):
        return '"' + value.replace('"', '\\"') + '"'
    return str(value)


def log_query(query):
    with open(LOG_FILE, "a") as f:
        f.write("\n// -------- BATCH --------\n")
        f.write(query + "\n")


# ---------- Build Query for Logging ----------

def build_unwind_query(rows, commit_id):

    unwind_rows = []

    for row in rows:
        formatted = "{ " + ", ".join(
            f"{k}: {format_value(v)}" for k, v in row.items()
        ) + " }"
        unwind_rows.append(formatted)

    unwind_block = "[\n  " + ",\n  ".join(unwind_rows) + "\n]"

    return f"""
UNWIND {unwind_block} AS row

MATCH (t:term)
WHERE t.origin_id = row.origin_id
  AND t._commit = "{commit_id}"
  AND t.origin_name IN ["ICDO", "ICDO_SYNONYM"]

WITH row, collect(DISTINCT t) AS terms

MERGE (c:concept {{nanoid: row.concept_nanoid}})
ON CREATE SET c._commit = "{commit_id}"

MERGE (tag:tag {{nanoid: row.tag_nanoid}})
ON CREATE SET
    tag.key = "mapping_src",
    tag.value = "ICDO3.2"

MERGE (c)-[:has_tag]->(tag)

WITH c, terms 

UNWIND terms AS t
MERGE (t)-[:represents]->(c)
"""


# ---------- DB Insert ----------

def insert_batch(tx, rows, commit_id):

    query = """
    UNWIND $rows AS row

    MATCH (t:term)
    WHERE t.origin_id = row.origin_id
      AND t._commit = $commit
      AND t.origin_name IN ["ICDO", "ICDO_SYNONYM"]

    WITH row, collect(DISTINCT t) AS terms

    MERGE (c:concept {nanoid: row.concept_nanoid})
    ON CREATE SET c._commit = $commit

    MERGE (tag:tag {nanoid: row.tag_nanoid})
    ON CREATE SET
        tag.key = "mapping_src",
        tag.value = "ICDO3.2"

    MERGE (c)-[:has_tag]->(tag)

    WITH c, terms

    UNWIND terms AS t
    MERGE (t)-[:represents]->(c)
    """

    tx.run(query, rows=rows, commit=commit_id)


# ---------- MAIN ----------

def main():

    print("Starting ICDO relationship insertion")

    # Load mapping file
    with open(MAPPING_FILE, "r") as f:
        payload = json.load(f)

    commit_id = payload["commit"]
    rows = payload["rows"]

    print("Commit:", commit_id)
    print("Total rows:", len(rows))

    init_log()

    driver = None
    if not DRY_RUN:
        print("Connecting to Neo4j...")
        driver = GraphDatabase.driver(URI, auth=(USERNAME, PASSWORD))
        driver.verify_connectivity()
        print("Connected.")

    start_time = time.time()

    for i in range(0, len(rows), BATCH_SIZE):

        batch = rows[i:i + BATCH_SIZE]
        batch_num = i // BATCH_SIZE + 1

        print(f"➡️ Batch {batch_num} | {len(batch)} rows")

        # Log query
        cypher_query = build_unwind_query(batch, commit_id)
        log_query(cypher_query)

        # Execute if not dry run
        if not DRY_RUN:
            try:
                batch_start = time.time()

                with driver.session() as session:
                    session.execute_write(insert_batch, batch, commit_id)

                batch_time = round(time.time() - batch_start, 2)

                print(f"Batch {batch_num} completed in {batch_time}s")

            except Exception as e:
                print(f"Error in batch {batch_num}: {e}")
                break

    if driver:
        driver.close()

    finalize_log()

    total_time = round(time.time() - start_time, 2)

    print("\nDone.")
    print(f"Total time: {total_time}s")
    print(f"CQL log written to: {LOG_FILE}")


if __name__ == "__main__":
    main()