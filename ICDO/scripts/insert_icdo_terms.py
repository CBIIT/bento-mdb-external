import json
import time
from neo4j import GraphDatabase
from datetime import datetime
import os

# ---------- CONFIG ----------

URI = "bolt://localhost:7687"
USERNAME = ""
PASSWORD = "hello"

JSON_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/ICDO/data/icdo_rel.json"
BATCH_SIZE = 1000

DRY_RUN = False  # True = generate CQL log, False = insert into DB
LOG_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/ICDO/logs/03_batch_insert_icdo_related.cql"


# ---------- Logging Helpers ----------

def init_log():
    if os.path.exists(LOG_FILE):
        os.remove(LOG_FILE)

    with open(LOG_FILE, "w") as f:
        f.write("// Cypher Migration File\n")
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
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


# ---------- Build Cypher for Logging ----------

def build_unwind_query(rows):
    unwind_rows = []

    for row in rows:
        formatted = "{ " + ", ".join(
            f"{k}: {format_value(v)}" for k, v in row.items()
        ) + " }"
        unwind_rows.append(formatted)

    unwind_block = "[\n  " + ",\n  ".join(unwind_rows) + "\n]"

    query = f"""
UNWIND {unwind_block} AS row
MERGE (t:term {{
    origin_name: row.origin_name,
    origin_id: row.origin_id,
    nanoid: row.nanoid,
    value: row.value
}})
ON CREATE SET
    t._commit = row._commit,
    t.handle = row.handle,
    t.origin_version = row.origin_version,
    t.origin_definition = row.origin_definition
    """

    return query


def log_query(query):
    with open(LOG_FILE, "a") as f:
        f.write("\n// -------- BATCH --------\n")
        f.write(query + "\n")


# ---------- DB Insert Function ----------

def insert_batch(tx, rows):
    query = """
    UNWIND $rows AS row
    MERGE (t:term {
        origin_name: row.origin_name,
        origin_id: row.origin_id,
        nanoid: row.nanoid,
        value: row.value
    })
    ON CREATE SET
        t._commit = row._commit,
        t.handle = row.handle,
        t.origin_version = row.origin_version,
        t.origin_definition = row.origin_definition
        """

    tx.run(query, rows=rows)


# ---------- MAIN ----------

def main():
    print("Script started", flush=True)

    init_log()

    # Load JSON
    print("Loading JSON file...", flush=True)
    try:
        with open(JSON_FILE, "r") as f:
            data = json.load(f)
        print(f"Loaded JSON with {len(data)} records", flush=True)
    except Exception as e:
        print("Failed loading JSON:", e, flush=True)
        return

    driver = None

    if not DRY_RUN:
        print("Connecting to Neo4j...", flush=True)
        driver = GraphDatabase.driver(URI, auth=(USERNAME, PASSWORD))

        try:
            driver.verify_connectivity()
            print("Connected to Neo4j successfully", flush=True)
        except Exception as e:
            print("Connectivity failed:", e, flush=True)
            driver.close()
            return

    print("Starting batch processing...", flush=True)

    start_time = time.time()

    try:
        session_ctx = driver.session() if not DRY_RUN else None

        for i in range(0, len(data), BATCH_SIZE):
            batch = data[i:i + BATCH_SIZE]
            batch_number = i // BATCH_SIZE + 1

            print(f"➡️ Batch {batch_number} | Records {i} - {i + len(batch)}", flush=True)

            # Build Cypher log
            cypher_query = build_unwind_query(batch)
            log_query(cypher_query)

            # Execute if not dry run
            if not DRY_RUN:
                try:
                    batch_start = time.time()
                    session_ctx.execute_write(insert_batch, batch)
                    batch_time = round(time.time() - batch_start, 2)

                    print(
                        f"Inserted {i + len(batch)} / {len(data)} "
                        f"(Batch took {batch_time}s)",
                        flush=True
                    )

                except Exception as e:
                    print(f"Error inserting batch starting at index {i}", flush=True)
                    print("Error:", e, flush=True)
                    break

    except Exception as outer_error:
        print("Session-level error:", outer_error, flush=True)

    if driver:
        driver.close()

    finalize_log()

    total_time = round(time.time() - start_time, 2)
    print(f"Done. Total time: {total_time}s", flush=True)
    print(f"Cypher log written to: {LOG_FILE}", flush=True)


if __name__ == "__main__":
    main()