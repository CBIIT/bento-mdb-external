import secrets
from datetime import datetime, timezone
from neo4j import GraphDatabase
import os

# ---------- CONFIG ----------

URI = "bolt://localhost:7687"
USERNAME = ""
PASSWORD = "hello"

DRY_RUN = True
LOG_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/ICDO/logs/05_icdo_valueset_integration.cql"

cde_commit = "CDEPV-20260428"
vs_commit = "test-ICDO-20260428"

# ---------- Generators ----------

def make_nanoid(size=6):
    alphabet = "abcdefghijkmnopqrstuvwxyzABCDEFGHJKMNPQRSTUVWXYZ0123456789"
    return ''.join(secrets.choice(alphabet) for _ in range(size))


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


# ---------- Query Builders ----------

def build_query(valueset_nanoid, ref_nanoid):

    query = f"""
// ---------- CREATE ICDO VALUESET ----------
MERGE (vs:value_set {{nanoid: "{valueset_nanoid}"}})
ON CREATE SET
    vs._commit = "{vs_commit}",
    vs.handle = "icdo_terms_valueset"

WITH vs

// ---------- CONNECT ICDO TERMS ----------
MATCH (t:term {{
    origin_name: "ICDO",
    _commit: "{cde_commit}"
}})
MERGE (vs)-[:has_term]->(t)

WITH vs

// ---------- CREATE CRDC REFERENCE TERM ----------
MERGE (ref:term {{
    origin_name: "CRDC",
    origin_id: "CRDC0003"
}})
ON CREATE SET
    ref._commit = "{vs_commit}",
    ref.nanoid = "{ref_nanoid}",
    ref.origin_version = "3.2",
    ref.value = "icdo valueset reference",
    ref.handle = "icdo_valueset_reference"

WITH vs, ref

// ---------- TAGS ----------
MERGE (tag1:tag {{key: "provenance", value: "CTOS experts"}})
ON CREATE SET tag1._commit = "{vs_commit}"

MERGE (tag2:tag {{key: "added", value: "04-28-2026"}})
ON CREATE SET tag2._commit = "{vs_commit}"

WITH vs, ref, tag1, tag2

// ---------- CONNECTIONS ----------
MERGE (ref)-[:specifies_value_set]->(vs)
MERGE (ref)-[:has_tag]->(tag1)
MERGE (ref)-[:has_tag]->(tag2)
"""

    return query


def execute(tx, valueset_nanoid, ref_nanoid):

    query = """
    MERGE (vs:value_set {nanoid: $valueset_nanoid})
    ON CREATE SET
        vs._commit = $vs_commit,
        vs.handle = "icdo_terms_valueset"

    WITH vs

    MATCH (t:term {
        origin_name: "ICDO",
        _commit: $cde_commit
    })
    MERGE (vs)-[:has_term]->(t)

    WITH vs

    MERGE (ref:term {
        origin_name: "CRDC",
        origin_id: "CRDC0003"
    })
    ON CREATE SET
        ref._commit = $vs_commit,
        ref.nanoid = $ref_nanoid,
        ref.origin_version = "3.2",
        ref.value = "icdo valueset reference",
        ref.handle = "icdo_valueset_reference"

    WITH vs, ref

    MERGE (tag1:tag {key: "provenance", value: "CTOS experts"})
    ON CREATE SET tag1._commit = $vs_commit

    MERGE (tag2:tag {key: "added", value: "04-28-2026"})
    ON CREATE SET tag2._commit = $vs_commit

    WITH vs, ref, tag1, tag2

    MERGE (ref)-[:specifies_value_set]->(vs)
    MERGE (ref)-[:has_tag]->(tag1)
    MERGE (ref)-[:has_tag]->(tag2)
    """

    tx.run(query, valueset_nanoid=valueset_nanoid, ref_nanoid=ref_nanoid, cde_commit=cde_commit, vs_commit= vs_commit)


# ---------- MAIN ----------

def main():

    print("Starting ICDO ValueSet pipeline")

    if DRY_RUN:
        init_log()

    driver = None
    if not DRY_RUN:
        driver = GraphDatabase.driver(URI, auth=(USERNAME, PASSWORD))
        driver.verify_connectivity()

    valueset_nanoid = make_nanoid()
    ref_nanoid = make_nanoid()

    if DRY_RUN:
        query = build_query(valueset_nanoid, ref_nanoid)

        with open(LOG_FILE, "a") as f:
            f.write(query)

    else:
        with driver.session() as session:
            session.execute_write(execute, valueset_nanoid, ref_nanoid)
            print("cde_Commit:", cde_commit)
            print("vs_Commit:", vs_commit)
            print("ValueSet nanoid:", valueset_nanoid)

    if driver:
        driver.close()

    if DRY_RUN:
        finalize_log()
        print(f"CQL written to {LOG_FILE}")

    print("Finished.")


if __name__ == "__main__":
    main()