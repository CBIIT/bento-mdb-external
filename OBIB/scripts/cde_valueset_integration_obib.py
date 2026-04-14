import secrets
from datetime import datetime, timezone
from neo4j import GraphDatabase
import os

# ---------- CONFIG ----------

URI = "bolt://localhost:7687"
USERNAME = ""
PASSWORD = ""

DRY_RUN = True
LOG_FILE = "/Users/apple/Documents/FNL/OBIB/logs/03_cde_valueset_integration_obib.cql"

# ---------- CDE CONFIG ----------

CDE = {
    "cde_handle": "specimen_material_obib_source",
    "origin_id": "11253427",
    "property_handle": "specimen_material_obib_source",
    "property_desc": "Specimen material source using OBIB terminology"
}

# ---------- Generators ----------

def make_nanoid(size=6):
    alphabet = "abcdefghijkmnopqrstuvwxyzABCDEFGHJKMNPQRSTUVWXYZ0123456789"
    return ''.join(secrets.choice(alphabet) for _ in range(size))


def make_commit():
    return f"test-OBIB-{datetime.now(timezone.utc).strftime('%Y%m%d')}"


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

def build_query(row, valueset_nanoid, commit):

    query = f"""
// ---------- CREATE VALUESET ----------
MERGE (vs:value_set {{nanoid: "{valueset_nanoid}"}})
ON CREATE SET
    vs._commit = "{commit}",
    vs.handle = "obib_terms_valueset"

WITH vs

MATCH (t:term {{origin_name:"OBIB"}})
MERGE (vs)-[:has_term]->(t)

WITH vs

// ---------- CDE MAPPING ----------
MATCH (cde:term {{
    handle: "{row['cde_handle']}",
    origin_id: "{row['origin_id']}",
    origin_name: "caDSR",
    origin_version: "1.00"
}})

MERGE (p:property {{nanoid: "{row['property_nanoid']}"}})
ON CREATE SET
    p._commit = "{commit}",
    p.handle = "{row['property_handle']}",
    p.desc = "{row['property_desc']}",
    p.is_key = false,
    p.is_nullable = false,
    p.is_required = false,
    p.is_strict = true,
    p.model = "OBIB",
    p.value_domain = "value_set",
    p.version = "2023-04-05"

MERGE (c:concept {{nanoid: "{row['concept_nanoid']}"}})
ON CREATE SET
    c._commit = "{commit}"

MERGE (tag:tag {{nanoid: "{row['tag_nanoid']}"}})
ON CREATE SET
    tag.key = "mapping_src",
    tag.value = "OBIB",
    tag._commit = "{commit}"

MERGE (c)-[:has_tag]->(tag)
MERGE (p)-[:has_concept]->(c)
MERGE (cde)-[:represents]->(c)
MERGE (p)-[:has_value_set]->(vs)
"""

    return query


def execute(tx, row, valueset_nanoid, commit):

    query = """
    MERGE (vs:value_set {nanoid: $valueset_nanoid})
    ON CREATE SET
        vs._commit = $commit,
        vs.handle = "obib_terms_valueset"

    WITH vs

    MATCH (t:term {origin_name:"OBIB"})
    MERGE (vs)-[:has_term]->(t)

    WITH vs

    MATCH (cde:term {
        handle: $cde_handle,
        origin_id: $origin_id,
        origin_name: "caDSR",
        origin_version: "1.00"
    })

    MERGE (p:property {nanoid: $property_nanoid})
    ON CREATE SET
        p._commit = $commit,
        p.handle = $property_handle,
        p.desc = $property_desc,
        p.is_key = false,
        p.is_nullable = false,
        p.is_required = false,
        p.is_strict = true,
        p.model = "OBIB",
        p.value_domain = "value_set",
        p.version = "2023-04-05"

    MERGE (c:concept {nanoid: $concept_nanoid})
    ON CREATE SET
        c._commit = $commit

    MERGE (tag:tag {nanoid: $tag_nanoid})
    ON CREATE SET
        tag.key = "mapping_src",
        tag.value = "OBIB",
        tag._commit = $commit

    MERGE (c)-[:has_tag]->(tag)
    MERGE (p)-[:has_concept]->(c)
    MERGE (cde)-[:represents]->(c)
    MERGE (p)-[:has_value_set]->(vs)
    """

    tx.run(query, **row, valueset_nanoid=valueset_nanoid, commit=commit)


# ---------- MAIN ----------

def main():

    print("Starting OBIB ValueSet pipeline")

    if DRY_RUN:
        init_log()

    driver = None
    if not DRY_RUN:
        driver = GraphDatabase.driver(URI, auth=(USERNAME, PASSWORD))
        driver.verify_connectivity()

    commit = make_commit()
    valueset_nanoid = make_nanoid()

    row = {
        "cde_handle": CDE["cde_handle"],
        "origin_id": CDE["origin_id"],
        "property_handle": CDE["property_handle"],
        "property_desc": CDE["property_desc"],
        "property_nanoid": make_nanoid(),
        "concept_nanoid": make_nanoid(),
        "tag_nanoid": make_nanoid()
    }

    if DRY_RUN:
        query = build_query(row, valueset_nanoid, commit)

        with open(LOG_FILE, "a") as f:
            f.write(query)

    else:
        with driver.session() as session:
            session.execute_write(execute, row, valueset_nanoid, commit)
            print("Commit:", commit)
            print("ValueSet nanoid:", valueset_nanoid)

    if driver:
        driver.close()

    if DRY_RUN:
        finalize_log()
        print(f"CQL written to {LOG_FILE}")

    print("Finished.")


if __name__ == "__main__":
    main()