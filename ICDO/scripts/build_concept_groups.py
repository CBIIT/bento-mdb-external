import json
import os
import secrets
from datetime import datetime, timezone

# ---------- CONFIG ----------

TERMS_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/ICDO/data/icdo_terms.json"
SYNS_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/ICDO/data/icdo_syns.json"
# REL_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/ICDO/data/icdo_rel.json"

ROWS_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/ICDO/data/icdo_synonym_mapping.json"


# ---------- Generators ----------

def make_nanoid(size=6):
    alphabet = "abcdefghijkmnopqrstuvwxyzABCDEFGHJKMNPQRSTUVWXYZ0123456789"
    return ''.join(secrets.choice(alphabet) for _ in range(size))


# ---------- Load Helpers ----------

def load_json(path):
    if not os.path.exists(path):
        print(f"File not found: {path}")
        return []
    with open(path, "r") as f:
        return json.load(f)


# ---------- MAIN ----------

def main():

    print("Building ICDO concept rows from ALL sources")

    terms = load_json(TERMS_FILE)
    syns = load_json(SYNS_FILE)
   # rels = load_json(REL_FILE)

    all_data = terms + syns 

    if not all_data:
        print("No data found.")
        return

    # ---------- Get commit ----------
    commit_id = all_data[0].get("_commit")

    if not commit_id:
        print("Commit not found.")
        return

    print("Commit:", commit_id)


    # ---------- Collect origin_ids that have syn OR related ----------
    origin_ids = set()

    for row in syns:
        if row.get("_commit") == commit_id and row.get("origin_id"):
            origin_ids.add(row["origin_id"])

    # for row in rels:
    #     if row.get("_commit") == commit_id and row.get("origin_id"):
    #         origin_ids.add(row["origin_id"])

    print(f"Unique origin_ids found: {len(origin_ids)}")

    # ---------- Build rows ----------
    rows = []

    for oid in sorted(origin_ids):  # sorted for deterministic ordering
        rows.append({
            "origin_id": oid,
            "concept_nanoid": make_nanoid(),
            "tag_nanoid": make_nanoid()
        })

    # ---------- Output ----------
    output = {
        "commit": commit_id,
        "generated_at": str(datetime.now()),
        "total_origin_ids": len(rows),
        "rows": rows
    }

    with open(ROWS_FILE, "w") as f:
        json.dump(output, f, indent=2)

    print(f"Saved {len(rows)} rows to {ROWS_FILE}")


if __name__ == "__main__":
    main()