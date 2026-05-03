import csv
import json
import secrets
from datetime import datetime, timezone


# ---------- Generators ----------

def make_nanoid(size=6):
    alphabet = "abcdefghijkmnopqrstuvwxyzABCDEFGHJKMNPQRSTUVWXYZ0123456789"
    return ''.join(secrets.choice(alphabet) for _ in range(size))


def make_commit():
    return f"CDEPV-{datetime.now(timezone.utc).strftime('%Y%m%d')}"


# ---------- Helpers ----------

def make_handle(value):
    return value.strip().replace(" ", "_")


def get_origin_name(level):
    level = (level or "").strip().lower()
    
    if level == "preferred":
        return "ICDO"
    elif level == "synonym":
        return "ICDO_SYNONYM"
    elif level == "related":
        return "ICDO_RELATED"
    else:
        return "ICDO_UNKNOWN"


# ---------- Main Conversion ----------

def csv_to_json(csv_path, json_output_path):

    rows = []
    commit_id = make_commit()

    with open(csv_path, mode='r', encoding='utf-8-sig') as csvfile:
        reader = csv.DictReader(csvfile)

        for row in reader:

            label = row.get("Term", "").strip()   
            icdo_code = row.get("ICDO3.2", "").strip()
            level = row.get("Level", "").strip()

            if not label or not icdo_code:
                continue

            json_row = {
                "_commit": commit_id,
                "handle": make_handle(label),
                "nanoid": make_nanoid(),
                "origin_name": get_origin_name(level),
                "origin_id": icdo_code,
                "origin_version": "3.2",
                "origin_definition": "",
                "value": label  
            }

            rows.append(json_row)

    with open(json_output_path, "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2, ensure_ascii=False)

    print(f"Generated {len(rows)} rows.")
    print(f"Saved to {json_output_path}")


# ---------- Run ----------

csv_to_json(
    "/Users/apple/Documents/FNL/External Ontology Ingestion Github/ICDO/data/icdo_rel.csv",
    "icdo_rel.json"
)