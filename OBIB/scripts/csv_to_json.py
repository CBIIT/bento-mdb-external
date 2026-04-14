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

def extract_id_from_url(url):
    """
    Example:
    http://purl.obolibrary.org/obo/OBI_0002511 → 0002511
    """
    if not url:
        return None
    return url.split("_")[-1]


def make_handle(value):
    """
    Replace spaces with underscores
    """
    return value.strip().replace(" ", "_")


# ---------- Main Conversion ----------

def csv_to_json(csv_path, json_output_path):

    rows = []
    commit_id = make_commit()

    with open(csv_path, mode='r', encoding='utf-8-sig') as csvfile:
        reader = csv.DictReader(csvfile)

        for row in reader:

            label = row.get("label", "").strip()
            definition = row.get("definition", "").strip()
            class_url = row.get("class", "").strip()
            parent_url = row.get("parent", "").strip()

            if not label or not class_url:
                continue

            json_row = {
                "_commit": commit_id,
                "handle": make_handle(label),
                "nanoid": make_nanoid(),
                "origin_name": "OBIB",
                "origin_id": extract_id_from_url(class_url),
                "origin_version": "1",
                "origin_definition": definition,
                "value": label,
                "parent_id": extract_id_from_url(parent_url)
            }

            rows.append(json_row)

    with open(json_output_path, "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2, ensure_ascii=False)

    print(f"Generated {len(rows)} rows.")
    print(f"Saved to {json_output_path}")


# ---------- Run ----------

csv_to_json("/Users/apple/Documents/FNL/OBIB/Data Selection/obib_dataset.csv", "obib_terms.json")