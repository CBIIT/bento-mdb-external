import re

INPUT_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/OBIB/logs/03_cde_valueset_integration_obib.cql"
OUTPUT_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/OBIB/logs/03_cde_valueset_integration_obib.xml"
AUTHOR = "Tazeen Shaukat"


def clean_text(text):
    text = text.strip()

    # Remove BEGIN / COMMIT if present
    text = re.sub(r"\bBEGIN\b", "", text)
    text = re.sub(r"\bCOMMIT\b", "", text)

    # Fix escaped characters (just in case)
    text = text.replace("\\n", "\n")
    text = text.replace('\\"', '"')

    return text.strip()


def extract_batches(cql_text):
    """
    Try to extract batched queries.
    If none found -> fallback to single query.
    """
    pattern = r"// -------- BATCH --------(.*?)COMMIT"
    matches = re.findall(pattern, cql_text, re.DOTALL)

    if matches:
        return [clean_text(m) for m in matches if m.strip()]

    # fallback: treat entire file as ONE batch
    return [clean_text(cql_text)]


def generate_xml(batches):
    header = """<?xml version='1.0' encoding='UTF-8'?>
<databaseChangeLog 
    xmlns="http://www.liquibase.org/xml/ns/dbchangelog"
    xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
    xmlns:neo4j="http://www.liquibase.org/xml/ns/dbchangelog-ext"
    xsi:schemaLocation="
        http://www.liquibase.org/xml/ns/dbchangelog 
        http://www.liquibase.org/xml/ns/dbchangelog/dbchangelog-latest.xsd">

"""

    body = ""

    for i, batch in enumerate(batches, start=1):
        body += f"""  <changeSet id="{i}" author="{AUTHOR}">
    <neo4j:cypher><![CDATA[ 
    CALL {{
    {batch}
    }}  
    ]]></neo4j:cypher>
  </changeSet>

"""

    footer = "</databaseChangeLog>"

    return header + body + footer


def main():
    with open(INPUT_FILE, "r") as f:
        cql_text = f.read()

    batches = extract_batches(cql_text)

    xml_content = generate_xml(batches)

    with open(OUTPUT_FILE, "w") as f:
        f.write(xml_content)

    print(f"Generated {OUTPUT_FILE} with {len(batches)} changeSets")


if __name__ == "__main__":
    main()