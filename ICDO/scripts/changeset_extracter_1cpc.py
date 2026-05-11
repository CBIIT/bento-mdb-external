import re
from pathlib import Path

INPUT_FILE = "/Users/apple/Documents/FNL/External Ontology Ingestion Github/ICDO/logs/01_batch_insert_icdo_terms.xml"
OUTPUT_FILE = "new_03_insert_uberon_relationships.xml"

AUTHOR = "Tazeen Shaukat"
START_CHANGESET_ID = 1


def extract_call_blocks(xml_text):
    """
    Extract each CALL { ... } block from neo4j:cypher CDATA sections.
    Assumes each block starts with CALL { and ends with its matching final }.
    """

    cdata_blocks = re.findall(
        r"<neo4j:cypher>\s*<!\[CDATA\[(.*?)\]\]>\s*</neo4j:cypher>",
        xml_text,
        flags=re.DOTALL,
    )

    call_blocks = []

    for block in cdata_blocks:
        text = block.strip()

        # Find all CALL { ... } blocks safely using brace counting
        i = 0
        while i < len(text):
            match = re.search(r"\bCALL\s*\{", text[i:], flags=re.IGNORECASE)

            if not match:
                break

            start = i + match.start()
            brace_start = text.find("{", start)

            depth = 0
            end = None

            for j in range(brace_start, len(text)):
                if text[j] == "{":
                    depth += 1
                elif text[j] == "}":
                    depth -= 1
                    if depth == 0:
                        end = j + 1
                        break

            if end is None:
                raise ValueError("Could not find matching closing brace for CALL block.")

            call_blocks.append(text[start:end].strip())
            i = end

    return call_blocks


def build_liquibase_xml(call_blocks):
    header = """<?xml version='1.0' encoding='UTF-8'?>
<databaseChangeLog 
    xmlns="http://www.liquibase.org/xml/ns/dbchangelog"
    xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
    xmlns:neo4j="http://www.liquibase.org/xml/ns/dbchangelog-ext"
    xsi:schemaLocation="
        http://www.liquibase.org/xml/ns/dbchangelog 
        http://www.liquibase.org/xml/ns/dbchangelog/dbchangelog-latest.xsd">
"""

    changesets = []

    for idx, call_block in enumerate(call_blocks, start=START_CHANGESET_ID):
        changeset = f"""
  <changeSet id="{idx}" author="{AUTHOR}">
    <neo4j:cypher><![CDATA[
{call_block}
    ]]></neo4j:cypher>
  </changeSet>
"""
        changesets.append(changeset)

    footer = "\n</databaseChangeLog>\n"

    return header + "".join(changesets) + footer


def main():
    xml_text = Path(INPUT_FILE).read_text(encoding="utf-8")

    call_blocks = extract_call_blocks(xml_text)

    if not call_blocks:
        raise ValueError("No CALL { ... } blocks found.")

    output_xml = build_liquibase_xml(call_blocks)

    Path(OUTPUT_FILE).write_text(output_xml, encoding="utf-8")

    print(f"Found {len(call_blocks)} CALL blocks.")
    print(f"Wrote split changelog to: {OUTPUT_FILE}")


if __name__ == "__main__":
    main()