import re

with open("/Users/apple/Documents/FNL/Uberon Ingestion/logs/insert_uberon_terms.xml", "r") as f:
    content = f.read()

changesets = re.findall(r'(<changeSet[^>]*>.*?</changeSet>)', content, re.DOTALL)

print(f"Found {len(changesets)} changesets")

for cs in changesets:
    cypher_match = re.search(r'<neo4j:cypher><!\[CDATA\[(.*?)\]\]></neo4j:cypher>', cs, re.DOTALL)
    if cypher_match:
        cypher = cypher_match.group(1)
        print("\n--- CYTHER PREVIEW ---\n")
        print(cypher[:500])  # preview first 500 chars