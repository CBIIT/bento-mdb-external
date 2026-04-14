# from bento_mdb.flows.update_mdb import liquibase_update_flow

# liquibase_update_flow(
#     changelog_file="/Users/apple/Documents/FNL/bento-mdb/data/uberon/insert_uberon_syns.xml",
#     mdb_id="fnl-mdb-qa",
#     dry_run=False
# )

from run_cypher import run_cypher_flow

query = ["MATCH (c:concept {nanoid: '3VEeso', _commit: 'test-Uberon-20260317'})-[:has_tag]->(tag:tag {key:'mapping_src', value:'UBERON'}) RETURN tag;"]
if __name__ == "__main__":
    run_cypher_flow(
        mdb_id="fnl-mdb-qa",   
        query=query
    )