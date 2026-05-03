# from bento_mdb.flows.update_mdb import liquibase_update_flow

# liquibase_update_flow(
#     changelog_file="/Users/apple/Documents/FNL/bento-mdb/data/obib/new_change_3.xml",
#     mdb_id="fnl-mdb-qa",
#     dry_run=False
# )

from run_cypher import run_cypher_flow

query = ["MATCH (cde:term)-[:specifies_value_set]->(vs:value_set {handle: 'obib_terms_valueset'}) RETURN cde.handle, vs.handle"]
if __name__ == "__main__":
    run_cypher_flow(
        mdb_id="fnl-mdb-qa",   
        query=query
    )