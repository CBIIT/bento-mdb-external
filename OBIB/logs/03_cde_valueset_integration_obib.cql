// Cypher Migration File
// Generated: 2026-03-30 18:03:40.816444

BEGIN


// ---------- CREATE VALUESET ----------
MERGE (vs:value_set {nanoid: "Pmz0m6"})
ON CREATE SET
    vs._commit = "test-OBIB-20260330",
    vs.handle = "obib_terms_valueset"

WITH vs

MATCH (t:term {origin_name:"OBIB"})
MERGE (vs)-[:has_term]->(t)

WITH vs

// ---------- CDE MAPPING ----------
MATCH (cde:term {
    handle: "specimen_material_obib_source",
    origin_id: "11253427",
    origin_name: "caDSR",
    origin_version: "1.00"
})

MERGE (p:property {nanoid: "mwNH2d"})
ON CREATE SET
    p._commit = "test-OBIB-20260330",
    p.handle = "specimen_material_obib_source",
    p.desc = "Specimen material source using OBIB terminology",
    p.is_key = false,
    p.is_nullable = false,
    p.is_required = false,
    p.is_strict = true,
    p.model = "OBIB",
    p.value_domain = "value_set",
    p.version = "2023-04-05"

MERGE (c:concept {nanoid: "8TCpea"})
ON CREATE SET
    c._commit = "test-OBIB-20260330"

MERGE (tag:tag {nanoid: "iKtxAy"})
ON CREATE SET
    tag.key = "mapping_src",
    tag.value = "OBIB",
    tag._commit = "test-OBIB-20260330"

MERGE (c)-[:has_tag]->(tag)
MERGE (p)-[:has_concept]->(c)
MERGE (cde)-[:represents]->(c)
MERGE (p)-[:has_value_set]->(vs)

COMMIT
