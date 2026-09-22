# Neo4j to FalkorDB migration (without APOC)
This project migrates data from Neo4j to FalkorDB using standard Cypher and CSV files.
It supports:
- nodes and relationships
- multi-label nodes (exported once with full label set; no per-label duplication)
- all relationship types (safe Cypher identifiers + filesystem-safe edge filenames)
- constraints and indexes
- label/property remapping via config
- multi-tenant extraction/loading
- vector property migration (with vector index handling)

An alternative high-performance loader is available in Rust:
https://github.com/FalkorDB/FalkorDB-Loader-RS

## Prerequisites
- Neo4j running and reachable over Bolt (default `bolt://localhost:7687`)
- FalkorDB running (default port `6379`)
- Python 3
- Dependencies installed:
```bash
python3 -m pip install -r requirements.txt
```

## Step 1: Prepare Neo4j data
Set up Neo4j and load your dataset.
For a quick sample, you can use the Movies dataset from Neo4j Browser (`:guide movies`).

## Step 2: Review migration config
`migrate_config.json` controls label/property mappings, exclusions, and transformations.

If you want a template generated from your current Neo4j topology:
```bash
python3 neo4j_to_csv_extractor.py \
  --password <neo4j-password> \
  --generate-template template_migrate_config.json \
  --analyze-only
```

## Step 3: Extract Neo4j data to CSV
Run full extraction:
```bash
python3 neo4j_to_csv_extractor.py \
  --password <neo4j-password> \
  --config migrate_config.json
```

Main outputs (under `csv_output/`):
- `nodes_*.csv`
- `edges_*.csv`
- `indexes.csv`
- `constraints.csv`
- `property_types.json`
- `load_to_falkordb.cypher`
- `create_indexes_falkordb.cypher`

Useful extractor flags:
- `--nodes-only`
- `--edges-only`
- `--indexes-only`
- `--batch-size <N>`

## Step 4: Load CSV into FalkorDB
Basic load:
```bash
python3 falkordb_csv_loader.py MOVIES --port 6379 --stats
```

Useful loader flags:
- `--csv-dir <path>`
- `--batch-size <N>`
- `--merge-mode` (upsert behavior with `MERGE`)
- `--multi-graph` (load `tenant_*` folders into separate graphs)
- `--debug` (print each query/command before execution)

## Step 5: Validate migrated data
Example checks in FalkorDB:
```cypher
MATCH (n) RETURN labels(n), count(n);
MATCH ()-[r]->() RETURN type(r), count(r);
CALL db.indexes();
CALL db.constraints();
```

Useful parity checks against Neo4j:
```cypher
// Node counts should match (multi-label nodes count once)
MATCH (n) RETURN count(n);
// Relationship type cardinality should match Neo4j
MATCH ()-[r]->() RETURN count(DISTINCT type(r)), count(r);
```

### Multi-label nodes
Neo4j nodes with multiple labels (for example `:Person:Actor`) are exported **once**.
The CSV `labels` column stores the full set (`Person:Actor`), and the loader creates a single
FalkorDB node with all labels. Older behavior wrote the same node into each `nodes_<Label>.csv`,
which duplicated nodes and broke endpoint matching for many relationship types.

### Relationship types
Every Neo4j relationship type is extracted (except those listed in `excluded_relationships`).
Edge files use filesystem-safe names when needed, while the real type is preserved in:
- the CSV `type` column
- `relationship_type_files.json`

Edges are loaded by matching endpoint `id` values (not a single source/target label), so
multi-label endpoints remain connected.

### Node `id` property (join key)
Migration does **not** use Neo4j's deprecated internal `id()`. Instead:
1. Each node export id comes from the node property configured by `node_id_property` (default `id`)
2. If that property is missing on a node, `elementId(n)` is used as fallback
3. The loader creates `CREATE INDEX ON :Label(id)` for every label before loading edges
4. Edge creation matches endpoints with `MATCH (a {id: ...}), (b {id: ...})`

Configure in `migrate_config.json`:
```json
{
  "node_id_property": "id"
}
```

## Vector migration behavior
Vector behavior is intentionally deterministic:

1. **If Neo4j has a vector index**
   - extractor marks the indexed property as `vector` in `property_types.json`
   - loader stores values as native vectors (`vecf32(...)`)
   - loader recreates the corresponding FalkorDB vector index

2. **If Neo4j has no vector index**
   - extractor runs a fallback heuristic and treats sampled numeric lists as vectors
   - current heuristic threshold: **minimum 128 values**
   - loader still stores values as vectors (`vecf32(...)`)
   - no vector index is created unless it existed in Neo4j metadata

You can verify vector typing with:
```cypher
MATCH (n:<Label>) RETURN typeof(n.<vector_property>) LIMIT 1;
```

## Multi-tenant mode
### Extract per tenant
Property-based segregation:
```bash
python3 neo4j_to_csv_extractor.py \
  --password <neo4j-password> \
  --tenant-mode property \
  --tenant-filter tenantId
```

Label-based segregation:
```bash
python3 neo4j_to_csv_extractor.py \
  --password <neo4j-password> \
  --tenant-mode label \
  --tenant-filter TenantLabel
```

### Load into separate graphs
```bash
python3 falkordb_csv_loader.py MYAPP --multi-graph --port 6379
```

This creates graphs like:
- `MYAPP_tenantA`
- `MYAPP_tenantB`

## Optional: FalkorDB auth and ACL provisioning
Use existing credentials for loading:
```bash
python3 falkordb_csv_loader.py MOVIES \
  --username <user> \
  --password <password>
```

Provision/update a dedicated ACL user after migration:
```bash
python3 falkordb_csv_loader.py MOVIES \
  --provision-username movies_app \
  --provision-password '<password>'
```

Optionally disable Redis `default` user after provisioning:
```bash
python3 falkordb_csv_loader.py MOVIES \
  --provision-username movies_app \
  --provision-password '<password>' \
  --lockdown-default-user
```

If ACL commands require admin privileges:
- pass `--admin-username` and `--admin-password`.

## End-to-end vector migration tests
Integration tests are in:
- `tests/test_vector_migration_e2e.py`

Run:
```bash
python3 -m unittest tests/test_vector_migration_e2e.py
```

The test suite validates:
- Neo4j vector index present → FalkorDB vector type + vector index
- Neo4j vector index absent → FalkorDB vector type only (no vector index)
