# Neo4j to FalkorDB migration (without APOC)

Migrate graph data from Neo4j to FalkorDB using standard Cypher extraction and CSV loading. The tool does **not** require APOC. APOC only matters if **your application queries** use APOC procedures that you must rewrite for FalkorDB/OpenCypher.

## Capabilities

- Nodes and relationships (CSV extract + load)
- Multi-label nodes (exported once with the full label set; no per-label duplication)
- All relationship types (safe Cypher identifiers + filesystem-safe edge filenames)
- Constraints and indexes (including vector indexes when present in Neo4j)
- Label/property remapping via [`migrate_config.json`](migrate_config.json)
- Multi-tenant extraction and load into separate graphs
- Vector property migration (native `vecf32` values; index recreation when Neo4j had a vector index)
- Loader **merge/upsert** mode (`--merge-mode`)
- Optional FalkorDB auth + ACL user provisioning

**Python loader (this repo):** `neo4j_to_csv_extractor.py` → `falkordb_csv_loader.py`  
**Faster alternative loader (Rust):** [FalkorDB-Loader-RS](https://github.com/FalkorDB/FalkorDB-Loader-RS) (loads the same CSV layout)

## Prerequisites

- Neo4j running and reachable over Bolt (default `bolt://localhost:7687`)
- Python 3 and dependencies:

```bash
python3 -m pip install -r requirements.txt
```

- FalkorDB running (default port `6379`). Quickest local setup (matches [Getting Started](https://docs.falkordb.com/getting-started)):

```bash
docker run -p 6379:6379 -p 3000:3000 --rm falkordb/falkordb:latest
```

Open the built-in [FalkorDB Browser](https://docs.falkordb.com/browser) at http://localhost:3000  
For self-managed server requirements (Valkey/Redis host versions, auth, persistence), see the docs—do not pin outdated Redis-only callouts in app runbooks.

## Step 1: Prepare Neo4j data

Set up Neo4j and load your dataset.  
For a quick sample, use the Movies dataset from Neo4j Browser (`:guide movies`).  
More detail: https://neo4j.com/docs/getting-started/appendix/example-data/

## Step 2: Review migration config

[`migrate_config.json`](migrate_config.json) controls label/property mappings, exclusions, and transformations.

Minimal movies-oriented example (complete JSON):

```json
{
  "label_mappings": {
    "Person": "Person",
    "Movie": "Movie"
  },
  "property_mappings": {
    "Person": {
      "name": "name",
      "born": "birth_year"
    },
    "Movie": {
      "title": "name",
      "released": "release_year"
    }
  },
  "relationship_mappings": {
    "ACTED_IN": "ACTED_IN",
    "DIRECTED": "DIRECTED"
  },
  "relationship_property_mappings": {
    "ACTED_IN": {
      "roles": "roles"
    },
    "REVIEWED": {
      "rating": "rating",
      "summary": "summary"
    }
  },
  "excluded_labels": ["TempNode"],
  "excluded_relationships": ["TEMP_REL"],
  "excluded_properties": {
    "Person": ["internal_id", "temp_field"],
    "Movie": ["debug_info"]
  },
  "data_transformations": {
    "Person": {
      "born": {
        "type": "date_format",
        "from_format": "yyyy",
        "to_format": "yyyy"
      }
    },
    "Movie": {
      "released": {
        "type": "integer_to_string"
      }
    }
  }
}
```

Generate a template from your current Neo4j topology:

```bash
python3 neo4j_to_csv_extractor.py \
  --password <neo4j-password> \
  --generate-template template_migrate_config.json \
  --analyze-only
```

Note: the flag is `--generate-template <filename>`, not `--generate-template.json`.

## Step 3: Extract Neo4j data to CSV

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
- `--uri` / `--username` / `--database` as needed

## Step 4: Load CSV into FalkorDB

Basic load into a named graph (example: `MOVIES`):

```bash
python3 falkordb_csv_loader.py MOVIES --port 6379 --stats
```

### Merge mode (upsert)

Use `--merge-mode` when re-loading or incrementally applying CSVs so rows are upserted with `MERGE` instead of plain `CREATE`:

```bash
# First load (or empty graph)
python3 falkordb_csv_loader.py MOVIES --port 6379 --stats

# Later re-load / refresh from updated CSVs
python3 falkordb_csv_loader.py MOVIES --port 6379 --merge-mode --stats
```

Other useful loader flags:

- `--csv-dir <path>` (default: `csv_output`)
- `--batch-size <N>`
- `--multi-graph` (load each `tenant_*` folder into a separate graph)
- `--username` / `--password` (FalkorDB auth)
- `--debug` (print each query/command before execution)

Authenticated load example:

```bash
python3 falkordb_csv_loader.py MOVIES \
  --port 6379 \
  --username <user> \
  --password <password> \
  --stats
```

## Step 5: Validate migrated data

Prefer the **FalkorDB Browser** (http://localhost:3000): select the target graph (e.g. `MOVIES`) and run Cypher directly—do **not** wrap statements in `GRAPH.QUERY` in the Browser.

### Counts by label and relationship type

```cypher
MATCH (n) RETURN labels(n) AS labels, count(n) AS count ORDER BY count DESC;
MATCH ()-[r]->() RETURN type(r) AS type, count(r) AS count ORDER BY count DESC;
```

### Totals (parity with Neo4j)

```cypher
MATCH (n) RETURN count(n) AS nodes;
MATCH ()-[r]->() RETURN count(r) AS relationships;
```

On Neo4j, run the same totals (and per-label / per-type breakdowns) and compare. Multi-label nodes count **once** on both sides after a correct migration.

### Indexes and constraints

```cypher
CALL db.indexes();
CALL db.constraints();
```

### Sample query parity

Re-run a few application queries (or Movies samples) on both databases and compare results, for example:

```cypher
MATCH p=()-[:REVIEWED]->() RETURN p LIMIT 25;
```

### Cutover / rollback note

Keep Neo4j readable until application smoke tests pass against FalkorDB. Cut clients over only after count, index/constraint, and sample-query checks succeed; keep a rollback path to the Neo4j connection string if needed.

## Multi-label nodes

Neo4j nodes with multiple labels (for example `:Person:Actor`) are exported **once**.  
The CSV `labels` column stores the full set (`Person:Actor`), and the loader creates a single FalkorDB node with all labels. Older behavior wrote the same node into each `nodes_<Label>.csv`, which duplicated nodes and broke endpoint matching for many relationship types.

## Relationship types

Every Neo4j relationship type is extracted (except those listed in `excluded_relationships`).  
Edge files use filesystem-safe names when needed, while the real type is preserved in:

- the CSV `type` column
- `relationship_type_files.json`

Edges are loaded by matching endpoint `id` values (not a single source/target label), so multi-label endpoints remain connected.

## Node `id` property (join key)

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

Verify vector typing:

```cypher
MATCH (n:YourLabel) RETURN typeof(n.your_vector_property) LIMIT 1;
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

Optionally disable the server `default` user after provisioning (use with care; makes auth required):

```bash
python3 falkordb_csv_loader.py MOVIES \
  --provision-username movies_app \
  --provision-password '<password>' \
  --lockdown-default-user
```

If ACL commands require admin privileges, pass `--admin-username` and `--admin-password`.

## End-to-end tests

Integration coverage includes:

- `tests/test_vector_migration_e2e.py` — vector type + index behavior
- `tests/test_multilabel_and_reltype_migration.py` — multi-label / relationship-type handling

```bash
python3 -m unittest tests/test_vector_migration_e2e.py
python3 -m unittest tests/test_multilabel_and_reltype_migration.py
```

## Links

- Repo: https://github.com/FalkorDB/Neo4j-to-FalkorDB
- Config sample: https://github.com/FalkorDB/Neo4j-to-FalkorDB/blob/main/migrate_config.json
- FalkorDB Getting Started: https://docs.falkordb.com/getting-started
- FalkorDB Browser: https://docs.falkordb.com/browser
- High-performance CSV loader (Rust): https://github.com/FalkorDB/FalkorDB-Loader-RS
