# arrow-iceberg

Pure-Crystal Apache Iceberg v2 table format and OpenAPI REST Catalog (`Arrow::Iceberg`) built directly on `Arrow::RecordBatch`, `Arrow::BatchStream`, `Arrow::Parquet`, `Arrow::Avro`, `Arrow::Dataset`, and `ObjectStore`.

## Features

- **Iceberg v2 Metadata & Schema Evolution:** `IcebergField`, `IcebergSchema`, `IcebergPartitionSpec`, `IcebergSnapshot`, and `IcebergTableMetadata` with explicit field IDs, name-mapping serialization (`schema.name-mapping.default`), and atomic OCC schema evolution via `IcebergTable#evolve_schema(new_schema : Arrow::Schema)` (preserving field IDs by name and assigning new IDs to added columns) and `IcebergTable#add_column(name, data_type, nullable:, doc:)`.
- **Uniform `Arrow::Dataset` Integration:** `IcebergTable` implements `Arrow::Dataset::WritableTable` and `Arrow::Dataset::VersionedTable` (`current_snapshot_id`, `pinned_snapshot_id`, `pinned?`, `at_snapshot`, `as_of`, `snapshot_history`, `refresh`), and `RestClient` implements `Arrow::Dataset::Catalog`.
- **Clear Append & Catalog Return Types:**
  - `IcebergTable#append(...) : Int64` conforms to `Arrow::Dataset::WritableTable#append` and returns the committed snapshot ID; call `IcebergTable#append_snapshot(...) : IcebergSnapshot` when you need the full snapshot object.
  - `RestClient#list_tables(namespace) : Array(String)` conforms to `Arrow::Dataset::Catalog#list_tables` and returns table names; call `RestClient#list_table_identifiers(namespace) : Array(TableIdentifier)` when you need full `{namespace, name}` identifiers.
- **Spec-Compliant Avro Manifests:** Reads and writes Apache Iceberg v2 Avro OCF manifest lists and manifest files via `Arrow::Avro`, including Appendix D binary column bounds and dynamic typed partition records (with JSON fallback).
- **Canonical `Arrow::Predicate` Pruning:** Evaluates `Arrow::Predicate` (aliased as `Arrow::Iceberg::FilePredicate`) against `identity`, `year`, `month`, `day`, `bucket[N]`, and `truncate[N]` partition transforms, per-column min/max/null bounds, and Parquet row-group / Split-Block Bloom Filter statistics.
- **ACID OCC Commits, Delete Files & Time-Travel:** Atomic `put_if_absent` metadata commits with `Arrow::Dataset::OCC.retry`, manifest-level `delete_files`, v2 position-delete file reading/writing (`write_position_deletes`, `add_delete_file`), and `at_snapshot` / `as_of` / `snapshot_history` time-travel views.
- **Shared Error Markers:** `NotFoundError` (`Arrow::Dataset::NotFoundError`), `ConflictError` (`Arrow::Dataset::ConflictError`), `AlreadyExistsError` (`Arrow::Dataset::AlreadyExistsError`), plus `AuthError` and `CatalogError`.
- **Arrow-Native Streaming Scans:** Pull-based `Arrow::BatchStream` scans (`plan_scan`, `scan`, `read_batches`) with positional (`projection:`) or named (`columns:`) projection pushdown, schema-evolution null synthesis, limit slicing, and parallel multi-file decoding under `-Dexecution_context`.
- **Iceberg REST Catalog Client & Server:** Full OpenAPI `RestClient` (OAuth2 `client_credentials` + automatic Bearer token refresh, `/v1/config` discovery, nested `\x1F` namespaces, CRUD, rename, OCC commits) and in-process `RestServer` (`HTTP::Handler` backed by any `ObjectStore`).

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-iceberg:
    github: arrow-cr/arrow-iceberg
    version: ~> 1.0.0
```

**Native prerequisites:** `libzstd-dev`, `libssl-dev`, and `pkg-config` (via `arrow-parquet` and HTTPS REST client).

## Quick Example

```crystal
require "arrow-iceberg"

pool = Arrow::MemoryPool.new
store = ObjectStore::MemoryObjectStore.new
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
])

spec = Arrow::Iceberg::PartitionSpec.identity(schema, ["region"])
table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/orders", schema, partition_spec: spec)

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  Arrow::Utf8ViewArray.from_values(["us", "us"], pool: pool),
  Arrow::Float64Array.from_values([10.0, 25.0], pool: pool),
] of Arrow::ColumnArray)

# #append returns the committed snapshot ID (Int64) per Arrow::Dataset::WritableTable;
# use #append_snapshot to get the full IcebergSnapshot object.
snap_id = begin
  table.append([batch], pool: pool, partition_values: {"region" => "us"})
ensure
  batch.release
end

# Schema evolution via #add_column or #evolve_schema(new_arrow_schema)
table.add_column("tier", Arrow::DataType.utf8_view, nullable: true)

# Canonical Arrow::Predicate prunes manifests, partitions, column bounds, and Parquet row groups
predicates = [Arrow::Predicate.gt("amount", 15.0)]
batches = table.read_batches(columns: ["id", "amount", "tier"], predicates: predicates, pool: pool)
batches.each(&.release)

# VersionedTable time-travel & history
history = table.snapshot_history
historical = table.at_snapshot(snap_id)
as_of_view = table.as_of(Time.utc.to_unix_ms)
```

### REST Catalog Client (`RestClient`)

```crystal
# RestClient implements Arrow::Dataset::Catalog:
# - #list_tables(ns)            => Array(String) (table names)
# - #list_table_identifiers(ns) => Array(Arrow::Iceberg::TableIdentifier)
client = Arrow::Iceberg::RestClient.new("http://127.0.0.1:8181", default_store: store)
table_names = client.list_tables(["analytics"])
identifiers = client.list_table_identifiers(["analytics"])
```

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
```

## License

MIT
