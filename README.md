# arrow-iceberg

Pure-Crystal Apache Iceberg v2 table format and OpenAPI REST Catalog (`Arrow::Iceberg`) built directly on `Arrow::RecordBatch`, `Arrow::BatchStream`, `Arrow::Parquet`, `Arrow::Avro`, and `ObjectStore`.

## Features

- **Iceberg v2 Metadata & Schema Evolution:** `IcebergField`, `IcebergSchema`, `IcebergPartitionSpec`, `IcebergSnapshot`, and `IcebergTableMetadata` with explicit field IDs, name-mapping serialization, and column add/drop/rename tracking.
- **Spec-Compliant Avro Manifests:** Reads and writes Apache Iceberg v2 Avro OCF manifest lists and manifest files via `Arrow::Avro`, including Appendix D binary column bounds and dynamic typed partition records (with JSON fallback).
- **Partition, Stats & Row-Group Pruning:** Evaluates `FilePredicate` and `Arrow::Parquet::RowGroupPredicate` predicates against `identity`, `year`, `month`, `day`, `bucket[N]`, and `truncate[N]` partition transforms, per-column min/max bounds, and Parquet row-group / SBBF statistics.
- **ACID OCC Commits, Delete Files & Time-Travel:** Atomic `put_if_absent` metadata version commits, manifest-level file deletes, v2 position-delete file reading/writing, and `snapshot_id` / `as_of_timestamp_ms` time-travel views.
- **Arrow-Native Streaming Scans:** Pull-based `Arrow::BatchStream` scans with projection pushdown, schema-evolution null synthesis, limit slicing, and parallel multi-file decoding under `-Dexecution_context`.
- **Iceberg REST Catalog Client & Server:** Full OpenAPI `RestClient` (OAuth2 `client_credentials` + automatic Bearer token refresh, `/v1/config` discovery, nested `\x1F` namespaces, CRUD, rename, OCC commits) and in-process `RestServer` (`HTTP::Handler` backed by any `ObjectStore`).

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-iceberg:
    github: arrow-cr/arrow-iceberg
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `libssl-dev`, and `pkg-config` (via `arrow-parquet`).

## Quick Example

```crystal
require "arrow-iceberg"

pool = Arrow::MemoryPool.default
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

begin
  table.append([batch], pool, partition_values: {"region" => "us"})
ensure
  batch.release
end

predicates = [Arrow::Parquet::RowGroupPredicate.gt("amount", 15.0)]
batches = table.read_batches(columns: ["id", "amount"], predicates: predicates, pool: pool)
batches.each(&.release)
```

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
```
