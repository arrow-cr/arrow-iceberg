# arrow-iceberg

Apache Iceberg tables (format versions 1, 2, and 3) and the Iceberg REST catalog, client and server, in pure Crystal. Part of the Arrow shards: rows are `Arrow::RecordBatch`es, files live in any `ObjectStore`.

## Installation

```yaml
dependencies:
  arrow-iceberg:
    github: arrow-cr/arrow-iceberg
    version: ~> 1.0.0
```

**Native prerequisites:** `libzstd-dev`, `libssl-dev`, and `pkg-config` (via `arrow-parquet` and the HTTPS client).

## Quick start

```crystal
require "arrow-iceberg"

pool = Arrow::MemoryPool.new
store = ObjectStore::MemoryObjectStore.new
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("amount", Arrow::DataType.float64),
])

spec = Arrow::Iceberg::PartitionSpec.from_schema(schema, [{"region", "identity"}, {"id", "bucket[16]"}])
table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/orders", schema, partition_spec: spec)

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
  Arrow::Utf8ViewArray.from_values(["us", "eu", "us"], pool: pool),
  Arrow::Float64Array.from_values([10.0, 25.0, 40.0], pool: pool),
] of Arrow::ColumnArray)
snapshot_id = table.append([batch], pool: pool) # rows are split by partition
batch.release

predicates = [Arrow::Predicate.gt("amount", 15.0)]
batches = table.read_batches(columns: ["id", "amount"], predicates: predicates, pool: pool)
batches.each(&.release)
```

Predicates of a scan skip manifests, files, and row groups that cannot match. They do not filter the rows that remain; apply `arrow-ord` or `arrow-select` for that. `scan` returns an `Arrow::BatchStream` instead of an array. Files are decoded in parallel, so their order is not fixed.

`plan_incremental_scan(from, to)` reads only the rows that were appended after the snapshot `from`.

### Nested columns

Structs, lists, and maps can be nested at will. Columns of a struct are named by their path wherever a column name is taken: in projections, predicates, partition and sort fields, identifier fields, and schema changes.

```crystal
table.read_batches(columns: ["id", "address.city"], predicates: [Arrow::Predicate.eq("address.zip", 1010)], pool: pool)
table.add_column("address.country", Arrow::DataType.utf8_view)
table.replace_partition_spec([{"address.city", "truncate[2]"}])
```

## Changing rows

```crystal
alias P = Arrow::Predicate
alias Mode = Arrow::Iceberg::WriteMode

table.delete_where(P.eq("region", "eu"), pool: pool)
table.update_where({"amount" => 0.0} of String => Arrow::PredicateValue, P.lt("id", 2_i64), pool: pool, mode: Mode::MergeOnRead)
table.merge([changes], on: ["id"], pool: pool)                 # update matches, insert the rest
table.overwrite([batch], P.eq("region", "us"), pool: pool)     # replace the rows of a filter; no filter: all rows
table.overwrite_partitions([batch], pool: pool)                # replace the partitions the rows fall into
table.write_equality_deletes([keys], [batch], pool: pool)      # delete by key without reading, and add rows
```

- `mode` is copy-on-write (rewrite the files) or merge-on-read (write position deletes in version 2, deletion vectors in version 3). The default comes from the table's `write.delete.mode`, `write.update.mode`, and `write.merge.mode`.
- `merge` takes `when_matched:` (`Update`, `Delete`, `Keep`), `insert:`, `delete_unmatched:`, and `update_columns:`. It raises when several source rows match one row.
- `update_where` with a block gets batches of the matching rows and returns their replacement.
- Rows that a predicate evaluates to `NULL` for are kept, as in SQL.
- Batches may lack optional columns and columns with a write default.

### Concurrent writers

Every change is one atomic commit. When another writer was faster, the change is validated against what happened and applied again: appends and unrelated changes always succeed, deletes and updates repeat their work when their files changed. `isolation:` (or `write.delete.isolation-level` and so on) is `Serializable` by default, which also takes rows into account that were added meanwhile; `Snapshot` ignores them. `merge` with `when_matched: Keep` also relies on the rows that it matched. A change that cannot be applied raises `ConflictError` and removes the files it wrote.

`CommitStateUnknownError` means that the store or catalog failed in a way that leaves open whether the commit happened. Its files are kept; look at the table before trying again.

An open table whose place was taken by another one raises an error when it is refreshed. Open the new one instead.

## Schema, partitions, and properties

```crystal
table.add_column("tier", Arrow::DataType.utf8_view)
table.add_column("rank", Arrow::DataType.int32, nullable: false, initial_default: 0) # version 3
table.rename_column("amount", "total")
table.update_column("rank", Arrow::DataType.int64) # int to long, float to double, wider decimals, date to timestamp
table.drop_column("tier")
table.reorder_columns(["id", "total", "region", "rank"])
table.evolve_schema(new_schema) # all at once, matched by name

table.replace_partition_spec([{"id", "truncate[100]"}])
table.replace_sort_order([{"id", "identity", Arrow::Iceberg::SortDirection::Ascending, Arrow::Iceberg::NullOrder::First}])
table.update_properties({"write.target-file-size-bytes" => "268435456"}, removals: ["owner"])
table.upgrade_format_version(3)
```

Existing files stay as they are; they are read by field id and pruned with the spec they were written with. Files without field ids are read by the table's `schema.name-mapping.default`. New files are sorted by the sort order.

A column never gets a type that lacks some of its values, such as a narrower integer or a coarser time unit.

## Snapshots, branches, and tags

```crystal
table.at_snapshot(snapshot_id) # read-only views
table.as_of(Time.utc.to_unix_ms)
table.at_ref("audit") # a branch or tag

table.create_tag("2025-q4")
table.create_branch("audit")
table.append([batch], pool: pool, branch: "audit") # all changes take branch:
table.fast_forward("main", "audit")
table.rollback_to(snapshot_id)

staged = table.append([batch], pool: pool, staged: true) # not visible until picked
table.cherry_pick(staged)
```

`cherry_pick` applies snapshots that add files or overwrite partitions dynamically, and publishes each `wap.id` once.

## Maintenance

```crystal
table.expire_snapshots(older_than: 7.days.ago, retain_last: 10) # keeps what branches and tags need
table.rewrite_data_files(pool: pool)                           # combine small files and apply deletes
table.rewrite_manifests
table.remove_orphan_files(older_than: 3.days.ago, dry_run: true)
```

`remove_orphan_files` deletes everything below the table's location that no snapshot refers to, except the directories of other tables and views there. `older_than` protects files of writers that have not committed yet; keep it longer than the longest write.

Appends merge small manifests as `commit.manifest-merge.enabled`, `commit.manifest.min-count-to-merge`, and `commit.manifest.target-size-bytes` say. `write.metadata.delete-after-commit.enabled` and `write.metadata.previous-versions-max` remove old metadata files; those younger than five minutes always stay, since slower writers may still need them. `write.metadata.compression-codec` may be `gzip`.

## Metadata tables

`table.metadata_table(name)` returns a batch for `snapshots`, `history`, `refs`, `metadata_log_entries`, `manifests`, `entries`, `files`, `data_files`, `delete_files`, or `partitions`. Release it after use.

Version 3 rows carry ids: `table.plan_scan(metadata_columns: ["_row_id", "_last_updated_sequence_number"])`.

## REST catalog

```crystal
client = Arrow::Iceberg::RestClient.new("https://catalog.example.com", warehouse: "prod", oauth_credential: "id:secret")
client.create_namespace("sales")
client.create_table("sales", "orders", schema, partition_spec: spec)

table = client.open_table("sales", "orders") # an IcebergTable that commits through the catalog
table.append([batch], pool: pool)

# Create a table together with its contents (staged creation)
client.create_table("sales", "copy", schema) { |t| t.append([batch], pool: pool) }

# Commit changes of several tables at once
client.transaction do |tx|
  tx.table("sales", "orders").delete_where(P.eq("id", 1_i64), pool: pool)
  tx.table("sales", "copy").append([batch], pool: pool)
end
```

- **Authentication:** a bearer `token:`, or OAuth2 client credentials with renewal (`oauth_credential:`, `oauth_scope:`, `oauth_endpoint:`), or `exchange_token`. `properties:` accepts the keys other clients use (`token`, `credential`, `scope`, `oauth2-server-uri`, `header.*`).
- **Views:** `create_view`, `load_view`, `replace_view`, `rename_view`, `drop_view`, `register_view`, and `list_views` keep SQL definitions, which this library does not run.
- **Scan planning:** the catalog plans scans if it supports that and asks for it, or with `properties: {"scan-planning-mode" => "server"}`. Otherwise the client reads the manifests itself.
- **Read restrictions:** rows and columns that the catalog hides are left out or masked in every scan. Tables with restrictions refuse `delete_where`, `update_where`, and `merge`.
- **Stores:** locations are opened with `object_stores:` (an `ObjectStoreRegistry`) or `default_store:`. S3, Google Cloud Storage, and Azure stores serve all names of their scheme (`s3a`, `gcs`, `wasbs`, ...), whichever they are registered for. With `store_factory: ->(location : String, settings : Hash(String, String)) { ... }`, the client asks for vended credentials, passes them on, and renews them before they expire.
- **Failures:** requests that did not reach the server are repeated. When the response of a commit gets lost, the client repeats it with an idempotency key if the server supports that, and otherwise checks whether the table has the change.
- Names are listed in pages of `page_size:`.

`RestServer` is an `HTTP::Handler` for the same API on any `ObjectStore`:

```crystal
handler = Arrow::Iceberg::RestServer.new(store, warehouse_uri: "s3://bucket/warehouse",
  oauth_clients: {"id" => "secret"}, state_path: "catalog.json")
HTTP::Server.new([handler]).listen(8181)
```

- The catalog is kept in memory unless `state_path:` is given. One server may use it, or any number that all have `shared_state: true` and the same `oauth_clients:`. Any of them can continue a scan plan; what it takes is kept for 30 minutes next to the state.
- Repeated commits are recognized by their idempotency key, or by the snapshots they add. Only servers without `shared_state:` promise the former.
- A transaction of several tables writes metadata files that other programs only find once all of its tables are committed.
- Names that are empty, `.`, or `..` are refused. A new table gets a location of its own if the usual one belongs to a table that was renamed.
- `vendor:` returns storage credentials for a location, `restrictor:` what the sender of a request may see of a table.
- `scan_planning_mode:` tells clients who plans scans. Plans that take longer than `planning_wait:` continue in the background. Clients ask for a new plan when the server forgot theirs.
- Metrics reports are accepted and dropped.
- Requests are limited to `max_body_size:`, and those for tokens to 64 KB. Use it behind a server that terminates TLS.

## Compatibility

Checked in both directions against Apache Iceberg for Java 1.12 (Spark 4.1 and the REST fixture), pyiceberg 0.12, and DuckDB 2.0.

| Feature | Read | Write |
| :--- | :--- | :--- |
| Format versions | 1, 2, 3 | 1, 2, 3 |
| Data files | Parquet, ORC, Avro | Same, by `write.format.default` |
| Position deletes | Parquet, ORC, Avro | Same (version 2) |
| Equality deletes | Parquet, ORC, Avro | Same |
| Structs, lists, maps | Yes | Yes |
| `time`, `uuid`, `fixed`, `binary` | Yes | Yes |
| `variant`, `geometry`, `geography` | Yes | Yes (version 3) |
| Deletion vectors | Yes | Yes (version 3) |
| Row lineage, column defaults, nanoseconds, `unknown` | Yes | Yes (version 3) |
| Metadata files | JSON, gzip | JSON, gzip |
| Partition transforms | `identity`, `bucket`, `truncate`, `year`, `month`, `day`, `hour`, `void` | Same |

- The specification has a place for transforms with several arguments but defines none. Those and unknown transforms are kept and never used for pruning. Tables whose current spec has one cannot be written to.
- `uuid` and `variant` columns are recognized by the names of the Arrow extension types `arrow.uuid` and `arrow.parquet.variant`, `geometry` and `geography` by `geoarrow.wkb`.
- Timestamps are microseconds; version 3 also has nanoseconds.
- Metadata records absolute locations. `IcebergTable.create(..., location: "s3://bucket/table")` sets the root; local stores default to a `file://` URI, and those of S3, Google Cloud Storage, and Azure to the URI of their bucket. A table that was moved stays readable.
- A table whose metadata a catalog manages must be changed through that catalog.
- Tables without a catalog need a store whose `put_if_absent` is atomic.

## Interfaces

`IcebergTable` is an `Arrow::Dataset::WritableTable` and `Arrow::Dataset::VersionedTable`, `RestClient` an `Arrow::Dataset::Catalog`. `append` returns the snapshot id; `append_snapshot` the `IcebergSnapshot`. All errors are `Arrow::Error`s: `NotFoundError`, `ConflictError`, `AlreadyExistsError`, `AuthError`, `CatalogError`, `CommitStateUnknownError`, and `StoreError` for failures of the object store.

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

## Contributing

Changes need specs. For anything another implementation reads or writes, check against one of those named under Compatibility as well.

## License

MIT
