require "arrow-array"
require "arrow-select"
require "arrow-predicate"
require "arrow-stats"
require "arrow-parquet"
require "arrow-dataset"
require "arrow-avro"
require "object-store"

require "./arrow/iceberg/errors"
require "./arrow/iceberg/schema"
require "./arrow/iceberg/values"
require "./arrow/iceberg/manifest"
require "./arrow/iceberg/metadata"
require "./arrow/iceberg/pruning"
require "./arrow/iceberg/puffin"
require "./arrow/iceberg/commit"
require "./arrow/iceberg/table"
require "./arrow/iceberg/manifest_pruning"
require "./arrow/iceberg/table_rows"
require "./arrow/iceberg/row_work"
require "./arrow/iceberg/table_evolution"
require "./arrow/iceberg/table_references"
require "./arrow/iceberg/table_maintenance"
require "./arrow/iceberg/metadata_tables"

require "./arrow/iceberg/rest_catalog"

# Apache Arrow ecosystem for Crystal, including pure-Crystal Apache Iceberg
# table format (versions 1, 2, and 3) and OpenAPI REST Catalog support in `Arrow::Iceberg`.
module Arrow
  # Pure-Crystal Apache Iceberg table format (versions 1, 2, and 3) and OpenAPI REST Catalog
  # implementation over `ObjectStore`, `Arrow::Parquet`, `Arrow::Avro`, and
  # `Arrow::Dataset`.
  #
  # ```
  # require "arrow-iceberg"
  #
  # pool = Arrow::MemoryPool.new
  # store = ObjectStore::MemoryObjectStore.new
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  #   Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
  # ])
  #
  # table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/orders", schema)
  # batch = Arrow::RecordBatch.new(schema, [
  #   Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  #   Arrow::Float64Array.from_values([10.0, 50.0], pool: pool),
  # ] of Arrow::ColumnArray)
  # begin
  #   table.append([batch], pool: pool)
  # ensure
  #   batch.release
  # end
  #
  # batches = table.read_batches(
  #   columns: ["id", "amount"],
  #   predicates: [Arrow::Predicate.gt("amount", 20.0)],
  #   pool: pool,
  # )
  # batches.each(&.release)
  # ```
  module Iceberg
    # Current semantic version of the `arrow-iceberg` shard.
    VERSION = "1.0.2"
  end
end
