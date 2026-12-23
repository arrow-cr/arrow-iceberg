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
require "./arrow/iceberg/manifest"
require "./arrow/iceberg/metadata"
require "./arrow/iceberg/pruning"
require "./arrow/iceberg/table"
require "./arrow/iceberg/rest_catalog"

module Arrow
  module Iceberg
    VERSION = "0.1.0"
  end
end
