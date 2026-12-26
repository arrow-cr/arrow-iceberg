require "uri"
require "arrow-array"
require "arrow-select"
require "arrow-dataset"
require "./schema"
require "./pruning"
require "./scalars"
require "./nested"

module Arrow
  module Iceberg
    # :nodoc:
    # Splits batches so that every data file holds rows of a single partition.
    module Partitioning
      extend self

      # Computes one partition field for the rows of a batch, remembering recent results.
      private class Evaluator
        private MAX_CACHED = 65_536
        @cache = {} of ScalarValue => String?

        def initialize(@field : PartitionField, @type : Arrow::DataType, @iceberg_type : String, @column : Nested::Leaf?)
        end

        def value(row : Int32) : String?
          column = @column || return
          raw = column.value(row)
          return if raw.nil?
          @cache.clear if @cache.size >= MAX_CACHED
          @cache.fetch(raw) { @cache[raw] = PartitionTransform.apply(@field.transform, raw, @type, @iceberg_type) }
        end
      end

      # Yields the partition of every group of rows with batches owned by this method.
      # Fields in `given` take that value; if their source column is present it has to agree.
      def each_group(
        batches : Array(Arrow::RecordBatch),
        schema : IcebergSchema,
        spec : IcebergPartitionSpec,
        given : Hash(String, String),
        pool : Arrow::MemoryPool,
        & : Hash(String, String), Array(Arrow::RecordBatch) ->
      ) : Nil
        groups = {} of Array(String?) => Array({Int32, Array(UInt32)})
        batches.each_with_index do |batch, index|
          evaluators = spec.fields.map do |pf|
            source = schema.field_by_id(pf.source_id)
            # Dropped fields stay in the spec of format version 1 tables.
            next Evaluator.new(pf, Arrow::DataType.null, "", nil) if source.nil? && pf.transform == "void"
            raise Arrow::SchemaError.new("Iceberg partition field #{pf.name.inspect} refers to unknown field #{pf.source_id}") unless source
            Evaluator.new(pf, source.to_arrow_type, source.type, Nested.leaf(batch, schema.name_of(source.id).not_nil!))
          end
          each_row(batch) do |row|
            key = evaluators.map(&.value(row))
            parts = groups[key] ||= [] of {Int32, Array(UInt32)}
            parts << {index, [] of UInt32} unless parts.last?.try(&.[0]) == index
            parts.last[1] << row.to_u32
          end
        end
        partitions = groups.keys.map { |key| partition_of(key, schema, spec, given, batches) }
        if groups.size == 1
          yield partitions[0], batches
          return
        end
        groups.values.each_with_index do |parts, i|
          taken = [] of Arrow::RecordBatch
          begin
            parts.each { |index, rows| taken << Scalars.take(batches[index], rows, pool) }
            yield partitions[i], taken
          ensure
            taken.each(&.release)
          end
        end
      end

      # Table-relative directory of `partition`, encoded so that values cannot add path segments.
      def directory(partition : Hash(String, String)) : String
        String.build do |io|
          partition.each { |k, v| io << URI.encode_path_segment(k) << '=' << URI.encode_path_segment(v) << '/' }
        end
      end

      private def partition_of(key : Array(String?), schema : IcebergSchema, spec : IcebergPartitionSpec, given : Hash(String, String), batches : Array(Arrow::RecordBatch)) : Hash(String, String)
        partition = given.dup
        spec.fields.each_with_index do |pf, i|
          computed = key[i]
          unless expected = given[pf.name]?
            partition[pf.name] = computed if computed
            next
          end
          source = schema.field_by_id(pf.source_id)
          next partition.delete(pf.name) if pf.transform == "void"
          next unless source && (column = schema.column_of(source.id)) && batches.any?(&.schema.index_of?(column.name))
          next if computed && (computed == expected || same_value?(computed, expected, pf, source))
          raise Arrow::SchemaError.new("Batch holds #{computed.inspect} in Iceberg partition #{pf.name.inspect}, but #{expected.inspect} was given")
        end
        partition
      end

      private def same_value?(computed : String, expected : String, pf : PartitionField, source : IcebergField) : Bool
        return false if PartitionTransform.temporal?(pf.transform) || pf.transform.starts_with?("bucket[")
        type = source.to_arrow_type
        left = Literals.parse(computed, type)
        !left.nil? && Arrow::Predicate.compare_values(left, Literals.parse(expected, type)) == 0
      end

      private def each_row(batch : Arrow::RecordBatch, & : Int32 ->) : Nil
        selection = batch.selection
        batch.row_count.times { |i| yield selection ? selection[i].to_i32 : i }
      end
    end
  end
end
