require "arrow-array"
require "arrow-select"
require "./errors"
require "./schema"
require "./pruning"

module Arrow
  module Iceberg
    # :nodoc:
    # Columns made of, or picked by, individual values.
    module Scalars
      extend self

      # Column of `type` holding `values`.
      def column(type : Arrow::DataType, values : Array(ScalarValue), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        case type.kind
        when .null?                                     then Arrow::NullColumnArray.new(values.size)
        when .boolean?                                  then Arrow::BooleanArray.from_nullable(values.map(&.as(Bool?)), pool: pool)
        when .int8?                                     then integers(Int8, type, values, pool)
        when .int16?                                    then integers(Int16, type, values, pool)
        when .int32?, .date32?, .time32?                then integers(Int32, type, values, pool)
        when .uint8?                                    then integers(UInt8, type, values, pool)
        when .uint16?                                   then integers(UInt16, type, values, pool)
        when .uint32?                                   then integers(UInt32, type, values, pool)
        when .uint64?                                   then integers(UInt64, type, values, pool)
        when .int64?, .timestamp?, .duration?, .time64? then integers(Int64, type, values, pool)
        when .float32?                                  then floats(Float32, type, values, pool)
        when .float64?                                  then floats(Float64, type, values, pool)
        when .utf8_view?                                then Arrow::Utf8ViewArray.from_nullable(values.map { |v| v.is_a?(Bytes) ? String.new(v) : v.as(String?) }, pool: pool)
        when .binary_view?                              then Arrow::BinaryViewArray.from_nullable(values.map { |v| v.is_a?(String) ? v.to_slice : v.as(Bytes?) }, pool: pool)
        when .fixed_size_binary?
          width = type.fixed_byte_width
          items = values.map do |value|
            bytes = value.is_a?(String) ? value.to_slice : value.as(Bytes?)
            raise TypeCastError.new("#{bytes.size} bytes instead of #{width}") if bytes && bytes.size != width
            bytes
          end
          Arrow::FixedSizeBinaryArray.from_nullable(items, width, pool: pool)
        when .decimal32?, .decimal64?, .decimal256?
          Arrow::Dataset::ColumnAdapter.convert(decimals(Arrow::DataType.decimal128(38, type.decimal_scale), values, pool), type, pool)
        when .decimal128? then decimals(type, values, pool)
        else                   raise Arrow::UnsupportedError.new("Cannot build an Iceberg column of type #{type} from values")
        end
      rescue ex : TypeCastError | OverflowError
        raise Arrow::SchemaError.new("Value does not fit an Iceberg column of type #{type}: #{ex.message}")
      end

      private def decimals(type : Arrow::DataType, values : Array(ScalarValue), pool : Arrow::MemoryPool) : Arrow::Decimal128Array
        items = values.map do |value|
          next if value.nil?
          raise TypeCastError.new("#{value.class} is not an unscaled decimal") unless value.is_a?(Int)
          value.to_i128
        end
        Arrow::Decimal128Array.from_nullable(items, pool: pool, data_type: type)
      end

      # Column repeating `value`.
      def constant(type : Arrow::DataType, value : ScalarValue, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return Arrow::Dataset::ColumnAdapter.nulls(type, length, pool) if value.nil?
        return column(type, [] of ScalarValue, pool) if length == 0
        single = column(type, [value] of ScalarValue, pool)
        if type.fixed_size_binary? || type.decimal256?
          begin
            return Arrow::Parquet::Gather.pick(single, Array(Int32).new(length, 0), pool)
          ensure
            single.release
          end
        end
        one = Arrow::ConstantArray.new(single, length)
        begin
          Arrow::Kernels.materialize_constant(one, pool)
        ensure
          one.release
        end
      end

      # Rows of `batch` at the physical positions `rows`, in that order.
      def take(batch : Arrow::RecordBatch, rows : Array(UInt32), pool : Arrow::MemoryPool, schema : Arrow::Schema = batch.schema) : Arrow::RecordBatch
        selection = Arrow::SelectionVector.from_indices(rows, pool: pool)
        columns = [] of Arrow::ColumnArray
        begin
          batch.columns.each { |col| columns << (col.is_a?(Arrow::NullColumnArray) ? Arrow::NullColumnArray.new(rows.size) : Arrow::Parquet::Gather.take(col, selection, pool)) }
          Arrow::RecordBatch.new(schema, columns, rows.size, nil)
        rescue ex
          columns.each(&.release)
          raise ex
        ensure
          selection.release
        end
      end

      # The selected rows of `batch`, which is retained if these are all.
      def compact(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::RecordBatch
        batch.selection ? take(batch, rows(batch), pool) : batch.retain
      end

      # Physical positions of the selected rows of `batch`.
      def rows(batch : Arrow::RecordBatch) : Array(UInt32)
        selection = batch.selection
        Array(UInt32).new(batch.row_count) { |i| selection ? selection[i].to_u32 : i.to_u32 }
      end

      private def integers(type : T.class, data_type : Arrow::DataType, values : Array(ScalarValue), pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
        items = values.map do |value|
          case value
          when Nil then nil
          when Int then T.new(value)
          else          raise TypeCastError.new("#{value.class} is not an integer")
          end
        end
        Arrow::PrimitiveArray(T).from_nullable(items.map(&.as(T?)), pool: pool, data_type: data_type)
      end

      private def floats(type : T.class, data_type : Arrow::DataType, values : Array(ScalarValue), pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
        items = values.map do |value|
          case value
          when Nil        then nil
          when Int, Float then T.new(value)
          else                 raise TypeCastError.new("#{value.class} is not a number")
          end
        end
        Arrow::PrimitiveArray(T).from_nullable(items.map(&.as(T?)), pool: pool, data_type: data_type)
      end
    end
  end
end
