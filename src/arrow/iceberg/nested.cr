require "arrow-array"
require "arrow-parquet"
require "arrow-dataset"
require "arrow-variant"
require "./errors"
require "./schema"
require "./pruning"
require "./scalars"
require "./literals"

module Arrow
  module Iceberg
    # :nodoc:
    # Access to the fields of structs as if they were columns.
    module Nested
      extend self

      # Values of a column, or of a field in structs, which is null where one of them is.
      struct Leaf
        getter column : Arrow::ColumnArray

        # Structs around `#column` that hold nulls.
        getter around : Array(Arrow::ColumnArray)?

        def initialize(@column : Arrow::ColumnArray, @around : Array(Arrow::ColumnArray)? = nil)
        end

        @[AlwaysInline]
        def null?(row : Int32) : Bool
          return true if @column.null?(row)
          around = @around
          around ? around.any?(&.null?(row)) : false
        end

        def value(row : Int32) : ScalarValue
          null?(row) ? nil : StatsCollector.extract_value(@column, row)
        end
      end

      # The column `name` of `batch`, or the struct field with that path, if any.
      def leaf(batch : Arrow::RecordBatch, name : String) : Leaf?
        batch.schema.index_of?(name).try { |i| return Leaf.new(batch.columns[i]) }
        descend(batch.schema.column_names, batch.columns, name, nil) if name.includes?('.')
      end

      private def descend(names : Array(String), columns : Array(Arrow::ColumnArray), path : String, around : Array(Arrow::ColumnArray)?) : Leaf?
        names.each_with_index do |name, i|
          column = columns[i]
          return Leaf.new(column, around) if path == name
          next unless column.is_a?(Arrow::StructArray) && path.starts_with?(name) && path[name.size]? == '.'
          outer = column.null_count > 0 ? (around || [] of Arrow::ColumnArray) + [column.as(Arrow::ColumnArray)] : around
          found = descend(column.field_names, column.children, path[name.size + 1..], outer)
          return found if found
        end
      end

      # Batch of those columns of `batch` that `names` are, or that have the struct field with
      # that path, where the values of these are what the block returns. A struct that was null
      # is not any more then.
      def assign(batch : Arrow::RecordBatch, names : Array(String), pool : Arrow::MemoryPool, &value : Int32, Arrow::Field -> Arrow::ColumnArray) : Arrow::RecordBatch
        changed = {} of Int32 => Arrow::ColumnArray
        begin
          names.each_with_index do |name, i|
            at, path = locate(batch.schema, name)
            column = changed[at]? || batch.columns[at]
            replaced = replace(column, batch.schema[at], path, pool) { |field| value.call(i, field) }
            changed[at]?.try(&.release)
            changed[at] = replaced
          end
          Arrow::RecordBatch.new(Arrow::Schema.new(changed.keys.map { |at| batch.schema[at] }), changed.values, batch.physical_row_count, nil)
        rescue ex
          changed.each_value(&.release)
          raise ex
        end
      end

      # Position of the column with the field `name`, and those in its structs.
      private def locate(schema : Arrow::Schema, name : String) : {Int32, Array(Int32)}
        schema.index_of?(name).try { |at| return {at, [] of Int32} }
        descend(schema.fields, name).try { |path| return {path[0], path[1..]} }
        raise Arrow::SchemaError.new("Column #{name.inspect} does not exist in the Iceberg table")
      end

      private def descend(fields : Array(Arrow::Field), name : String) : Array(Int32)?
        fields.each_with_index do |field, i|
          return [i] if field.name == name
          next unless field.data_type.struct? && name.starts_with?("#{field.name}.")
          descend(field.data_type.child_fields.not_nil!, name[field.name.size + 1..]).try { |rest| return [i] + rest }
        end
      end

      private def replace(column : Arrow::ColumnArray, field : Arrow::Field, path : Array(Int32), pool : Arrow::MemoryPool, &value : Arrow::Field -> Arrow::ColumnArray) : Arrow::ColumnArray
        return value.call(field) if path.empty?
        source = Arrow::Parquet::Gather.plain(column, pool).as(Arrow::StructArray)
        begin
          # What is in a null struct may be anything.
          rows = Array(Int32).new(source.length) { |i| source.null?(i) ? -1 : i } if source.null_count > 0
          parts = Casts.parts(source.field_count) do |i|
            child = source.child(i)
            if i == path[0]
              visible = rows ? Arrow::Parquet::Gather.pick(child, rows, pool) : child.retain.as(Arrow::ColumnArray)
              begin
                replace(visible, field.data_type.child_field(i), path[1..], pool, &value)
              ensure
                visible.release
              end
            else
              rows ? Arrow::Parquet::Gather.pick(child, rows, pool) : child.retain.as(Arrow::ColumnArray)
            end
          end
          Arrow::Handles.collect do |handles|
            parts.each { |part| handles.add(part) }
            Arrow::StructArray.new(source.field_names, parts, source.length, nil, field.data_type).as(Arrow::ColumnArray)
          end
        ensure
          source.release
        end
      end

      # Raises `Arrow::SchemaError` if required parts of `field` are null in `column` where
      # what they are in is not.
      def check_required(column : Arrow::ColumnArray, field : IcebergField, path : String, rows : Enumerable(Int32)) : Nil
        return unless suspicious?(column, field)
        field.type == "variant" ? nil : check_parts(column, field, path, rows)
      end

      private def suspicious?(column : Arrow::ColumnArray, field : IcebergField) : Bool
        each_part(column, field) do |part, child|
          return true if (child.required? && part.null_count > 0) || suspicious?(part, child)
        end
        false
      end

      private def check_parts(column : Arrow::ColumnArray, field : IcebergField, path : String, rows : Enumerable(Int32)) : Nil
        present = rows.reject { |row| column.null?(row) }.to_a
        inner = case column
                when Arrow::ListArray then positions(column.offsets_ptr, present)
                when Arrow::MapArray  then positions(column.offsets_ptr, present)
                else                       present
                end
        each_part(column, field) do |part, child|
          name = "#{path}.#{child.name}"
          raise Arrow::SchemaError.new("Required Iceberg column #{name.inspect} holds nulls") if child.required? && part.null_count > 0 && inner.any? { |row| part.null?(row) }
          check_parts(part, child, name, inner) if child.nested?
        end
      ensure
        Arrow.keep_alive(column)
      end

      private def positions(offsets : Pointer(Int32), rows : Array(Int32)) : Array(Int32)
        found = [] of Int32
        rows.each { |row| offsets[row].upto(offsets[row + 1] - 1) { |at| found << at } }
        found
      end

      private def each_part(column : Arrow::ColumnArray, field : IcebergField, & : Arrow::ColumnArray, IcebergField ->) : Nil
        case column
        when Arrow::StructArray then field.children.each_with_index { |child, i| yield column.children[i], child }
        when Arrow::ListArray   then yield column.values, field.children[0]
        when Arrow::MapArray
          yield column.keys, field.children[0]
          yield column.values, field.children[1]
        end
      end
    end

    # :nodoc:
    # Columns of default values.
    module Defaults
      extend self

      # `length` times the value that rows have which are written without `field`.
      def written(field : IcebergField, length : Int32, pool : Arrow::MemoryPool, path : String = field.name) : Arrow::ColumnArray
        # An absent column would be read as the initial default instead of null.
        if field.required? && field.write_default.nil?
          raise Arrow::SchemaError.new("Required Iceberg column #{path.inspect} is missing")
        end
        constant(field, field.write_default, false, length, pool)
      end

      # Raises `Arrow::SchemaError` unless `json` is a value of `field`.
      def check(json : JSON::Any, field : IcebergField) : Nil
        constant(field, json, true, 1, Arrow::MemoryPool.default).release
      end

      # `length` times the value that rows have which were written before `field` was added.
      def initial(field : IcebergField, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        constant(field, field.initial_default, true, length, pool)
      end

      private def constant(field : IcebergField, json : JSON::Any?, initial : Bool, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        type = field.to_arrow_type
        return Arrow::Dataset::ColumnAdapter.nulls(type, length, pool) if json.nil?
        return Scalars.constant(type, SingleValueJson.parse(json, field.type, type), length, pool) unless field.nested?
        one = column(field, [json] of JSON::Any?, initial, pool)
        begin
          Arrow::Parquet::Gather.pick(one, Array(Int32).new(length, 0), pool)
        ensure
          one.release
        end
      end

      # `value` of `field` in the form in which `arrow-dataset` takes the values of columns
      # that a file does not have.
      def text(value : ScalarValue, field : IcebergField) : String?
        type = field.to_arrow_type
        return Literals.format(value, type, field.type) unless type.time? && value.is_a?(Int32 | Int64)
        per_second = Casts.per_second(type)
        seconds = value.to_i64 // per_second
        "%02d:%02d:%02d.%09d" % {seconds // 3600, seconds // 60 % 60, seconds % 60, value.to_i64 % per_second * (1_000_000_000 // per_second)}
      end

      # Column with the values that `items` are the JSON form of.
      def column(field : IcebergField, items : Array(JSON::Any?), initial : Bool, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        type = field.to_arrow_type
        items = items.map { |json| json unless json.try(&.raw.nil?) }
        unless field.nested?
          return Scalars.column(type, items.map { |json| json.try { |value| SingleValueJson.parse(value, field.type, type) }.as(ScalarValue) }, pool)
        end
        Arrow::Handles.collect do |handles|
          case field.type
          when "struct"
            children = field.children.map do |child|
              # Fields that the struct leaves out have a default of their own.
              values = items.map { |json| json.try { |value| value.as_h[child.id.to_s]? || (initial ? child.initial_default : child.write_default) }.as(JSON::Any?) }
              handles.add(column(child, values, initial, pool)).as(Arrow::ColumnArray)
            end
            Arrow::StructArray.new(field.children.map(&.name), children, items.size, handles.add(validity(items, pool)), type).as(Arrow::ColumnArray)
          when "list"
            offsets = handles.add(offsets(items.map { |json| json.try(&.as_a.size) || 0 }, pool))
            values = handles.add(column(field.children[0], items.flat_map { |json| json.try(&.as_a.map(&.as(JSON::Any?))) || [] of JSON::Any? }, initial, pool))
            Arrow::ListArray.new(offsets, values, items.size, handles.add(validity(items, pool)), 0, type).as(Arrow::ColumnArray)
          else
            sizes = items.map do |json|
              next 0 if json.nil?
              raise Arrow::SchemaError.new("Invalid default #{json.to_json} of an Iceberg map") if json["keys"].as_a.size != json["values"].as_a.size
              json["keys"].as_a.size
            end
            offsets = handles.add(offsets(sizes, pool))
            parts = {"keys", "values"}.map_with_index do |key, i|
              values = items.flat_map { |json| json.try(&.[key].as_a.map(&.as(JSON::Any?))) || [] of JSON::Any? }
              handles.add(column(field.children[i], values, initial, pool)).as(Arrow::ColumnArray)
            end
            entry = Arrow::DataType.struct_type([type.child_field(0), type.child_field(1)])
            entries = handles.add(Arrow::StructArray.new([type.map_key_name, type.map_value_name], parts.to_a, sizes.sum, nil, entry))
            Arrow::MapArray.new(offsets, entries, items.size, handles.add(validity(items, pool)), 0, type).as(Arrow::ColumnArray)
          end
        end
      rescue ex : KeyError | TypeCastError | OverflowError
        raise Arrow::SchemaError.new("Invalid default of Iceberg column #{field.name.inspect}: #{ex.message}")
      end

      private def validity(items : Array(JSON::Any?), pool : Arrow::MemoryPool) : Arrow::ValidityBitmap?
        Arrow::ValidityBitmap.from_bools(items.map { |json| !json.nil? }, pool: pool) if items.any?(&.nil?)
      end

      # Offsets of lists with `sizes` elements.
      def offsets(sizes : Array(Int32), pool : Arrow::MemoryPool) : Arrow::AlignedBuffer
        buffer = Arrow::AlignedBuffer.allocate((sizes.size + 1).to_i64 * sizeof(Int32), pool: pool, zero: false)
        at = 0
        ptr = buffer.as_ptr(Int32)
        ptr[0] = 0
        sizes.each_with_index { |size, i| ptr[i + 1] = at += size }
        buffer
      end
    end

    # :nodoc:
    # Conversions between the types that columns have in files, in Iceberg, and in Arrow.
    module Casts
      extend self

      # Whether `#convert` turns values of type `from`, which is not nested, into `to`.
      def supported?(from : Arrow::DataType, to : Arrow::DataType) : Bool
        return true if from == to || from.null? || (to.null? && !from.nested?)
        case to.kind
        when .int8?, .int16?, .int32?, .int64?, .uint8?, .uint16?, .uint32?, .uint64?, .duration?
          from.integer? || (to.kind.duration? && from.kind.duration?)
        when .float64?                                            then from.kind.float32?
        when .decimal32?, .decimal64?, .decimal128?, .decimal256? then from.decimal? && from.decimal_scale == to.decimal_scale
        when .timestamp?                                          then from.kind.timestamp? || from.kind.date32? || from.kind.int64?
        when .time32?, .time64?                                   then from.time? || from.kind.int64?
        when .utf8_view?, .binary_view?                           then from.kind.utf8_view? || from.kind.binary_view? || from.fixed_size_binary?
        when .fixed_size_binary?                                  then from.kind.binary_view? || from.fixed_size_binary?
        else                                                           false
        end
      end

      # A new reference to `column` as values of type `to`. The parts of nested types are
      # matched by position.
      def convert(column : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        from = column.data_type
        return column.retain.as(Arrow::ColumnArray) if from == to
        return column.with_data_type(to) if from.same_layout?(to)
        return Arrow::NullColumnArray.new(column.length) if to.null?
        case column
        when Arrow::NullColumnArray then return Arrow::Dataset::ColumnAdapter.nulls(to, column.length, pool)
        when Arrow::StructArray
          return rebuild(column, to, parts(column.field_count) { |i| convert_part(column.children[i], to, i, pool) }) if to.struct? && to.struct_fields.size == column.field_count
        when Arrow::ListArray
          return rebuild(column, to, parts(1) { convert_part(column.values, to, 0, pool) }) if to.list?
        when Arrow::MapArray
          return rebuild(column, to, parts(2) { |i| convert_part(i == 0 ? column.keys : column.values, to, i, pool) }) if to.map?
        else
          return convert_values(column, to, pool) unless to.nested?
        end
        raise mismatch(from, to)
      rescue ex : OverflowError
        raise Arrow::Error.new("Iceberg column value of type #{column.data_type} does not fit #{to}", cause: ex)
      end

      # Columns that the block makes, all of which are released if it raises.
      def parts(count : Int32, & : Int32 -> Arrow::ColumnArray) : Array(Arrow::ColumnArray)
        made = [] of Arrow::ColumnArray
        begin
          count.times { |i| made << yield i }
          made
        rescue ex
          made.each(&.release)
          raise ex
        end
      end

      private def convert_part(child : Arrow::ColumnArray, to : Arrow::DataType, index : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        convert(child, to.child_field(index).data_type, pool)
      end

      # `column` as `to` with other `parts`, which it takes over.
      def rebuild(column : Arrow::ColumnArray, to : Arrow::DataType, parts : Array(Arrow::ColumnArray)) : Arrow::ColumnArray
        Arrow::Handles.collect do |handles|
          parts.each { |part| handles.add(part) }
          validity = handles.add(column.validity.try(&.retain))
          case column
          when Arrow::StructArray then Arrow::StructArray.new(to.struct_fields.map(&.[0]), parts, column.length, validity, to).as(Arrow::ColumnArray)
          when Arrow::ListArray   then Arrow::ListArray.new(handles.add(column.offsets.retain), parts[0], column.length, validity, column.offset, to).as(Arrow::ColumnArray)
          when Arrow::MapArray
            entry = Arrow::DataType.struct_type([to.child_field(0), to.child_field(1)])
            entries = handles.add(Arrow::StructArray.new([to.map_key_name, to.map_value_name], parts, parts[0].length, nil, entry))
            Arrow::MapArray.new(handles.add(column.offsets.retain), entries, column.length, validity, column.offset, to).as(Arrow::ColumnArray)
          else raise mismatch(column.data_type, to)
          end
        end
      end

      private def convert_values(column : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        from = column.data_type
        case to.kind
        when .int8?      then integers(column, Int8, to, pool)
        when .int16?     then integers(column, Int16, to, pool)
        when .int32?     then integers(column, Int32, to, pool)
        when .uint8?     then integers(column, UInt8, to, pool)
        when .uint16?    then integers(column, UInt16, to, pool)
        when .uint32?    then integers(column, UInt32, to, pool)
        when .uint64?    then integers(column, UInt64, to, pool)
        when .int64?     then integers(column, Int64, to, pool)
        when .duration?  then integers(column, Int64, to, pool)
        when .timestamp? then timestamps(column, to, pool)
        when .time32?    then times(column, Int32, to, pool)
        when .time64?    then times(column, Int64, to, pool)
        when .float64?
          source = column.as?(Arrow::Float32Array) || raise mismatch(from, to)
          values = source.values_ptr
          build(column, Float64, to, pool) { |i| values[i].to_f64 }
        when .decimal32?, .decimal64?, .decimal128?, .decimal256?
          raise mismatch(from, to) unless from.decimal? && from.decimal_scale == to.decimal_scale
          Arrow::Dataset::ColumnAdapter.convert(column.retain.as(Arrow::ColumnArray), to, pool)
        when .utf8_view?
          return Arrow::Utf8ViewArray.from_nullable(items(column) { |bytes| String.new(bytes) }, pool: pool) if binary?(column)
          raise mismatch(from, to)
        when .binary_view?
          return Arrow::BinaryViewArray.from_nullable(items(column, &.itself), pool: pool) if binary?(column)
          raise mismatch(from, to)
        when .fixed_size_binary? then fixed(column, to, pool)
        else                          raise mismatch(from, to)
        end
      ensure
        Arrow.keep_alive(column)
      end

      private def mismatch(from : Arrow::DataType, to : Arrow::DataType) : Arrow::UnsupportedError
        Arrow::UnsupportedError.new("Cannot convert Iceberg column from #{from} to #{to}")
      end

      private def binary?(column : Arrow::ColumnArray) : Bool
        column.is_a?(Arrow::Utf8ViewArray) || column.is_a?(Arrow::BinaryViewArray) || column.is_a?(Arrow::FixedSizeBinaryArray)
      end

      private def bytes(column : Arrow::ColumnArray, row : Int32) : Bytes
        case column
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray, Arrow::FixedSizeBinaryArray then column.raw_bytes(row)
        else                                                                                raise mismatch(column.data_type, Arrow::DataType.binary_view)
        end
      end

      private def items(column : Arrow::ColumnArray, & : Bytes -> T) : Array(T?) forall T
        Array(T?).new(column.length) { |i| column.null?(i) ? nil : yield bytes(column, i) }
      end

      private def fixed(column : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        raise mismatch(column.data_type, to) unless binary?(column)
        width = to.fixed_byte_width
        buffer = Arrow::AlignedBuffer.allocate(column.length.to_i64 * width, pool: pool, zero: true)
        begin
          column.length.times do |i|
            next if column.null?(i)
            value = bytes(column, i)
            raise Arrow::SchemaError.new("Iceberg value of #{value.size} bytes is not #{to}") if value.size != width
            value.copy_to(buffer.data_ptr + i.to_i64 * width, width)
          end
          Arrow::FixedSizeBinaryArray.new(buffer, column.length, column.validity.try(&.retain), to)
        rescue ex
          buffer.release
          raise ex
        end
      end

      private def integers(column : Arrow::ColumnArray, type : T.class, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
        case column
        when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array, Arrow::UInt8Array, Arrow::UInt16Array, Arrow::UInt32Array, Arrow::UInt64Array
          values = column.values_ptr
          return relabel(column, to) if column.is_a?(Arrow::PrimitiveArray(T))
          build(column, T, to, pool) { |i| T.new(values[i]) }
        else raise mismatch(column.data_type, to)
        end
      ensure
        Arrow.keep_alive(column)
      end

      private def timestamps(column : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        from = column.data_type
        case column
        when Arrow::Int32Array
          raise mismatch(from, to) unless from.kind.date32?
          days = column.values_ptr
          build(column, Int64, to, pool) { |i| days[i].to_i64 * 86_400 * per_second(to) }
        when Arrow::Int64Array
          # Plain numbers count what Iceberg says that the column does.
          rescale(column, from.kind.timestamp? ? from : to, to, Int64, pool)
        else raise mismatch(from, to)
        end
      ensure
        Arrow.keep_alive(column)
      end

      private def times(column : Arrow::ColumnArray, type : T.class, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
        from = column.data_type
        case column
        when Arrow::Int32Array, Arrow::Int64Array
          raise mismatch(from, to) unless from.time? || from.kind.int64?
          rescale(column, from.time? ? from : Arrow::DataType.time64(Arrow::TimeUnit::Microsecond), to, T, pool)
        else raise mismatch(from, to)
        end
      end

      # Values counting another unit of time, rounded down.
      private def rescale(column : Arrow::Int32Array | Arrow::Int64Array, from : Arrow::DataType, to : Arrow::DataType, type : T.class, pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
        before, after = per_second(from), per_second(to)
        return relabel(column, to) if before == after && column.is_a?(Arrow::PrimitiveArray(T))
        values = column.values_ptr
        if after >= before
          factor = after // before
          build(column, T, to, pool) { |i| T.new(values[i].to_i64 * factor) }
        else
          factor = before // after
          build(column, T, to, pool) { |i| T.new(values[i].to_i64 // factor) }
        end
      ensure
        Arrow.keep_alive(column)
      end

      # Ticks of `type` in a second.
      def per_second(type : Arrow::DataType) : Int64
        case type.time_unit
        when Arrow::TimeUnit::Second      then 1_i64
        when Arrow::TimeUnit::Millisecond then 1_000_i64
        when Arrow::TimeUnit::Nanosecond  then 1_000_000_000_i64
        else                                   1_000_000_i64
        end
      end

      private def relabel(column : Arrow::PrimitiveArray(T), to : Arrow::DataType) : Arrow::ColumnArray forall T
        values = column.values.retain
        validity = column.validity.try(&.retain)
        Arrow::PrimitiveArray(T).new(values, column.length, validity, to)
      end

      private def build(column : Arrow::ColumnArray, type : T.class, to : Arrow::DataType, pool : Arrow::MemoryPool, & : Int32 -> T) : Arrow::ColumnArray forall T
        buffer = Arrow::AlignedBuffer.allocate(column.length.to_i64 * sizeof(T), pool: pool, zero: false)
        begin
          values = buffer.as_ptr(T)
          column.length.times { |i| values[i] = column.null?(i) ? T.zero : yield i }
          Arrow::PrimitiveArray(T).new(buffer, column.length, column.validity.try(&.retain), to)
        rescue ex
          buffer.release
          raise ex
        end
      end
    end

    # :nodoc:
    # Variant columns, whose files may hold parts of the values in typed columns.
    module Variants
      extend self

      # A new reference to `column` as metadata and value alone.
      def plain(column : Arrow::StructArray, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        names = column.field_names
        if names == {"metadata", "value"}.to_a
          return Casts.convert(column, to, pool)
        elsif !names.includes?("typed_value") && names.to_set == Set{"metadata", "value"}
          parts = {"metadata", "value"}.map { |name| column.child(names.index!(name)).retain.as(Arrow::ColumnArray) }.to_a
          return Casts.rebuild(column, to, parts)
        end
        # It owns its storage, but only if it accepts it.
        owned = column.retain.as(Arrow::StructArray)
        shredded = begin
          Arrow::Variant::VariantColumn.new(owned)
        rescue ex
          owned.release
          raise ex
        end
        begin
          whole = shredded.unshred(pool)
          begin
            Casts.convert(whole.storage, to, pool)
          ensure
            whole.release
          end
        ensure
          shredded.release
        end
      end

      # The same in the form in which `Arrow::Dataset::SchemaMapping` takes it.
      READER = Arrow::Dataset::SchemaMapping::VariantReader.new { |column, to, pool| plain(column, to, pool) }
    end

    # :nodoc:
    # Brings batches that are to be written into the form that a table has.
    module Conformer
      extend self

      # Raises `Arrow::SchemaError` unless values of type `actual` can be stored in `field`.
      def check(actual : Arrow::DataType, field : IcebergField, path : String = field.name) : Nil
        type = field.to_arrow_type
        actual = plain(actual)
        return if actual == type
        case
        when field.type == "variant"
          return if actual.struct? && actual.struct_fields.any?(&.[0].== "metadata") && actual.struct_fields.any?(&.[0].== "value")
        when field.struct? && actual.struct?
          actual.struct_fields.each do |name, inner|
            child = field.children.find(&.name.== name) || raise Arrow::SchemaError.new("Column #{"#{path}.#{name}".inspect} does not exist in the Iceberg table")
            check(inner, child, "#{path}.#{name}")
          end
          field.children.each do |child|
            next if !child.required? || child.write_default || actual.struct_fields.any?(&.[0].== child.name)
            raise Arrow::SchemaError.new("Required Iceberg column #{"#{path}.#{child.name}".inspect} is missing")
          end
          return
        when field.type == "list" && actual.list_like?
          return check(actual.list_element_type, field.children[0], "#{path}.element")
        when field.type == "map" && actual.map?
          check(actual.map_key_type, field.children[0], "#{path}.key")
          return check(actual.map_value_type, field.children[1], "#{path}.value")
        when type.kind.timestamp? && actual.kind.timestamp? && type.time_unit == actual.time_unit
          return
        end
        raise Arrow::SchemaError.new("Iceberg column #{path.inspect} holds #{type}, got #{actual}")
      end

      # Type of the values of `type`, which may have an encoding of its own.
      private def plain(type : Arrow::DataType) : Arrow::DataType
        while type.kind.dictionary? || type.kind.run_end_encoded?
          type = type.kind.dictionary? ? type.dict_value_type : type.run_value_type
        end
        type
      end

      # A new reference to `column`, which holds values of `field`, as `field.to_arrow_type`.
      # Fields of structs are found by name, and those missing get their default.
      def conform(column : Arrow::ColumnArray, field : IcebergField, pool : Arrow::MemoryPool, path : String = field.name) : Arrow::ColumnArray
        plain = Arrow::Parquet::Gather.plain(column, pool)
        begin
          convert(plain, field, field.to_arrow_type, pool, path)
        ensure
          plain.release
        end
      end

      # Whether `#conform` leaves `column` as it is.
      def conforms?(column : Arrow::ColumnArray, type : Arrow::DataType) : Bool
        column.data_type == type && !column.is_a?(Arrow::ConstantArray) && !has_constants?(column)
      end

      private def has_constants?(column : Arrow::ColumnArray) : Bool
        case column
        when Arrow::StructArray   then column.children.any? { |child| has_constants?(child) }
        when Arrow::ListArray     then has_constants?(column.values)
        when Arrow::MapArray      then has_constants?(column.keys) || has_constants?(column.values)
        when Arrow::ConstantArray then true
        else                           false
        end
      end

      private def convert(column : Arrow::ColumnArray, field : IcebergField, type : Arrow::DataType, pool : Arrow::MemoryPool, path : String) : Arrow::ColumnArray
        actual = column.data_type
        return column.retain.as(Arrow::ColumnArray) if conforms?(column, type)
        if field.type == "variant" && column.is_a?(Arrow::StructArray)
          return Variants.plain(column, type, pool) if column.field_names.includes?("metadata") && column.field_names.includes?("value")
        elsif field.struct? && column.is_a?(Arrow::StructArray)
          column.field_names.each do |name|
            raise Arrow::SchemaError.new("Column #{"#{path}.#{name}".inspect} does not exist in the Iceberg table") unless field.children.any?(&.name.== name)
          end
          parts = part_columns(field) do |child|
            name = "#{path}.#{child.name}"
            at = column.field_names.index(child.name)
            at ? conform(column.child(at), child, pool, name) : Defaults.written(child, column.length, pool, name)
          end
          return Casts.rebuild(column, type, parts)
        elsif field.type == "list" && (column.is_a?(Arrow::ListViewArray) || column.is_a?(Arrow::FixedSizeListArray))
          list = column.is_a?(Arrow::ListViewArray) ? as_list(column, pool) : as_list(column.as(Arrow::FixedSizeListArray), pool)
          begin
            return convert(list, field, type, pool, path)
          ensure
            list.release
          end
        elsif field.type == "list" && column.is_a?(Arrow::ListArray)
          return Casts.rebuild(column, type, part_columns(field) { |child| conform(column.values, child, pool, "#{path}.element") })
        elsif field.type == "map" && column.is_a?(Arrow::MapArray)
          parts = part_columns(field) { |child, i| conform(i == 0 ? column.keys : column.values, child, pool, "#{path}.#{child.name}") }
          return Casts.rebuild(column, type, parts)
        elsif actual == type || (type.kind.timestamp? && actual.kind.timestamp? && type.time_unit == actual.time_unit)
          return Casts.convert(column, type, pool)
        end
        raise Arrow::SchemaError.new("Iceberg column #{path.inspect} holds #{type}, got #{actual}")
      end

      # The same lists one after another, as files have them.
      private def as_list(column : L, pool : Arrow::MemoryPool) : Arrow::ColumnArray forall L
        rows = [] of Int32
        sizes = Array(Int32).new(column.length) do |i|
          next 0 if column.null?(i)
          first, last = column.value_range(i)
          (first...last).each { |row| rows << row }
          last - first
        end
        Arrow::Handles.collect do |handles|
          values = handles.add(Arrow::Parquet::Gather.pick(column.values, rows, pool)).as(Arrow::ColumnArray)
          validity = handles.add(column.validity.try(&.retain))
          Arrow::ListArray.new(handles.add(Defaults.offsets(sizes, pool)), values, column.length, validity, 0, Arrow::DataType.list(column.data_type.child_field)).as(Arrow::ColumnArray)
        end
      end

      private def part_columns(field : IcebergField, & : IcebergField, Int32 -> Arrow::ColumnArray) : Array(Arrow::ColumnArray)
        Casts.parts(field.children.size) { |i| yield field.children[i], i }
      end
    end
  end
end
