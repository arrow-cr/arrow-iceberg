require "json"
require "digest/sha256"
require "arrow-array"
require "arrow-dataset"
require "./errors"
require "./schema"
require "./nested"
require "./scalars"
require "./row_condition"

module Arrow
  module Iceberg
    # What a catalog lets its client see of a table. Scans of tables opened with
    # `RestClient#open_table` obey it, or fail if they cannot.
    #
    # ```
    # restrictions = client.load_table(["shop"], "orders").read_restrictions
    # restrictions.projections.each { |projection| puts "#{projection.field_id}: #{projection.action}" }
    # ```
    struct ReadRestrictions
      # How the values of the field `field_id` have to be changed, such as `"show-last-4"`.
      record Projection, field_id : Int32, action : String do
        # Writes this projection as JSON.
        def to_json(json : JSON::Builder) : Nil
          json.object do
            json.field "field-id", @field_id
            json.field "action", @action
          end
        end
      end

      # Fields whose values are not to be seen as they are.
      getter projections : Array(Projection)

      # Expression, in the JSON form of the REST catalog specification, that is true for the
      # rows that may be seen, or `nil` if that is all of them.
      getter row_filter : JSON::Any?

      def initialize(@projections : Array(Projection) = [] of Projection, @row_filter : JSON::Any? = nil)
      end

      # Reads `read-restrictions` of the response for a table.
      def self.from_json_any(any : JSON::Any) : ReadRestrictions
        projections = (any["required-column-projections"]?.try { |list| list.as_a unless list.raw.nil? } || [] of JSON::Any).map do |item|
          Projection.new(item["field-id"].as_i, item["action"].as_s)
        end
        filter = any["required-row-filter"]?
        new(projections, filter.nil? || filter.raw.nil? ? nil : filter)
      end

      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "required-column-projections", @projections unless @projections.empty?
          json.field "required-row-filter", @row_filter if @row_filter
        end
      end

      # Whether everything may be seen.
      def empty? : Bool
        @projections.empty? && @row_filter.nil?
      end
    end

    # :nodoc:
    # `ReadRestrictions` of the columns of a table.
    class RestrictedView
      # What is true for the rows that may be seen.
      getter condition : Expressions::RowCondition?

      # Predicate for skipping files and row groups without such rows.
      getter pruning : Arrow::Predicate?

      # Raises `Arrow::Error` if `restrictions` are invalid, or if their filter cannot be
      # evaluated.
      def initialize(restrictions : ReadRestrictions, @table : IcebergSchema)
        @actions = {} of Int32 => String
        restrictions.projections.each do |projection|
          raise Arrow::Error.new("Iceberg catalog restricts field #{projection.field_id} twice") if @actions.has_key?(projection.field_id)
          @actions[projection.field_id] = projection.action
        end
        @masked = Set(Int32).new
        @changed = Set(Int32).new
        check_places(@table.fields, false, false)
        if json = restrictions.row_filter
          begin
            condition = RestJson.parse("expression") { Expressions::RowCondition.parse(json, @table) }
            @condition = condition unless condition.constant? == true
            @pruning = Expressions.parse(json, @table) unless floating?(condition)
          rescue ex : Arrow::Error
            raise Arrow::Error.new("Cannot apply the row filter of the Iceberg catalog: #{ex.message}", cause: ex)
          end
        end
      end

      # Iceberg orders NaN, which predicates do not.
      private def floating?(condition : Expressions::RowCondition) : Bool
        condition.columns.any? { |name| @table.field_by_name(name).try(&.type.in?("float", "double")) }
      end

      # Whether a field in `fields` is changed.
      private def check_places(fields : Array(IcebergField), inside : Bool, in_key : Bool) : Bool
        changed = false
        fields.each do |field|
          restricted = @actions.has_key?(field.id)
          raise Arrow::Error.new("Iceberg catalog restricts field #{field.id} as well as a column it is in") if restricted && inside
          raise Arrow::Error.new("Iceberg catalog restricts field #{field.id}, which is the key of a map") if restricted && in_key
          @masked << field.id if restricted || inside
          within = field.children.each_with_index.map { |child, at| check_places([child], restricted || inside, in_key || (field.type == "map" && at == 0)) }.to_a.includes?(true)
          next unless restricted || within
          @changed << field.id
          changed = true
        end
        changed
      end

      # Those of `predicates` that say nothing about values that may not be seen. Which rows
      # the others would leave out would tell what these are.
      def visible(predicates : Array(Arrow::Predicate)) : Array(Arrow::Predicate)
        predicates.flat_map { |predicate| conditions(predicate) }.reject do |predicate|
          predicate.referenced_columns.any? { |name| @table.field_by_name(name).try { |field| @masked.includes?(field.id) } }
        end
      end

      private def conditions(predicate : Arrow::Predicate) : Array(Arrow::Predicate)
        left, right = predicate.left, predicate.right
        predicate.kind.and? && left && right ? conditions(left) + conditions(right) : [predicate]
      end

      # Columns to read in order to return `wanted`: these come first, but have all that
      # the filter needs.
      def read_fields(wanted : Array(IcebergField)) : Array(IcebergField)
        whole = (@condition.try(&.columns) || [] of String).map { |name| @table.column_of(@table.field_by_name(name).not_nil!.id).not_nil! }.uniq!(&.id)
        wanted.map { |field| whole.find(&.id.== field.id) || field } + whole.reject { |field| wanted.any?(&.id.== field.id) }
      end

      # Raises `Arrow::Error` if a restriction of `fields` cannot be applied.
      def check(fields : Array(IcebergField)) : Nil
        fields.each do |field|
          @actions[field.id]?.try { |action| ColumnMask.check(action, field) }
          check(field.children)
        end
      end

      # A new column with what may be seen of `column`, which holds `stored`, as `wanted`.
      def show(column : Arrow::ColumnArray, stored : IcebergField, wanted : IcebergField, salt : Bytes, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        same = stored.to_arrow_type == wanted.to_arrow_type
        return column.retain.as(Arrow::ColumnArray) if same && !@changed.includes?(wanted.id)
        plain = Arrow::Parquet::Gather.plain(column, pool)
        begin
          @actions[wanted.id]?.try { |action| return ColumnMask.apply(action, plain, wanted, salt, pool) }
          return plain.retain.as(Arrow::ColumnArray) if same && !@changed.includes?(wanted.id)
          Casts.rebuild(plain, wanted.to_arrow_type, Casts.parts(wanted.children.size) do |i|
            child = wanted.children[i]
            at = stored.children.index!(&.id.== child.id)
            show(part(plain, at), stored.children[at], child, salt, pool)
          end)
        ensure
          plain.release
        end
      end

      private def part(column : Arrow::ColumnArray, index : Int32) : Arrow::ColumnArray
        case column
        when Arrow::StructArray then column.child(index)
        when Arrow::ListArray   then column.values
        when Arrow::MapArray    then index == 0 ? column.keys : column.values
        else                         raise Arrow::SchemaError.new("Iceberg column of type #{column.data_type} has no parts")
        end
      end
    end

    # :nodoc:
    # What a `RestrictedView` lets through of a scan.
    class RestrictedStream
      include Arrow::BatchStream

      getter schema : Arrow::Schema

      # Hashes are comparable within one scan only.
      @salt : Bytes = Random::Secure.random_bytes(32)
      @returned = 0_i64

      # `inner` returns the columns `stored`, the first of which are for `wanted`, and then
      # `extra` others that are returned as they are.
      def initialize(@inner : Arrow::BatchStream, @view : RestrictedView, @stored : Array(IcebergField), @wanted : Array(IcebergField), @schema : Arrow::Schema, @limit : Int64?, @pool : Arrow::MemoryPool)
      end

      def next_batch : Arrow::RecordBatch?
        loop do
          return if (limit = @limit) && @returned >= limit
          batch = @inner.next_batch || return
          shown = begin
            show(batch)
          ensure
            batch.release
          end
          next unless shown
          @returned += shown.row_count
          return shown
        end
      end

      private def show(batch : Arrow::RecordBatch) : Arrow::RecordBatch?
        rows = Scalars.rows(batch)
        total = rows.size
        if condition = @view.condition
          mask = condition.evaluate(batch)
          rows.select! { |row| mask[row] == 1 }
        end
        @limit.try { |limit| rows.truncate(0, Math.min(rows.size.to_i64, limit - @returned).to_i32) }
        return if rows.empty?
        kept = rows.size == total && batch.selection.nil? ? batch.retain : Scalars.take(batch, rows, @pool)
        begin
          columns = Casts.parts(@schema.fields.size) do |i|
            next kept.columns[@stored.size + i - @wanted.size].retain.as(Arrow::ColumnArray) if i >= @wanted.size
            @view.show(kept.columns[i], @stored[i], @wanted[i], @salt, @pool)
          end
          Arrow::RecordBatch.new(@schema, columns, rows.size, nil)
        ensure
          kept.release
        end
      end

      def close : Nil
        @inner.close
      end
    end

    # :nodoc:
    # The actions that catalogs may require for the values of a column.
    module ColumnMask
      extend self

      private TEXT  = {"mask-alphanum", "show-first-4", "show-last-4"}
      private TIMES = {"truncate-to-year", "truncate-to-month"}
      private HASH  = {"sha-256-global", "sha-256-query-local"}

      private FIXED_TEXT = "XXXXXXXX"

      # A variant object without fields.
      private EMPTY_OBJECT = Bytes[2, 0, 0]

      # Raises `Arrow::Error` unless `action` is known and defined for `field`.
      def check(action : String, field : IcebergField) : Nil
        ok = case action
             when .in?(TEXT)            then field.type == "string"
             when .in?(HASH)            then field.type.in?("string", "int", "long", "binary")
             when .in?(TIMES)           then field.type == "date" || TypeNames.micros?(field.type) || TypeNames.nanos?(field.type)
             when "replace-with-null"   then !field.required?
             when "mask-to-fixed-value" then fixed_value?(field)
             else                            raise Arrow::Error.new("Iceberg catalog requires the unknown action #{action.inspect} for column #{field.name.inspect}")
             end
        return if ok
        raise Arrow::Error.new("Iceberg catalog requires the action #{action.inspect} for column #{field.name.inspect}, which is not defined for #{"required " if field.required?}#{field.type}")
      end

      private def fixed_value?(field : IcebergField) : Bool
        return field.children.all? { |child| fixed_value?(child) } if field.struct?
        !TypeNames.geo?(field.type) && field.type != "unknown"
      end

      # A new column with the result of `action` for `column`, whose values are those of `field`.
      def apply(action : String, column : Arrow::ColumnArray, field : IcebergField, salt : Bytes, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        case action
        when "mask-alphanum"       then map(column, field, pool) { |value| redact(text(value), 0, 0) }
        when "show-first-4"        then map(column, field, pool) { |value| redact(text(value), 4, 0) }
        when "show-last-4"         then map(column, field, pool) { |value| redact(text(value), 0, 4) }
        when "truncate-to-year"    then truncate(column, field, true, pool)
        when "truncate-to-month"   then truncate(column, field, false, pool)
        when "sha-256-global"      then map(column, field, pool) { |value| digest(value, field.type, nil) }
        when "sha-256-query-local" then map(column, field, pool) { |value| digest(value, field.type, salt) }
        when "replace-with-null"   then Arrow::Dataset::ColumnAdapter.nulls(field.to_arrow_type, column.length, pool)
        when "mask-to-fixed-value" then fixed(field, column.length, pool)
        else                            raise Arrow::Error.new("Unknown action #{action.inspect} of an Iceberg catalog")
        end
      end

      private def map(column : Arrow::ColumnArray, field : IcebergField, pool : Arrow::MemoryPool, & : ScalarValue -> ScalarValue) : Arrow::ColumnArray
        values = Array(ScalarValue).new(column.length) do |i|
          value = column.null?(i) ? nil : StatsCollector.extract_value(column, i)
          value.nil? ? nil : (yield value)
        end
        Scalars.column(field.to_arrow_type, values, pool)
      end

      private def text(value : ScalarValue) : String
        value.is_a?(Bytes) ? String.new(value) : value.as(String)
      end

      # `text` with all but its `first` and `last` characters masked.
      private def redact(text : String, first : Int32, last : Int32) : String
        size = text.size
        shown = first + last
        return text if shown > 0 && size <= shown
        String.build(text.bytesize) do |io|
          text.each_char_with_index do |char, i|
            io << case
            when i < first || i >= size - last          then char
            when '0' <= char <= '9'                     then 'n'
            when char.in?('(', ')', ',', '.', '-', '@') then char
            else                                             'x'
            end
          end
        end
      end

      private def truncate(column : Arrow::ColumnArray, field : IcebergField, year : Bool, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        type = field.to_arrow_type
        per_day = type.kind.date32? ? 1_i64 : 86_400_i64 * Casts.per_second(type)
        map(column, field, pool) do |value|
          number = value.as(Int32 | Int64).to_i64
          start = PartitionTransform.period_start(number // per_day, year)
          # A few values are in a period that started before the first one there is.
          raise Arrow::Error.new("Cannot truncate a value of Iceberg column #{field.name.inspect}") if start < Int64::MIN // per_day + 1
          start * per_day
        end
      end

      private def digest(value : ScalarValue, type : String, salt : Bytes?) : ScalarValue
        sha = Digest::SHA256.new
        sha.update(salt) if salt
        case type
        when "int", "long"
          bytes = uninitialized UInt8[8]
          IO::ByteFormat::LittleEndian.encode(value.as(Int).to_i64, bytes.to_slice)
          sha.update(bytes.to_slice[0, type == "int" ? 4 : 8])
        else
          sha.update(value.is_a?(Bytes) ? value : value.as(String).to_slice)
        end
        result = sha.final
        case type
        when "int"    then IO::ByteFormat::LittleEndian.decode(Int32, result)
        when "long"   then IO::ByteFormat::LittleEndian.decode(Int64, result)
        when "string" then result.hexstring
        else               result
        end
      end

      private def fixed(field : IcebergField, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        type = field.to_arrow_type
        case field.type
        when "struct"
          structure(type, Casts.parts(field.children.size) { |i| fixed(field.children[i], length, pool) }, length)
        when "variant"
          structure(type, Casts.parts(2) { |i| Scalars.constant(Arrow::DataType.binary_view, i == 0 ? Arrow::Variant::VariantMetadata.empty.bytes : EMPTY_OBJECT, length, pool) }, length)
        when "list" then Defaults.column(field, Array(JSON::Any?).new(length, JSON::Any.new([] of JSON::Any)), true, pool)
        when "map"
          none = JSON::Any.new({"keys" => JSON::Any.new([] of JSON::Any), "values" => JSON::Any.new([] of JSON::Any)})
          Defaults.column(field, Array(JSON::Any?).new(length, none), true, pool)
        else
          zero = case
                 when type.kind.boolean?                        then false
                 when type.kind.float32?, type.kind.float64?    then 0.0
                 when type.decimal?                             then 0_i128
                 when type.kind.utf8_view?                      then FIXED_TEXT
                 when type.kind.binary_view?                    then Bytes.empty
                 when type.fixed_size_binary?                   then Bytes.new(type.fixed_byte_width)
                 when type.kind.timestamp?, type.kind.duration? then 0_i64
                 else                                                0
                 end
          Scalars.constant(type, zero, length, pool)
        end
      end

      private def structure(type : Arrow::DataType, parts : Array(Arrow::ColumnArray), length : Int32) : Arrow::ColumnArray
        Arrow::Handles.collect do |handles|
          parts.each { |part| handles.add(part) }
          Arrow::StructArray.new(type.struct_fields.map(&.[0]), parts, length, nil, type).as(Arrow::ColumnArray)
        end
      end
    end
  end
end
