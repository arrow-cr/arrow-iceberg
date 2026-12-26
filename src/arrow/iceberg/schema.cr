require "./fields"

module Arrow
  module Iceberg
    # Apache Iceberg v2 schema with explicit integer field IDs and schema evolution support.
    #
    # ```
    # arrow_schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
    # ischema = Arrow::Iceberg::IcebergSchema.from_arrow_schema(arrow_schema)
    # evolved = ischema.add_column("tier", Arrow::DataType.utf8_view, nullable: true)
    # ```
    class IcebergSchema
      # Integer schema version identifier within table metadata.
      getter schema_id : Int32

      # Ordered list of `IcebergField` column definitions.
      getter fields : Array(IcebergField)

      # Optional list of field IDs forming the table's row identifier key.
      getter identifier_field_ids : Array(Int32)

      @by_id : Hash(Int32, IcebergField)
      @by_name : Hash(String, IcebergField)
      # Where nested fields are, by id.
      @places : Hash(Int32, FieldPlace)?

      # Creates a new `IcebergSchema` with `schema_id`, `fields`, and optional `identifier_field_ids`.
      def initialize(
        @schema_id : Int32,
        @fields : Array(IcebergField),
        @identifier_field_ids : Array(Int32) = [] of Int32,
      )
        @by_id = Hash(Int32, IcebergField).new(initial_capacity: @fields.size)
        @by_name = Hash(String, IcebergField).new(initial_capacity: @fields.size)
        @fields.each do |f|
          @by_id[f.id] = f
          @by_name[f.name] ||= f
        end
        @fields.each_with_index { |field, i| index_children(field, FieldPlace.new(field.name, [i], false, false)) if field.nested? }
      end

      private def index_children(field : IcebergField, place : FieldPlace) : Nil
        places = @places ||= {} of Int32 => FieldPlace
        field.children.each_with_index do |child, i|
          at = FieldPlace.new("#{place.name}.#{child.name}", place.path + [i], place.repeated? || !field.struct?, place.optional? || field.nullable?)
          @by_id[child.id] ||= child
          @by_name[at.name] ||= child
          places[child.id] ||= at
          index_children(child, at) if child.nested?
        end
      end

      # Builds an `IcebergSchema` from an `Arrow::Schema`, assigning sequential field IDs
      # starting from `starting_field_id`: first to the columns, then to the fields in them.
      def self.from_arrow_schema(
        schema : Arrow::Schema,
        schema_id : Int32 = 0,
        starting_field_id : Int32 = 1,
        format_version : Int32 = 2,
      ) : IcebergSchema
        last = starting_field_id - 1
        new(schema_id, IcebergField.from_arrow_fields(schema.fields, format_version, -> { last += 1 }))
      end

      # Converts this Iceberg schema back into an `Arrow::Schema`.
      def to_arrow_schema : Arrow::Schema
        Arrow::Schema.new(@fields.map(&.to_arrow_field))
      end

      # :nodoc:
      # What predicates can be about: the columns, and the fields of structs by their path.
      getter filter_schema : Arrow::Schema do
        found = @fields.map(&.to_arrow_field)
        names = found.map(&.name).to_set
        @places.try &.each do |id, place|
          next if place.repeated? || !names.add?(place.name)
          field = @by_id[id].to_arrow_field.with_name(place.name)
          found << (place.optional? ? field.with_nullable(true) : field)
        end
        Arrow::Schema.new(found)
      end

      # Looks up a column or nested field by its integer `id`, returning `nil` if absent.
      def field_by_id(id : Int32) : IcebergField?
        @by_id[id]?
      end

      # Looks up a column by `name`, or a nested field by its path, such as `"address.city"`,
      # `"tags.element"`, or `"prices.value"`. Returns `nil` if absent.
      def field_by_name(name : String) : IcebergField?
        @by_name[name]?
      end

      # Returns the name of the column with the given `id`, or the path of the nested field.
      def name_of(id : Int32) : String?
        place(id).try(&.name)
      end

      # :nodoc:
      # Where the field with `id` is.
      def place(id : Int32) : FieldPlace?
        @places.try(&.[id]?) || @fields.index(&.id.== id).try { |i| FieldPlace.new(@fields[i].name, [i], false, false) }
      end

      # :nodoc:
      # The column that has the field with `id`.
      def column_of(id : Int32) : IcebergField?
        place(id).try { |found| @fields[found.path[0]] }
      end

      # Yields all columns and nested fields.
      def each_field(&block : IcebergField ->) : Nil
        @fields.each do |field|
          block.call(field)
          field.each_nested(&block)
        end
      end

      # :nodoc:
      # Whether bounds and partition values of all fields look the same as in `other`.
      def same_values?(other : IcebergSchema) : Bool
        return true if same?(other)
        same = true
        each_field do |field|
          found = other.field_by_id(field.id) if same && !field.nested?
          same = false if found && !field.same_values?(found)
        end
        same
      end

      # Returns the highest assigned field ID in `#fields`, or `0` if empty.
      def max_field_id : Int32
        @fields.max_of?(&.max_id) || 0
      end

      # Returns the columns `names` in that order. Nested fields are given by their path, which
      # leaves only those parts of their column.
      #
      # ```
      # schema.select(["id", "address.city"]).to_arrow_schema # => id, address: Struct<city>
      # ```
      def select(names : Array(String)) : IcebergSchema
        order = [] of Int32
        wanted = Set(Int32).new
        names.each do |name|
          field = @by_name[name]? || raise Arrow::SchemaError.new("Column #{name.inspect} does not exist in the Iceberg table")
          wanted << field.id
          column = column_of(field.id).not_nil!
          order << column.id unless order.includes?(column.id)
        end
        IcebergSchema.new(@schema_id, order.map { |id| prune(@by_id[id], wanted).not_nil! })
      end

      # :nodoc:
      # `field` with only those parts that are, contain, or are in one of `ids`.
      def prune(field : IcebergField, ids : Set(Int32)) : IcebergField?
        return field if ids.includes?(field.id)
        return unless field.nested?
        kept = field.children.compact_map { |child| prune(child, ids) }
        return if kept.empty?
        # A map needs its keys.
        kept = [field.children[0], kept[-1]] if field.type == "map" && kept.size < 2 && kept[0].name == "value"
        kept = field.children if field.type == "map" && kept.size < 2
        field.with(children: kept)
      end

      # Returns a new `IcebergSchema` with an appended column and incremented schema/field IDs.
      def add_column(
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        doc : String? = nil,
        new_schema_id : Int32? = nil,
        field_id : Int32? = nil,
      ) : IcebergSchema
        meta = doc ? {"doc" => doc} : nil
        afield = Arrow::Field.new(name, data_type, nullable: nullable, metadata: meta)
        add_column(afield, new_schema_id: new_schema_id, field_id: field_id)
      end

      # Returns a new `IcebergSchema` with `field` appended and incremented schema/field IDs.
      def add_column(
        field : Arrow::Field,
        new_schema_id : Int32? = nil,
        field_id : Int32? = nil,
      ) : IcebergSchema
        if @fields.any?(&.name.== field.name)
          raise Arrow::SchemaError.new("Column #{field.name.inspect} already exists in Iceberg schema #{@schema_id}")
        end
        assigned_id = field_id || (max_field_id + 1)
        sid = new_schema_id || (@schema_id + 1)
        IcebergSchema.new(sid, @fields + [IcebergField.from_arrow_field(field, assigned_id)], @identifier_field_ids.dup)
      end

      # Evolves this schema to match `new_schema`, preserving field IDs for existing
      # columns by name and assigning monotonically increasing field IDs to new columns.
      # The same goes for the fields of structs, also those in lists and maps.
      def evolve(
        new_schema : Arrow::Schema,
        new_schema_id : Int32,
        last_column_id : Int32,
        format_version : Int32 = 2,
      ) : {IcebergSchema, Int32}
        last = Math.max(last_column_id, max_field_id)
        fields = evolve_fields(@fields, new_schema.fields, format_version, "", -> { last += 1 })
        evolved = IcebergSchema.new(new_schema_id, fields)
        kept = @identifier_field_ids.select { |id| evolved.field_by_id(id) }
        {IcebergSchema.new(new_schema_id, fields, kept), last}
      end

      # :nodoc:
      # The same for the field with `id` alone, at any level, which becomes `field`.
      def evolve_at(id : Int32, field : Arrow::Field, new_schema_id : Int32, last_column_id : Int32, format_version : Int32) : {IcebergSchema, Int32}
        last = Math.max(last_column_id, max_field_id)
        fields = @fields.map { |existing| evolve_within(existing, id, field, format_version, -> { last += 1 }) }
        evolved = IcebergSchema.new(new_schema_id, fields)
        {IcebergSchema.new(new_schema_id, fields, @identifier_field_ids.select { |known| evolved.has_field?(known) }), last}
      end

      private def evolve_within(existing : IcebergField, id : Int32, field : Arrow::Field, format_version : Int32, next_id : -> Int32) : IcebergField
        return evolve_field(existing, field, format_version, name_of(id).not_nil!, next_id) if existing.id == id
        return existing unless existing.nested?
        children = existing.children.map { |child| evolve_within(child, id, field, format_version, next_id) }
        # Keys that differ have to stay different.
        if existing.type == "map" && children[0] != existing.children[0]
          raise Arrow::SchemaError.new("Cannot change the keys of Iceberg map #{name_of(existing.id).inspect}")
        end
        existing.with(children: children)
      end

      private def evolve_fields(existing : Array(IcebergField), fields : Array(Arrow::Field), format_version : Int32, prefix : String, next_id : -> Int32) : Array(IcebergField)
        known = existing.to_h { |field| {field.name, field} }
        added = {} of String => Int32
        fields.each { |field| added[field.name] = next_id.call unless known.has_key?(field.name) }
        fields.map do |field|
          if found = known[field.name]?
            evolve_field(found, field, format_version, "#{prefix}#{field.name}", next_id)
          else
            IcebergField.from_arrow_field(field, added[field.name], format_version, &next_id)
          end
        end
      end

      # `field` with the id of `existing`, if Iceberg allows changing `existing` to it.
      private def evolve_field(existing : IcebergField, field : Arrow::Field, format_version : Int32, path : String, next_id : -> Int32) : IcebergField
        dt = field.data_type
        if dt == existing.to_arrow_type
          # The Arrow type alone does not tell a UUID from other binary values, for example.
          evolved = existing.with(required: !field.nullable?, doc: field.metadata.try(&.["doc"]?))
        elsif existing.nested?
          fields = case
                   when existing.struct? && dt.struct?           then dt.child_fields
                   when existing.type == "list" && dt.list_like? then [dt.child_field.with_name("element")]
                   when existing.type == "map" && dt.map?        then [dt.child_field(0).with_name("key").with_nullable(false), dt.child_field(1).with_name("value")]
                   end
          raise Arrow::SchemaError.new("Cannot change Iceberg column #{path.inspect} from #{existing.type} to #{dt}") unless fields
          raise Arrow::SchemaError.new("Iceberg struct #{path.inspect} needs a field") if fields.empty?
          children = evolve_fields(existing.children, fields, format_version, "#{path}.", next_id)
          if existing.type == "map" && !same_key?(existing.children[0], children[0])
            raise Arrow::SchemaError.new("Cannot change the keys of Iceberg map #{path.inspect}")
          end
          evolved = existing.with(required: !field.nullable?, doc: field.metadata.try(&.["doc"]?), children: children)
        else
          evolved = IcebergField.from_arrow_field(field, existing.id, format_version, &next_id)
          unless evolved.type == existing.type || promotion?(existing, evolved, format_version)
            raise Arrow::SchemaError.new("Cannot change Iceberg column #{path.inspect} from #{existing.type} to #{evolved.type}")
          end
          unless holds_all?(evolved.to_arrow_type, existing.to_arrow_type)
            raise Arrow::SchemaError.new("Cannot change Iceberg column #{path.inspect} from #{existing.to_arrow_type} to #{evolved.to_arrow_type}, which does not have all of its values")
          end
          evolved = evolved.with(
            initial_default: SingleValueJson.convert(existing.initial_default, existing, evolved),
            write_default: SingleValueJson.convert(existing.write_default, existing, evolved),
          )
        end
        if evolved.required? && !existing.required?
          raise Arrow::SchemaError.new("Cannot make optional Iceberg column #{path.inspect} required")
        end
        evolved
      end

      # Whether an integer or time type has all values of another one.
      private def holds_all?(type : Arrow::DataType, other : Arrow::DataType) : Bool
        if type.integer? && other.integer?
          return false if signed?(other) && !signed?(type)
          digits(type) >= digits(other)
        elsif (unit = type.time_unit) && (known = other.time_unit)
          unit >= known
        else
          true
        end
      end

      private def signed?(type : Arrow::DataType) : Bool
        type.kind.in?(Arrow::TypeKind::Int8, Arrow::TypeKind::Int16, Arrow::TypeKind::Int32, Arrow::TypeKind::Int64)
      end

      # Bits of the greatest value.
      private def digits(type : Arrow::DataType) : Int32
        case type.kind
        when .int8?   then 7
        when .uint8?  then 8
        when .int16?  then 15
        when .uint16? then 16
        when .int32?  then 31
        when .uint32? then 32
        when .int64?  then 63
        else               64
        end
      end

      # Whether keys keep their fields, so that keys that differ stay different.
      private def same_key?(before : IcebergField, after : IcebergField) : Bool
        before.id == after.id && before.children.size == after.children.size && before.children.zip(after.children).all? { |a, b| same_key?(a, b) }
      end

      private def promotion?(from : IcebergField, to : IcebergField, format_version : Int32) : Bool
        case from.type
        when "unknown" then format_version >= 3
        when "date"    then format_version >= 3 && to.type.in?("timestamp", "timestamp_ns")
        when "int"     then to.type == "long"
        when "float"   then to.type == "double"
        when .starts_with?("decimal")
          return false unless to.type.starts_with?("decimal")
          a, b = from.to_arrow_type, to.to_arrow_type
          a.decimal_scale == b.decimal_scale && a.decimal_precision <= b.decimal_precision
        else false
        end
      end

      # Serializes this schema to Apache Iceberg v2 JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "type", "struct"
          json.field "schema-id", @schema_id
          json.field "fields" do
            json.array do
              @fields.each(&.to_json(json))
            end
          end
          unless @identifier_field_ids.empty?
            json.field "identifier-field-ids" do
              json.array do
                @identifier_field_ids.each { |id| json.number(id) }
              end
            end
          end
        end
      end

      # Raises `Arrow::SchemaError` if a column has a type that `format_version` does not define,
      # or a name or id that is used twice.
      def validate!(format_version : Int32) : Nil
        raise Arrow::SchemaError.new("Iceberg schema #{@schema_id} uses a column name twice") if @fields.uniq(&.name).size != @fields.size
        @fields.each(&.validate_type(format_version))
        ids = [] of Int32
        each_field { |field| ids << field.id }
        raise Arrow::SchemaError.new("Iceberg schema #{@schema_id} uses a field id twice") if ids.uniq.size != ids.size
      end

      # :nodoc:
      # Raises `Arrow::SchemaError` unless the field `id` may identify rows: it and all structs
      # that it is in have to be required, and it may be neither in a list or map nor a
      # floating-point number.
      def validate_identifier!(id : Int32) : Nil
        field = field_by_id(id) || raise Arrow::SchemaError.new("Iceberg schema #{@schema_id} has no field #{id} to identify rows")
        found = place(id).not_nil!
        return if field.required? && !found.optional? && !found.repeated? && !field.nested? && !field.type.in?("float", "double", "variant", "unknown") && !TypeNames.geo?(field.type)
        raise Arrow::SchemaError.new("Iceberg column #{found.name.inspect} cannot identify rows: it has to be required, as all structs around it, and neither nested nor a floating-point number")
      end

      # Whether a column or nested field has the id `id`.
      def has_field?(id : Int32) : Bool
        !field_by_id(id).nil?
      end

      # Serializes this schema to a JSON string.
      def to_json_string : String
        JSON.build { |json| to_json(json) }
      end

      # Deserializes an `IcebergSchema` from parsed Iceberg v2 JSON.
      def self.from_json_any(any : JSON::Any) : IcebergSchema
        any = JSON::Any.new(any.as_h)
        sid = any["schema-id"]?.try(&.as_i?) || 0
        raw_fields = any["fields"]?.try(&.as_a?) || raise Arrow::SchemaError.new("Iceberg schema missing 'fields'")
        fields = raw_fields.map { |f| IcebergField.from_json_any(f) }
        ident_ids = [] of Int32
        if raw_ids = any["identifier-field-ids"]?.try(&.as_a?)
          raw_ids.each { |i| ident_ids << i.as_i }
        end
        new(sid, fields, ident_ids)
      rescue ex : KeyError | TypeCastError | OverflowError
        raise Arrow::SchemaError.new("Invalid Iceberg schema JSON: #{ex.message}")
      end

      # Returns `true` if `other` has the same schema ID, fields, and identifier field IDs.
      def ==(other : IcebergSchema) : Bool
        @schema_id == other.schema_id && @fields == other.fields && @identifier_field_ids == other.identifier_field_ids
      end
    end

    # :nodoc:
    # Where a field is in a schema.
    #
    # - `name` : its path, with a dot between the names
    # - `path` : position of the column, then that of each part
    # - `repeated` : whether it is in a list or map, so that rows may have several values
    # - `optional` : whether a struct, list, or map around it may be null
    record FieldPlace, name : String, path : Array(Int32), repeated : Bool, optional : Bool do
      def repeated? : Bool
        @repeated
      end

      def optional? : Bool
        @optional
      end
    end

    # Iceberg v2 partition transform evaluation and validation:
    # `"identity"`, `"year"`, `"month"`, `"day"`, `"bucket[N]"`, `"truncate[N]"`, `"void"`.
    #
    # ```
    # Arrow::Iceberg::PartitionTransform.validate!("bucket[16]")
    # Arrow::Iceberg::PartitionTransform.monotonic?("day") # => true
    # Arrow::Iceberg::PartitionTransform.apply("truncate[3]", "abcdef", Arrow::DataType.utf8_view)
    # # => "abc"
    # ```
    module PartitionTransform
      extend self

      # Regular expression matching parameterized `bucket[N]` partition transforms.
      BUCKET_RE = /\Abucket\[(\d+)\]\z/

      # Regular expression matching parameterized `truncate[N]` partition transforms.
      TRUNCATE_RE = /\Atruncate\[(\d+)\]\z/

      # Whether `transform` can be evaluated. Metadata may name others, which are ignored
      # when reading.
      def known?(transform : String) : Bool
        validate!(transform)
        true
      rescue ArgumentError
        false
      end

      # Validates that `transform` is a supported Iceberg partition transform string.
      # Raises `ArgumentError` if unsupported or if `N <= 0` for `bucket[N]` / `truncate[N]`.
      def validate!(transform : String) : Nil
        case transform
        when "identity", "year", "month", "day", "hour", "void"
          return
        when BUCKET_RE, TRUNCATE_RE
          n = $1.to_i?
          raise ArgumentError.new("Iceberg partition transform requires a width in 1..#{Int32::MAX}, got #{transform.inspect}") unless n && n > 0
        else
          raise ArgumentError.new("Unsupported Iceberg partition transform: #{transform.inspect}")
        end
      end

      # Raises `Arrow::SchemaError` if `transform` is not defined for `data_type`.
      def validate_source!(transform : String, column : String, data_type : Arrow::DataType) : Nil
        kind = data_type.kind
        ok = case transform
             when "year", "month", "day" then kind.date32? || kind.timestamp?
             when "hour"                 then kind.timestamp?
             when BUCKET_RE
               data_type.integer? || data_type.decimal? || kind.date32? || data_type.time? || kind.timestamp? || kind.utf8_view? || kind.binary_view? || kind.fixed_size_binary? || kind.duration?
             when TRUNCATE_RE then data_type.integer? || data_type.decimal? || kind.utf8_view? || kind.binary_view? || kind.duration?
             else                  !data_type.nested?
             end
        return if ok
        raise Arrow::SchemaError.new("Iceberg transform #{transform.inspect} is not defined for column #{column.inspect} of type #{data_type}")
      end

      # Raises `Arrow::SchemaError` if `transform` cannot be applied to the field `id` of `schema`.
      def validate_source!(transform : String, schema : IcebergSchema, id : Int32) : Nil
        field = schema.field_by_id(id).not_nil!
        place = schema.place(id).not_nil!
        if place.repeated?
          raise Arrow::SchemaError.new("Iceberg transforms do not apply to #{place.name.inspect}, which is in a list or map")
        end
        if TypeNames.geo?(field.type) && transform != "void"
          raise Arrow::SchemaError.new("Iceberg transform #{transform.inspect} is not defined for column #{place.name.inspect} of type #{field.type}")
        end
        validate_source!(transform, place.name, field.to_arrow_type)
      end

      # Returns `true` if `transform` preserves the ordering of its input values
      # (`identity`, `year`, `month`, `day`, `hour`, `truncate[W]`).
      def monotonic?(transform : String) : Bool
        transform == "identity" || temporal?(transform) || TRUNCATE_RE.matches?(transform)
      end

      # Returns `true` for `year`, `month`, `day`, and `hour`.
      def temporal?(transform : String) : Bool
        transform.in?("year", "month", "day", "hour")
      end

      # Applies `transform` to `value` of Arrow type `data_type` and returns its string
      # representation (e.g. `"2025-03-13"`, `"2025-03-13-22"`, or `"7"`), or `nil` when
      # `value` is null or untransformable. UUIDs get their usual form if `iceberg_type` says
      # that `value` is one.
      def apply(transform : String, value : ScalarValue, data_type : Arrow::DataType, iceberg_type : String = "") : String?
        return nil if value.nil?

        case transform
        when "void"
          nil
        when "identity"
          Literals.format(value, data_type, iceberg_type)
        when "year", "month", "day", "hour"
          micros = to_micros(value, data_type) || return nil
          temporal_label(transform, ordinal(transform, micros))
        when BUCKET_RE
          n = $1.to_i
          h = hash_value_32(value, data_type)
          return nil unless h
          ((h & 0x7FFF_FFFF_u32) % n.to_u32).to_s
        when TRUNCATE_RE
          width = $1.to_i
          case value
          when String
            value.size <= width ? value : value[0, width]
          when Bytes
            String.new(value[0, Math.min(width, value.size)])
          when Int8, Int16, Int32, Int64
            iv = value.to_i64
            truncated = iv.to_i128 - iv % width
            # Java and others wrap around at the end of the range.
            (value.is_a?(Int64) ? truncated.to_i64! : data_type.kind.int64? ? truncated.to_i64! : truncated.to_i32!).to_s
          when UInt8, UInt16, UInt32, UInt64
            uv = value.to_u64
            (uv - (uv % width.to_u64)).to_s
          when Int128
            format_value(value - (value % width), data_type)
          else
            nil
          end
        else
          nil
        end
      end

      # Parses the label produced by `#apply` for a temporal `transform` into the integer
      # stored in Iceberg manifests (years, months, days, or hours since 1970-01-01).
      def temporal_ordinal(transform : String, label : String) : Int32?
        return unless label =~ /\A(-?\d+)(?:-(\d\d))?(?:-(\d\d))?(?:-(\d\d))?\z/
        year = $1.to_i64? || return
        month = $~[2]?.try(&.to_i64) || 1_i64
        day = $~[3]?.try(&.to_i64) || 1_i64
        hour = $~[4]?.try(&.to_i64) || 0_i64
        return unless year.abs < 1_000_000
        value = case transform
                when "year"  then year - 1970
                when "month" then (year - 1970) * 12 + month - 1
                when "day"   then civil_to_days(year, month, day)
                when "hour"  then civil_to_days(year, month, day) * 24 + hour
                else              return
                end
        value.to_i32 if Int32::MIN <= value <= Int32::MAX
      end

      # Formats a manifest integer for a temporal `transform` as `#apply` does.
      def temporal_label(transform : String, ordinal : Int32 | Int64) : String
        o = ordinal.to_i64
        case transform
        when "year"  then "%04d" % (o + 1970)
        when "month" then "%04d-%02d" % {o // 12 + 1970, o % 12 + 1}
        when "day"   then "%04d-%02d-%02d" % days_to_civil(o)
        else              "%04d-%02d-%02d-%02d" % {*days_to_civil(o // 24), o % 24}
        end
      end

      # String form of `value` used for partition values and column bounds: raw integers
      # for dates and timestamps, and decimal notation for decimals.
      def format_value(value : ScalarValue, data_type : Arrow::DataType) : String?
        case value
        when Nil    then nil
        when Bytes  then String.new(value)
        when Int128 then data_type.decimal? ? format_decimal(value, data_type.decimal_scale.to_i32) : value.to_s
        else             value.to_s
        end
      end

      # :nodoc:
      def format_decimal(value : Int128, scale : Int32) : String
        return value.to_s if scale <= 0
        digits = value.abs.to_s.rjust(scale + 1, '0')
        "#{"-" if value < 0}#{digits[0...-scale]}.#{digits[-scale..]}"
      end

      # :nodoc:
      # Minimal big-endian two's complement encoding of an unscaled decimal.
      def decimal_bytes(value : Int128) : Bytes
        buf = Bytes.new(16)
        IO::ByteFormat::BigEndian.encode(value, buf)
        skip = 0
        sign = value < 0 ? 0xFF_u8 : 0x00_u8
        while skip < 15 && buf[skip] == sign && (buf[skip + 1] & 0x80) == (sign & 0x80)
          skip += 1
        end
        buf[skip..]
      end

      private def ordinal(transform : String, micros : Int64) : Int64
        case transform
        when "hour" then micros // 3_600_000_000_i64
        when "day"  then micros // 86_400_000_000_i64
        else
          year, month, _ = days_to_civil(micros // 86_400_000_000_i64)
          transform == "year" ? year - 1970 : (year - 1970) * 12 + month - 1
        end
      end

      # First day, counted from 1970-01-01, of the year or month that the day `days` is in.
      def period_start(days : Int64, year : Bool) : Int64
        y, m, _ = days_to_civil(days)
        civil_to_days(y, year ? 1_i64 : m, 1_i64)
      end

      # Proleptic Gregorian conversions; `Time` only covers years 1 to 9999.
      private def days_to_civil(days : Int64) : {Int64, Int64, Int64}
        z = days + 719_468
        era = z // 146_097
        doe = z % 146_097
        yoe = (doe - doe // 1460 + doe // 36_524 - doe // 146_096) // 365
        doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
        mp = (5 * doy + 2) // 153
        month = mp < 10 ? mp + 3 : mp - 9
        {yoe + era * 400 + (month <= 2 ? 1 : 0), month.to_i64, doy - (153 * mp + 2) // 5 + 1}
      end

      private def civil_to_days(year : Int64, month : Int64, day : Int64) : Int64
        y = month <= 2 ? year - 1 : year
        yoe = y % 400
        doy = (153 * (month > 2 ? month - 3 : month + 9) + 2) // 5 + day - 1
        (y // 400) * 146_097 + yoe * 365 + yoe // 4 - yoe // 100 + doy - 719_468
      end

      # Microseconds since the epoch, rounded down, of a date or timestamp value.
      private def to_micros(value : ScalarValue, dt : Arrow::DataType) : Int64?
        return unless value.is_a?(Int32 | Int64)
        raw = value.to_i64
        case dt.kind
        when .date32?    then raw * 86_400_000_000_i64
        when .timestamp? then TimestampUnits.to_micros(raw, dt.time_unit)
        when .time32?, .time64?
          TimestampUnits.to_micros(raw, dt.time_unit)
        end
      rescue OverflowError
        nil
      end

      private def hash_value_32(value : ScalarValue, dt : Arrow::DataType) : UInt32?
        bytes = case value
                when String then value.to_slice
                when Bytes  then value
                when Bool   then Bytes[value ? 1_u8 : 0_u8]
                when Int128 then decimal_bytes(value)
                when Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64
                  long = dt.kind.timestamp? || dt.time? ? to_micros(value, dt) : value.to_i64!
                  return nil unless long
                  buf = uninitialized UInt8[8]
                  IO::ByteFormat::LittleEndian.encode(long, buf.to_slice)
                  return murmur3_32(buf.to_slice)
                else
                  return nil
                end
        murmur3_32(bytes)
      end

      private def murmur3_32(data : Bytes, seed : UInt32 = 0_u32) : UInt32
        c1 = 0xcc9e2d51_u32
        c2 = 0x1b873593_u32
        h1 = seed
        len = data.size
        nblocks = len // 4

        nblocks.times do |i|
          off = i * 4
          k1 = data[off].to_u32 |
               (data[off + 1].to_u32 << 8) |
               (data[off + 2].to_u32 << 16) |
               (data[off + 3].to_u32 << 24)
          k1 = k1 &* c1
          k1 = (k1 << 15) | (k1 >> 17)
          k1 = k1 &* c2

          h1 ^= k1
          h1 = (h1 << 13) | (h1 >> 19)
          h1 = (h1 &* 5_u32) &+ 0xe6546b64_u32
        end

        tail = nblocks * 4
        k1 = 0_u32
        case len & 3
        when 3
          k1 ^= data[tail + 2].to_u32 << 16
          k1 ^= data[tail + 1].to_u32 << 8
          k1 ^= data[tail].to_u32
          k1 = k1 &* c1
          k1 = (k1 << 15) | (k1 >> 17)
          k1 = k1 &* c2
          h1 ^= k1
        when 2
          k1 ^= data[tail + 1].to_u32 << 8
          k1 ^= data[tail].to_u32
          k1 = k1 &* c1
          k1 = (k1 << 15) | (k1 >> 17)
          k1 = k1 &* c2
          h1 ^= k1
        when 1
          k1 ^= data[tail].to_u32
          k1 = k1 &* c1
          k1 = (k1 << 15) | (k1 >> 17)
          k1 = k1 &* c2
          h1 ^= k1
        end

        h1 ^= len.to_u32
        h1 ^= h1 >> 16
        h1 = h1 &* 0x85ebca6b_u32
        h1 ^= h1 >> 13
        h1 = h1 &* 0xc2b2ae35_u32
        h1 ^= h1 >> 16
        h1
      end
    end

    # A single partition transform field inside an `IcebergPartitionSpec`.
    #
    # ```
    # pf = Arrow::Iceberg::PartitionField.new(
    #   source_id: 1,
    #   field_id: 1000,
    #   name: "id_bucket_16",
    #   transform: "bucket[16]",
    # )
    # ```
    struct PartitionField
      # Field ID of the source column in the table's `IcebergSchema`.
      getter source_id : Int32

      # Unique partition field ID (typically starting at `1000`).
      getter field_id : Int32

      # Partition field name used in manifest tuples and Hive-style paths.
      getter name : String

      # Partition transform expression (e.g., `"identity"`, `"day"`, `"bucket[16]"`).
      getter transform : String

      # Creates a new `PartitionField` and validates `transform` via `PartitionTransform.validate!`.
      def initialize(
        @source_id : Int32,
        @field_id : Int32,
        @name : String,
        @transform : String = "identity",
      )
        PartitionTransform.validate!(@transform)
        @source_ids = [@source_id]
      end

      # Creates a field with several source columns or with a transform this library does
      # not know, as found in metadata.
      def initialize(@source_ids : Array(Int32), @field_id : Int32, @name : String, @transform : String)
        @source_id = @source_ids.first? || raise ArgumentError.new("Iceberg partition field #{@name.inspect} has no source")
      end

      # Field IDs of all source columns; more than one for multi-argument transforms.
      getter source_ids : Array(Int32)

      # Whether the partition values of this field can be computed and interpreted.
      def supported? : Bool
        @source_ids.size == 1 && PartitionTransform.known?(@transform)
      end

      # Serializes this partition field to Apache Iceberg v2 JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          if @source_ids.size == 1
            json.field "source-id", @source_id
          else
            json.field "source-ids", @source_ids
          end
          json.field "field-id", @field_id
          json.field "name", @name
          json.field "transform", @transform
        end
      end

      # Deserializes a `PartitionField` from parsed Iceberg JSON. `default_field_id` applies
      # to format version 1, where partition fields need not have ids.
      def self.from_json_any(any : JSON::Any, default_field_id : Int32? = nil) : PartitionField
        any = JSON::Any.new(any.as_h)
        sources = any["source-ids"]?.try(&.as_a?).try(&.map(&.as_i)) || [any["source-id"].as_i]
        raise Arrow::SchemaError.new("Invalid Iceberg partition field JSON: no source ids") if sources.empty?
        new(
          source_ids: sources,
          field_id: any["field-id"]?.try(&.as_i) || default_field_id || any["field-id"].as_i,
          name: any["name"].as_s,
          transform: any["transform"].as_s,
        )
      rescue ex : KeyError | TypeCastError | OverflowError
        raise Arrow::SchemaError.new("Invalid Iceberg partition field JSON: #{ex.message}")
      end
    end

    # Alias for `PartitionField` using the `Iceberg*` naming convention.
    alias IcebergPartitionField = PartitionField

    # Apache Iceberg v2 partition specification.
    #
    # ```
    # spec = Arrow::Iceberg::IcebergPartitionSpec.from_schema(
    #   arrow_schema,
    #   [{"region", "identity"}, {"id", "bucket[16]"}],
    # )
    # ```
    class IcebergPartitionSpec
      # Integer partition specification identifier within table metadata.
      getter spec_id : Int32

      # Ordered list of `PartitionField` definitions in this specification.
      getter fields : Array(PartitionField)

      # Creates a new `IcebergPartitionSpec` with `spec_id` and `fields`.
      def initialize(@spec_id : Int32 = 0, @fields : Array(PartitionField) = [] of PartitionField)
      end

      # Returns an empty (unpartitioned) `IcebergPartitionSpec` with the given `spec_id`.
      def self.unpartitioned(spec_id : Int32 = 0) : IcebergPartitionSpec
        new(spec_id, [] of PartitionField)
      end

      # Builds an `IcebergPartitionSpec` from `{column_name, transform}` tuples against an `IcebergSchema`.
      def self.from_schema(
        schema : IcebergSchema,
        definitions : Array({String, String}),
        spec_id : Int32 = 0,
        starting_field_id : Int32 = 1000,
      ) : IcebergPartitionSpec
        fields = Array(PartitionField).new(definitions.size)
        next_fid = starting_field_id
        definitions.each do |(col_name, transform)|
          src = schema.field_by_name(col_name) || raise Arrow::SchemaError.new("Partition source column #{col_name.inspect} not found in Iceberg schema")
          PartitionTransform.validate_source!(transform, schema, src.id)
          part_name = transform == "identity" ? col_name : "#{col_name}_#{transform.gsub(/[\[\]]/, "_")}".rstrip('_')
          fields << PartitionField.new(src.id, next_fid, part_name, transform)
          next_fid += 1
        end
        new(spec_id, fields)
      end

      # Builds an `IcebergPartitionSpec` from `{column_name, transform}` tuples against an `Arrow::Schema`.
      def self.from_schema(
        schema : Arrow::Schema,
        definitions : Array({String, String}),
        spec_id : Int32 = 0,
        starting_field_id : Int32 = 1000,
      ) : IcebergPartitionSpec
        from_schema(IcebergSchema.from_arrow_schema(schema), definitions, spec_id, starting_field_id)
      end

      # Builds an identity-partitioned `IcebergPartitionSpec` over the listed `columns`.
      def self.identity(
        schema : IcebergSchema | Arrow::Schema,
        columns : Array(String),
        spec_id : Int32 = 0,
      ) : IcebergPartitionSpec
        from_schema(schema, columns.map { |c| {c, "identity"} }, spec_id: spec_id)
      end

      # Returns `true` if this partition specification contains no partition fields.
      def unpartitioned? : Bool
        @fields.empty?
      end

      # Returns the highest assigned partition field ID, or `999` if unpartitioned.
      def max_field_id : Int32
        @fields.max_of?(&.field_id) || 999
      end

      # Serializes this partition specification to Apache Iceberg v2 JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "spec-id", @spec_id
          json.field "fields" do
            json.array do
              @fields.each(&.to_json(json))
            end
          end
        end
      end

      # Whether the partition values of all fields can be computed.
      def supported? : Bool
        @fields.all?(&.supported?)
      end

      # Whether `other` partitions data alike, regardless of ids.
      def equivalent?(other : IcebergPartitionSpec) : Bool
        @fields.map { |f| {f.source_ids, f.transform, f.name} } == other.fields.map { |f| {f.source_ids, f.transform, f.name} }
      end

      # Deserializes an `IcebergPartitionSpec` from parsed Iceberg JSON: an object, or the
      # list of fields that format version 1 stores.
      def self.from_json_any(any : JSON::Any) : IcebergPartitionSpec
        any = JSON::Any.new(any.as_h) unless any.as_a?
        spec_id = any.as_h?.try(&.["spec-id"]?).try(&.as_i?) || 0
        raw_fields = any.as_a? || any["fields"]?.try(&.as_a?) || [] of JSON::Any
        fields = raw_fields.map_with_index { |f, i| PartitionField.from_json_any(f, 1000 + i) }
        new(spec_id, fields)
      rescue ex : KeyError | TypeCastError | OverflowError
        raise Arrow::SchemaError.new("Invalid Iceberg partition spec JSON: #{ex.message}")
      end

      # Returns `true` if `other` has the same `spec_id` and `fields`.
      def ==(other : IcebergPartitionSpec) : Bool
        @spec_id == other.spec_id && @fields == other.fields
      end
    end

    # Short alias for `IcebergPartitionSpec`.
    alias PartitionSpec = IcebergPartitionSpec
  end
end
