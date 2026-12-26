require "arrow-dataset"
require "./data_formats"
require "./nested"
require "./literals"

module Arrow
  module Iceberg
    # :nodoc:
    # Which type to read a column of a file with.
    module ReadTypes
      extend self

      # Type to ask the reader of a file for: that of the table if it can be had directly,
      # otherwise that of the file, which is then converted.
      def leaf(column : FileColumn, field : IcebergField, path : String) : Arrow::DataType
        from, to = column.type, field.to_arrow_type
        return to if from == to || Arrow::Dataset::ColumnAdapter.same_representation?(from, to)
        return to if column.int96? && to.kind.timestamp?
        return to if from.decimal? && to.decimal? && from.decimal_scale == to.decimal_scale
        return to if widened?(from, to)
        return from if Casts.supported?(from, to)
        raise mismatch(column, field, path)
      end

      # Promotions that Iceberg allows and that readers do on their own.
      private def widened?(from : Arrow::DataType, to : Arrow::DataType) : Bool
        (from.kind.int32? && to.kind.int64?) || (from.kind.float32? && to.kind.float64?)
      end

      # Whether `column` is of the same kind of nested type as `field`.
      def same_kind?(column : FileColumn, field : IcebergField) : Bool
        case field.type
        when "struct", "variant" then column.type.struct?
        when "list"              then column.type.list_like? && column.children.size == 1
        when "map"               then column.type.map? && column.children.size == 2
        else                          !column.type.nested?
        end
      end

      def mismatch(column : FileColumn, field : IcebergField, path : String) : Arrow::SchemaError
        Arrow::SchemaError.new("Iceberg column #{path.inspect} of type #{field.to_arrow_type} is stored as #{column.type}")
      end

      # The column with the id of `field`. Columns of unknown type have no values anywhere.
      def find(columns : Array(FileColumn), field : IcebergField) : FileColumn?
        columns.find(&.field_id.== field.id) unless field.type == "unknown"
      end
    end

    # :nodoc:
    # How `arrow-dataset` finds table columns in Parquet files that have the same columns, so
    # that it can scan many of them at once.
    class ParquetReadPlan
      # Prefix of the column names used while scanning, which cannot occur in files.
      INTERNAL = "\u0000iceberg-field-"

      def self.internal_name(field : IcebergField) : String
        "#{INTERNAL}#{field.id}"
      end

      # What to read. It has the ids of the table at every level, and allows nulls everywhere.
      getter schema : Arrow::Schema

      # Whether the statistics of each column can be compared with values of the table.
      getter comparable : Array(Bool)

      # Fields that the files lack, which may have a value of their own per file.
      getter missing : Array(IcebergField)

      getter names : Hash(Int32, Array(String))?
      getter defaults : Hash(Int32, String)
      getter mapping : Arrow::Dataset::SchemaMapping

      # Raised if the columns have to be put together one file at a time.
      private class NotPlain < ::Exception
      end

      private def initialize(fields : Array(IcebergField), columns : Array(FileColumn), native_ids : Bool)
        @missing = [] of IcebergField
        @defaults = {} of Int32 => String
        names = native_ids ? nil : {} of Int32 => Array(String)
        @names = names
        @comparable = Array(Bool).new(fields.size, false)
        read = fields.map_with_index do |field, i|
          column = ReadTypes.find(columns, field)
          found = read_field(field, column, field.name, names).with_name(ParquetReadPlan.internal_name(field))
          @comparable[i] = !column.nil? && comparable?(found.data_type, field)
          found
        end
        @schema = Arrow::Schema.new(read)
        @mapping = mapping(@defaults)
      end

      # Plan for reading `fields` from files with `columns`, whose ids are their own if
      # `native_ids`. Returns `nil` if that needs an `AssembledStream`.
      def self.build(fields : Array(IcebergField), columns : Array(FileColumn), native_ids : Bool) : ParquetReadPlan?
        new(fields, columns, native_ids)
      rescue NotPlain
        nil
      end

      private def comparable?(read : Arrow::DataType, field : IcebergField) : Bool
        type = field.to_arrow_type
        !type.nested? && !type.null? && read == type
      end

      private def mapping(defaults : Hash(Int32, String)) : Arrow::Dataset::SchemaMapping
        if names = @names
          Arrow::Dataset::SchemaMapping.by_mapped_name(names: names, defaults: defaults, variant_reader: Variants::READER)
        else
          Arrow::Dataset::SchemaMapping.by_field_id(defaults: defaults, variant_reader: Variants::READER)
        end
      end

      # Mapping for a file whose missing columns have the values `constants`.
      def mapping_with(constants : Hash(Int32, String?)?) : Arrow::Dataset::SchemaMapping
        constants ? mapping(@defaults.merge(constants).compact) : @mapping
      end

      private def read_field(field : IcebergField, column : FileColumn?, path : String, names : Hash(Int32, Array(String))?) : Arrow::Field
        names[field.id] = column ? [column.name] : [] of String if names
        metadata = {Arrow::Dataset::SchemaMapping::FIELD_ID_KEY => field.id.to_s} unless names.nil? && field.type == "unknown"
        Arrow::Field.new(field.name, column ? read_type(field, column, path, names) : missing_type(field, names), nullable: true, metadata: metadata)
      end

      private def read_type(field : IcebergField, column : FileColumn, path : String, names : Hash(Int32, Array(String))?) : Arrow::DataType
        raise ReadTypes.mismatch(column, field, path) unless ReadTypes.same_kind?(column, field)
        case field.type
        when "struct"
          Arrow::DataType.struct_type(field.children.map do |child|
            read_field(child, ReadTypes.find(column.children, child), "#{path}.#{child.name}", names)
          end)
        when "list"
          Arrow::DataType.list(read_field(field.children[0], column.children[0], "#{path}.element", names))
        when "map"
          key, value = field.children[0], field.children[1]
          Arrow::DataType.map(
            read_field(key, column.children[0], "#{path}.key", names).with_nullable(false), read_field(value, column.children[1], "#{path}.value", names))
        when "variant"
          # Without the annotation its parts would be looked for by id.
          raise NotPlain.new unless column.variant?
          field.to_arrow_type
        else ReadTypes.leaf(column, field, path)
        end
      end

      # Type of a field that the files do not have, whose default is noted.
      private def missing_type(field : IcebergField, names : Hash(Int32, Array(String))?) : Arrow::DataType
        @missing << field
        json = field.initial_default
        if field.struct?
          @defaults[field.id] = "{}" if json
          return Arrow::DataType.struct_type(field.children.map { |child| read_field(child, nil, child.name, names) })
        end
        return field.to_arrow_type if json.nil?
        # There is no text for these.
        raise NotPlain.new if field.nested?
        @defaults[field.id] = Defaults.text(field.initial_default_value, field) || raise NotPlain.new
        field.to_arrow_type
      end
    end

    # :nodoc:
    # How one field of a table is made of what a file has, one batch at a time.
    class ColumnReader
      getter field : IcebergField

      # Where the values are among the columns read, or in the column that this is part of.
      # `nil` if the file does not have them.
      getter position : Int32?

      # The parts of a nested field.
      getter parts : Array(ColumnReader)

      # Type that the file is read with.
      getter type : Arrow::DataType

      # What to read, `nil` if nothing.
      getter column : FileColumn?

      # Value that this field has in all rows if the file does not have it.
      @constant : ScalarValue = nil

      protected def initialize(@field : IcebergField, @position : Int32?, @column : FileColumn?, @type : Arrow::DataType, @parts : Array(ColumnReader) = [] of ColumnReader, @constant : ScalarValue = nil, @known : Bool = false)
      end

      protected setter position : Int32?

      # Finds `field` in `columns`. With `pruned`, only what is needed is read of a struct. The
      # block returns the value of a field that is missing, which may be null, if that is not
      # its default.
      def self.build(field : IcebergField, columns : Array(FileColumn), pruned : Bool, &value : IcebergField -> Tuple(ScalarValue)?) : ColumnReader
        make(field, ReadTypes.find(columns, field), field.name, pruned, value)
      end

      private def self.make(field : IcebergField, column : FileColumn?, path : String, pruned : Bool, value : IcebergField -> Tuple(ScalarValue)?) : ColumnReader
        if column.nil?
          constant = value.call(field) unless field.nested?
          return new(field, nil, nil, field.to_arrow_type, constant: constant.try(&.[0]), known: !constant.nil?)
        end
        raise ReadTypes.mismatch(column, field, path) unless ReadTypes.same_kind?(column, field)
        case field.type
        when "struct"
          parts = field.children.map { |child| make(child, ReadTypes.find(column.children, child), "#{path}.#{child.name}", pruned, value) }
          return new(field, column.index, column, column.type, parts) unless pruned
          kept = parts.compact_map { |part| part if part.position }.sort_by!(&.position.not_nil!)
          fields = kept.map { |part| part.column.not_nil!.field(part.type) }
          kept.each_with_index { |part, i| part.position = i }
          # Some field has to tell where the struct is null.
          fields = [column.children[0].field] if fields.empty?
          new(field, column.index, column, Arrow::DataType.struct_type(fields), parts)
        when "list"
          part = make(field.children[0], column.children[0], "#{path}.element", pruned, value)
          new(field, column.index, column, pruned ? Arrow::DataType.list(part.type) : column.type, [part])
        when "map"
          parts = {"key", "value"}.map_with_index { |name, i| make(field.children[i], column.children[i], "#{path}.#{name}", pruned, value) }.to_a
          new(field, column.index, column, pruned ? Arrow::DataType.map(parts[0].type, parts[1].type) : column.type, parts)
        when "variant" then new(field, column.index, column, column.type)
        else
          type = ReadTypes.leaf(column, field, path)
          new(field, column.index, column, pruned ? type : column.type)
        end
      end

      # A new column of `length` values from those that were read, or `nil` if the file does
      # not have any.
      def read(stored : Arrow::ColumnArray?, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        if stored.nil?
          return Scalars.constant(@field.to_arrow_type, @constant, length, pool) if @known
          return Defaults.initial(@field, length, pool)
        end
        plain = Arrow::Parquet::Gather.plain(stored, pool)
        begin
          assemble(plain, pool)
        ensure
          plain.release
        end
      end

      private def assemble(stored : Arrow::ColumnArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        to = @field.to_arrow_type
        if @field.type == "variant" && stored.is_a?(Arrow::StructArray)
          Variants.plain(stored, to, pool)
        elsif @field.struct? && stored.is_a?(Arrow::StructArray)
          Casts.rebuild(stored, to, Casts.parts(@parts.size) do |i|
            @parts[i].read(@parts[i].position.try { |at| stored.child(at) }, stored.length, pool)
          end)
        elsif @field.type == "list" && stored.is_a?(Arrow::ListArray)
          Casts.rebuild(stored, to, Casts.parts(1) { @parts[0].read(stored.values, stored.values.length, pool) })
        elsif @field.type == "map" && stored.is_a?(Arrow::MapArray)
          Casts.rebuild(stored, to, Casts.parts(2) { |i| part = i == 0 ? stored.keys : stored.values; @parts[i].read(part, part.length, pool) })
        else
          Casts.convert(stored, to, pool)
        end
      end
    end
  end
end
