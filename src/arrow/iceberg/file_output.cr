require "arrow-orc"
require "arrow-avro"
require "arrow-parquet"
require "./data_formats"
require "./nested"
require "./pruning"

module Arrow
  module Iceberg
    # :nodoc:
    # Types that the values of table columns have in files of each format.
    module Storage
      extend self

      # Field to write for `field`, with field ids at all levels.
      def field(field : IcebergField, format : FileFormat) : Arrow::Field
        field.storage_field.with_data_type(type(field, format))
      end

      private def type(field : IcebergField, format : FileFormat) : Arrow::DataType
        case field.type
        when "struct" then return Arrow::DataType.struct_type(stored_parts(field).map { |at| self.field(field.children[at], format) })
        when "list"   then return Arrow::DataType.list(self.field(field.children[0], format))
        when "map"    then return Arrow::DataType.map(self.field(field.children[0], format), self.field(field.children[1], format))
        end
        type = field.storage_type
        return type if format.parquet?
        # The other formats have no names for the types that only Arrow knows.
        return Arrow::DataType.int32 if field.type == "int"
        return Arrow::DataType.int64 if field.type == "long" || (format.orc? && field.type == "time")
        # Nor does ORC have one for nothing.
        format.orc? && type.null? ? Arrow::DataType.boolean : type
      end

      # The parts of a nested field that files have. Fields of unknown type are left out of a
      # struct, unless there are no others, as it must have one.
      def children(field : IcebergField) : Array(IcebergField)
        field.struct? ? stored_parts(field).map { |at| field.children[at] } : field.children
      end

      private def stored_parts(field : IcebergField) : Array(Int32)
        known = (0...field.children.size).select { |i| field.children[i].type != "unknown" }.to_a
        known.empty? ? (0...field.children.size).to_a : known
      end

      # A new reference to `column`, which holds `field` as `field.to_arrow_type`, as `to`, the
      # type of `#field`.
      def convert(column : Arrow::ColumnArray, field : IcebergField, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return column.retain.as(Arrow::ColumnArray) if column.data_type == to
        case
        when field.struct? && column.is_a?(Arrow::StructArray)
          stored = stored_parts(field)
          Casts.rebuild(column, to, Casts.parts(stored.size) { |i| convert(column.child(stored[i]), field.children[stored[i]], to.child_field(i).data_type, pool) })
        when field.type == "list" && column.is_a?(Arrow::ListArray)
          Casts.rebuild(column, to, Casts.parts(1) { convert(column.values, field.children[0], to.child_field(0).data_type, pool) })
        when field.type == "map" && column.is_a?(Arrow::MapArray)
          Casts.rebuild(column, to, Casts.parts(2) { |i| convert(i == 0 ? column.keys : column.values, field.children[i], to.child_field(i).data_type, pool) })
        else Casts.convert(column, to, pool)
        end
      end
    end

    # :nodoc:
    # Encodes data and delete files.
    class FileOutput
      # An encoded file, and what its footer says about it. Counts and sizes are by field id.
      record Encoded,
        data : Bytes,
        format : FileFormat,
        column_sizes : Hash(Int32, Int64) = {} of Int32 => Int64,
        value_counts : Hash(Int32, Int64) = {} of Int32 => Int64,
        null_value_counts : Hash(Int32, Int64) = {} of Int32 => Int64,
        split_offsets : Array(Int64)? = nil

      getter format : FileFormat

      # Writes the format that the table property `key` asks for.
      def initialize(@properties : Hash(String, String), key : String, @pool : Arrow::MemoryPool, @options : Arrow::Parquet::WriterOptions)
        name = @properties[key]? || @properties["write.format.default"]? || "parquet"
        @format = FileFormat.parse?(name) || FileFormat::Puffin
        raise Arrow::UnsupportedError.new("Iceberg tables have no files in the format #{name.inspect}") if @format.puffin?
      end

      # File name extension.
      def extension : String
        @format.to_s.downcase
      end

      # Encodes `batches`, whose columns are the same some of `fields`.
      def encode(batches : Array(Arrow::RecordBatch), fields : IcebergSchema) : Encoded
        columns = batches.first.schema.fields.map { |f| fields.field_by_name(f.name).not_nil! }
        schema = Arrow::Schema.new(columns.map { |field| Storage.field(field, @format) })
        io = IO::Memory.new
        case @format
        when .orc?  then return Encoded.new(encode_orc(io, columns, schema, batches), @format)
        when .avro? then encode_avro(io, columns, schema, batches)
        else             return encode_parquet(io, columns, schema, batches)
        end
        Encoded.new(io.to_slice, @format)
      end

      private def each_stored(batches : Array(Arrow::RecordBatch), fields : Array(IcebergField), schema : Arrow::Schema, & : Arrow::RecordBatch ->) : Nil
        batches.each do |batch|
          columns = Casts.parts(fields.size) { |i| Storage.convert(batch.columns[i], fields[i], schema[i].data_type, @pool) }
          selection = batch.selection.try(&.retain)
          stored = begin
            Arrow::RecordBatch.new(schema, columns, batch.physical_row_count, selection)
          rescue ex
            columns.each(&.release)
            selection.try(&.release)
            raise ex
          end
          begin
            yield stored
          ensure
            stored.release
          end
        end
      end

      private def encode_parquet(io : IO::Memory, fields : Array(IcebergField), schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Encoded
        meta = Arrow::Parquet::Writer.open(io, schema, @pool, @options) do |writer|
          each_stored(batches, fields, schema) { |batch| writer.write(batch) }
        end
        sizes, values, nulls = {} of Int32 => Int64, {} of Int32 => Int64, {} of Int32 => Int64
        meta.tree.leaves.each do |leaf|
          id = leaf.field_id || next
          chunks = meta.row_groups.map(&.columns[leaf.leaf_index])
          sizes[id] = chunks.sum(&.total_compressed_size)
          values[id] = chunks.sum(&.num_values)
          counts = chunks.map(&.statistics.try(&.null_count))
          nulls[id] = counts.sum(&.not_nil!) if counts.none?(&.nil?)
        end
        offsets = meta.row_groups.map do |group|
          group.columns.min_of { |chunk| Math.min(chunk.data_page_offset, chunk.dictionary_page_offset || chunk.data_page_offset) }
        end
        Encoded.new(io.to_slice, @format, sizes, values, nulls, offsets)
      end

      # Compression for ORC and Avro files, `nil` for an unknown name.
      private def codec(key : String, default : String) : String
        (@properties[key]? || default).downcase
      end

      private def encode_orc(io : IO::Memory, fields : Array(IcebergField), schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Bytes
        name = codec("write.orc.compression-codec", "zlib")
        compression = Arrow::ORC::CompressionKind.parse?(name)
        raise Arrow::UnsupportedError.new("Unknown ORC compression #{name.inspect}") if compression.nil? || compression.lzo?
        plain = Arrow::Schema.new(schema.fields.map { |f| Arrow::Field.new(f.name, f.data_type, nullable: f.nullable?) })
        writer = Arrow::ORC::OrcWriter.new(io, plain, Arrow::ORC::WriterOptions.new(compression: compression), @pool)
        begin
          each_stored(batches, fields, plain) { |batch| writer.write_batch(batch) }
        ensure
          writer.close
        end
        annotate(io.to_slice, fields)
      end

      # Copy of the ORC file `data` with the Iceberg attributes of all types in the footer: the
      # writer only takes those of columns.
      private def annotate(data : Bytes, fields : Array(IcebergField)) : Bytes
        script_length = data[-1].to_i32
        script = Arrow::ORC::PostScript.decode(data[data.size - 1 - script_length, script_length])
        footer = Arrow::ORC::Reader.read_file_meta(IO::Memory.new(data, writable: false)).footer
        attributes(footer.types, 0, fields)
        start = data.size - 1 - script_length - script.footer_length
        encoded = Arrow::ORC::CompressionChunkCodec.compress_stream(footer.encode, script.compression, script.compression_block_size.to_i32)
        script.footer_length = encoded.size.to_u64
        tail = script.encode
        io = IO::Memory.new(data.size + 1024)
        io.write(data[0, start])
        io.write(encoded)
        io.write(tail)
        io.write_byte(tail.size.to_u8)
        io.to_slice
      end

      # Annotates the parts of the type at `parent`, which hold `fields`.
      private def attributes(types : Array(Arrow::ORC::OrcType), parent : Int32, fields : Array(IcebergField)) : Nil
        types[parent].subtypes.each_with_index do |id, i|
          field = fields[i]
          type = types[id]
          type.attributes = orc_attributes(field)
          types[id] = type
          attributes(types, id.to_i32, Storage.children(field)) if field.nested?
        end
      end

      private def orc_attributes(field : IcebergField) : Hash(String, String)
        found = {OrcFiles::FIELD_ID => field.id.to_s, "iceberg.required" => field.required?.to_s}
        case field.type
        when "long"                           then found["iceberg.long-type"] = "LONG"
        when "time"                           then found["iceberg.long-type"] = "TIME"
        when "timestamp", "timestamptz"       then found["iceberg.timestamp-unit"] = "MICROS"
        when "timestamp_ns", "timestamptz_ns" then found["iceberg.timestamp-unit"] = "NANOS"
        when "binary"                         then found["iceberg.binary-type"] = "BINARY"
        when "uuid"                           then found["iceberg.binary-type"] = "UUID"
        when "variant"                        then found["iceberg.struct-type"] = "VARIANT"
        when .starts_with?("geometry")        then found["iceberg.binary-type"] = "GEOMETRY"
        when .starts_with?("geography")       then found["iceberg.binary-type"] = "GEOGRAPHY"
        when .starts_with?("fixed")
          found["iceberg.binary-type"] = "FIXED"
          found["iceberg.length"] = field.to_arrow_type.fixed_byte_width.to_s
        end
        found
      end

      private def encode_avro(io : IO::Memory, fields : Array(IcebergField), schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil
        name = codec("write.avro.compression-codec", "gzip")
        codec = case name
                when "gzip"         then Arrow::Avro::OcfCodec::Deflate
                when "zstd"         then Arrow::Avro::OcfCodec::Zstandard
                when "uncompressed" then Arrow::Avro::OcfCodec::Null
                else                     Arrow::Avro::OcfCodec.parse?(name) || raise Arrow::UnsupportedError.new("Unknown Avro compression #{name.inspect}")
                end
        stored = IcebergSchema.new(0, fields)
        metadata = {"iceberg.schema" => stored.to_json_string} of String => String | Bytes
        writer = Arrow::Avro::AvroWriter.new(io, schema, codec: codec, avro_schema: AvroSchemas.record_type("table", fields, schema.fields), metadata: metadata)
        begin
          each_stored(batches, fields, schema) { |batch| writer.write_batch(batch) }
        ensure
          writer.close
        end
      end
    end

    # :nodoc:
    # Avro schemas as Iceberg wants them in data files.
    module AvroSchemas
      extend self

      # Record with `fields`, whose values have the types of `stored`.
      def record_type(name : String, fields : Array(IcebergField), stored : Array(Arrow::Field)) : Arrow::Avro::Schema
        columns = fields.map_with_index do |field, i|
          props = {"field-id" => JSON::Any.new(field.id.to_i64)}
          valid = valid_name(field.name)
          props["iceberg-field-name"] = JSON::Any.new(field.name) unless valid == field.name
          type = optional(field, stored[i].data_type)
          if field.required?
            Arrow::Avro::Field.new(valid, type, extra_props: props)
          else
            Arrow::Avro::Field.new(valid, type, default: JSON::Any.new(nil), has_default: true, extra_props: props)
          end
        end
        Arrow::Avro::Schema.record(name, columns)
      end

      private def optional(field : IcebergField, stored : Arrow::DataType) : Arrow::Avro::Schema
        type = type(field, stored)
        field.required? || type.kind.null? ? type : Arrow::Avro::Schema.nullable(type)
      end

      private def type(field : IcebergField, stored : Arrow::DataType) : Arrow::Avro::Schema
        case field.type
        when "struct" then record_type("r#{field.id}", Storage.children(field), stored.child_fields.not_nil!)
        when "list"
          element = field.children[0]
          Arrow::Avro::Schema.array(optional(element, stored.child_field(0).data_type), extra_props: ids({"element-id", element}))
        when "map"
          key, value = field.children[0], field.children[1]
          if key.type == "string"
            return Arrow::Avro::Schema.map(optional(value, stored.child_field(1).data_type), extra_props: ids({"key-id", key}, {"value-id", value}))
          end
          entry = record_type("k#{key.id}_v#{value.id}", [key, value], [stored.child_field(0), stored.child_field(1)])
          Arrow::Avro::Schema.array(entry, logical_type: "map")
        when "variant"
          parts = [Arrow::Avro::Field.new("metadata", Arrow::Avro::Schema.bytes), Arrow::Avro::Field.new("value", Arrow::Avro::Schema.bytes)]
          Arrow::Avro::Schema.new(Arrow::Avro::TypeKind::Record, name: "r#{field.id}", fields: parts, logical_type: "variant")
        when "uuid" then Arrow::Avro::Schema.fixed("uuid_fixed", 16, logical_type: "uuid")
        when "time" then Arrow::Avro::Schema.time_micros
        when "timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns"
          logical = stored.time_unit.try(&.nanosecond?) ? "timestamp-nanos" : "timestamp-micros"
          adjusted = {"adjust-to-utc" => JSON::Any.new(field.type.starts_with?("timestamptz"))}
          Arrow::Avro::Schema.new(Arrow::Avro::TypeKind::Long, logical_type: logical, extra_props: adjusted)
        else plain(stored)
        end
      end

      private def plain(stored : Arrow::DataType) : Arrow::Avro::Schema
        case
        when stored.fixed_size_binary? then Arrow::Avro::Schema.fixed("fixed_#{stored.fixed_byte_width}", stored.fixed_byte_width)
        when stored.decimal?
          precision, scale = stored.decimal_precision.to_i32, stored.decimal_scale.to_i32
          Arrow::Avro::Schema.decimal(precision, scale, "decimal_#{precision}_#{scale}", decimal_width(precision))
        else Arrow::Avro::ArrowSchemaMapper.arrow_type_to_avro(stored)
        end
      end

      # Least number of bytes that hold all numbers with `precision` digits.
      private def decimal_width(precision : Int32) : Int32
        highest = 10_i128 ** precision - 1
        (1..16).find! { |width| width == 16 || highest < (1_i128 << (width * 8 - 1)) }
      end

      private def ids(*parts : {String, IcebergField}) : Hash(String, JSON::Any)
        parts.to_a.to_h { |name, field| {name, JSON::Any.new(field.id.to_i64)} }
      end

      # Avro names consist of ASCII letters, digits, and underscores.
      private def valid_name(name : String) : String
        String.build do |io|
          name.each_char_with_index do |char, i|
            if char == '_' || char.ascii_letter? || (i > 0 && char.ascii_number?)
              io << char
            elsif char.ascii_number?
              io << '_' << char
            else
              io << "_x" << char.ord.to_s(16, upcase: true)
            end
          end
          io << '_' if name.empty?
        end
      end
    end

    # :nodoc:
    # What manifests say about the values in each column, according to the table properties
    # `write.metadata.metrics.default` and `write.metadata.metrics.column.*`.
    class MetricsConfig
      private DEFAULT_WIDTH = 16

      # What to record of a column: how many characters or bytes of bounds, if any.
      private record Mode, counts : Bool, width : Int32?

      private FULL = Mode.new(true, Int32::MAX)

      @modes = {} of Int32 => Mode

      def initialize(properties : Hash(String, String), schema : IcebergSchema)
        chosen = properties["write.metadata.metrics.default"]?.try { |text| parse(text) }
        # Tables with very many columns do not get metrics for all of them unasked.
        limit = properties["write.metadata.metrics.max-inferred-column-defaults"]?.try(&.to_i?) || 100
        seen = 0
        schema.each_field do |field|
          seen += 1 unless field.nested?
          own = properties["write.metadata.metrics.column.#{schema.name_of(field.id)}"]?.try { |text| parse(text) }
          @modes[field.id] = own || chosen || Mode.new(seen <= limit, seen <= limit ? DEFAULT_WIDTH : nil)
        end
      end

      private def parse(text : String) : Mode?
        case text.strip.downcase
        when "none"                      then Mode.new(false, nil)
        when "counts"                    then Mode.new(true, nil)
        when "full"                      then FULL
        when /\Atruncate\((\d{1,9})\)\z/ then Mode.new(true, $1.to_i > 0 ? $1.to_i : nil)
        end
      end

      # The counts of those columns that have any.
      def counts(all : Hash(Int32, Int64)) : Hash(Int32, Int64)
        all.select { |id, _| mode(id).counts }
      end

      # `bounds` of the columns in `schema`, shortened as the mode says.
      def bounds(all : Hash(Int32, String), schema : IcebergSchema, upper : Bool) : Hash(Int32, String)
        kept = {} of Int32 => String
        all.each do |id, text|
          width = mode(id).width || next
          shortened = case schema.field_by_id(id).try(&.type)
                      when "string" then Literals.truncate(text, width, upper)
                      when "binary" then Literals.truncate(text.to_slice, width, upper).try { |bytes| String.new(bytes) }
                      else               text
                      end
          kept[id] = shortened if shortened
        end
        kept
      end

      private def mode(id : Int32) : Mode
        @modes[id]? || FULL
      end
    end
  end
end
