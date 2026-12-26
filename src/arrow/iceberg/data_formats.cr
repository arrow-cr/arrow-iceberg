require "arrow-orc"
require "arrow-avro"
require "arrow-parquet"
require "arrow-dataset"
require "object-store"
require "./errors"
require "./schema"

module Arrow
  module Iceberg
    # :nodoc:
    # Column of a data file, or a part of a nested one.
    class FileColumn
      getter name : String
      getter field_id : Int32?
      getter type : Arrow::DataType

      # Position among the columns, or in what it is part of.
      getter index : Int32

      # Fields of a struct, the element of a list, or the key and value of a map.
      getter children : Array(FileColumn)

      # Whether the file says that this is a variant.
      getter? variant : Bool

      # Whether this is a Parquet timestamp of 96 bits, which can be read in any unit.
      getter? int96 : Bool

      def initialize(@name : String, @field_id : Int32?, @type : Arrow::DataType, @index : Int32, @children : Array(FileColumn) = [] of FileColumn, @variant : Bool = false, @int96 : Bool = false)
      end

      # The same with other ids.
      def with_ids(field_id : Int32?, children : Array(FileColumn)) : FileColumn
        FileColumn.new(@name, field_id, @type, @index, children, @variant, @int96)
      end

      # Whether this or anything in it has a field id.
      def ids? : Bool
        !@field_id.nil? || @children.any?(&.ids?)
      end

      # Type of the values, with nothing but the ids in the metadata.
      def field(type : Arrow::DataType = @type) : Arrow::Field
        Arrow::Field.new(@name, type, nullable: true)
      end

      def_equals_and_hash @name, @field_id, @type, @index, @children, @variant, @int96
    end

    # :nodoc:
    # Format of a data or delete file.
    enum FileFormat
      Parquet
      Orc
      Avro
      Puffin

      # Format called `name` in a manifest.
      def self.of(name : String, path : String) : FileFormat
        parse?(name) || raise Arrow::UnsupportedError.new("Iceberg files in #{name} format are not supported: #{path}")
      end

      # Name in manifests.
      def label : String
        to_s.upcase
      end
    end

    # :nodoc:
    # Yields files of a store.
    module StoredFiles
      extend self

      # Yields the file at `path`. Raises `Arrow::Error` if it turns out to be damaged.
      def read(store : ::ObjectStore, path : String, format : String, & : IO -> T) : T forall T
        io = store.open_read_io(path)
        begin
          yield io
        ensure
          io.close
        end
      rescue ex : IO::EOFError | IndexError | OverflowError | ArgumentError
        raise Arrow::Error.new("Invalid #{format} file #{path.inspect}: #{ex.message}", cause: ex)
      end

      # Stream made by the block, which closes the file at `path` at the end.
      def stream(store : ::ObjectStore, path : String, & : IO -> Arrow::BatchStream) : Arrow::BatchStream
        io = store.open_read_io(path)
        begin
          OwnedIOStream.new(yield(io), io)
        rescue ex
          io.close
          raise ex
        end
      end
    end

    # :nodoc:
    # Columns of Parquet files.
    module ParquetFooter
      extend self

      # Reads the columns of the file at `path`, adding its metadata to `meta_cache`.
      def read_columns(store : ::ObjectStore, path : String, size : Int64, meta_cache : Arrow::Dataset::ParquetMetaCache?) : Array(FileColumn)
        meta = meta_cache.try(&.get(path, size)).try(&.metadata) || StoredFiles.read(store, path, "Parquet") do |io|
          Arrow::Dataset::ParquetScanHelpers.load_metadata_from_io(io, path, size, meta_cache)[0]
        end
        columns(meta.tree.fields)
      end

      private def columns(nodes : Array(Arrow::Parquet::SchemaNode)) : Array(FileColumn)
        nodes.map_with_index do |node, i|
          int96 = node.leaf? && node.element.physical_type == Arrow::Parquet::PhysicalType::Int96
          FileColumn.new(node.name, node.field_id, node.data_type, i, columns(node.children), node.variant?, int96)
        end
      end
    end

    # :nodoc:
    # ORC data and delete files.
    module OrcFiles
      extend self

      FIELD_ID = "iceberg.id"

      # Reads the columns of the file at `path`.
      def read_columns(store : ::ObjectStore, path : String) : Array(FileColumn)
        StoredFiles.read(store, path, "ORC") do |io|
          meta = Arrow::ORC::Reader.read_file_meta(io)
          ids = Arrow::ORC::OrcSchemaMapper.column_ids(meta.footer)
          meta.schema.fields.map_with_index { |field, i| column(meta.footer.types, ids[i], field.name, field.data_type, i) }
        end
      end

      private def column(types : Array(Arrow::ORC::OrcType), id : Int32, name : String, type : Arrow::DataType, index : Int32) : FileColumn
        stored = types[id]
        attributes = stored.attributes
        names = type.nested? && !type.union? ? type.child_names : nil
        children = [] of FileColumn
        if types_of = type.child_types.try { |all| all unless type.union? }
          types_of.each_with_index { |child, i| children << column(types, stored.subtypes[i].to_i32, names.try(&.[i]?) || i.to_s, child, i) }
        end
        FileColumn.new(name, attributes.try(&.[FIELD_ID]?).try(&.to_i32?), type, index, children, attributes.try(&.["iceberg.struct-type"]?) == "VARIANT")
      end

      # Opens the columns at `projection` in file order.
      def open(store : ::ObjectStore, path : String, projection : Array(Int32), pool : Arrow::MemoryPool) : Arrow::BatchStream
        StoredFiles.stream(store, path) do |io|
          meta = Arrow::ORC::Reader.read_file_meta(io)
          options = Arrow::File::ReadOptions.new(pool: pool, projection: projection)
          Arrow::ORC::OrcBatchStream.new(io, meta, meta.schema.project(projection), options)
        end
      end
    end

    # :nodoc:
    # Avro data and delete files.
    module AvroFiles
      extend self

      # Reads the columns of the file at `path`.
      def read_columns(store : ::ObjectStore, path : String) : Array(FileColumn)
        StoredFiles.read(store, path, "Avro") do |io|
          reader = Arrow::Avro::AvroBatchReader.new(io)
          types = reader.full_schema.fields
          reader.avro_schema.fields.map_with_index { |field, i| column(field.schema, types[i].name, id(field.extra_props, "field-id"), types[i].data_type, i) }
        end
      end

      private def id(properties : Hash(String, JSON::Any)?, key : String) : Int32?
        properties.try(&.[key]?).try(&.as_i?)
      end

      private def column(schema : Arrow::Avro::Schema, name : String, field_id : Int32?, type : Arrow::DataType, index : Int32) : FileColumn
        schema = schema.non_null_branch || schema if schema.kind.union?
        children = [] of FileColumn
        case type.kind
        when .struct?
          schema.fields.each_with_index { |field, i| children << column(field.schema, type.struct_fields[i][0], id(field.extra_props, "field-id"), type.struct_fields[i][1], i) }
        when .list?
          schema.items.try { |items| children << column(items, "element", id(schema.extra_props, "element-id"), type.list_element_type, 0) }
        when .map?
          if values = schema.values
            children << FileColumn.new("key", id(schema.extra_props, "key-id"), type.map_key_type, 0)
            children << column(values, "value", id(schema.extra_props, "value-id"), type.map_value_type, 1)
          elsif entry = schema.items
            parts = {type.map_key_type, type.map_value_type}
            entry.fields.each_with_index { |field, i| children << column(field.schema, field.name, id(field.extra_props, "field-id"), parts[i], i) }
          end
        end
        FileColumn.new(name, field_id, type, index, children)
      end

      # Opens the columns at `projection` in file order.
      def open(store : ::ObjectStore, path : String, projection : Array(Int32), pool : Arrow::MemoryPool) : Arrow::BatchStream
        StoredFiles.stream(store, path) { |io| Arrow::Avro::AvroBatchStream.new(Arrow::Avro::AvroBatchReader.new(io, pool, projection)) }
      end
    end

    # :nodoc:
    # Stream that closes the file it reads from.
    private class OwnedIOStream
      include Arrow::BatchStream

      def initialize(@inner : Arrow::BatchStream, @io : IO)
      end

      def schema : Arrow::Schema
        @inner.schema
      end

      def next_batch : Arrow::RecordBatch?
        @inner.next_batch
      end

      def close : Nil
        @inner.close
        @io.close unless @io.closed?
      end
    end
  end
end
