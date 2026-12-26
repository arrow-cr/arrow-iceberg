require "json"
require "./errors"
require "./fields"
require "./data_formats"

module Arrow
  module Iceberg
    # :nodoc:
    # Names that files without field ids have for the fields of a table, at every level.
    class NameMapping
      # Property of tables that has a mapping, in JSON.
      PROPERTY = "schema.name-mapping.default"

      # A field and those in it. Fields that a mapping knows by name only have no id.
      class Entry
        property id : Int32?
        getter names : Array(String)
        getter fields : Array(Entry)

        def initialize(@id : Int32?, @names : Array(String), @fields : Array(Entry) = [] of Entry)
        end

        def self.of(field : IcebergField) : Entry
          new(field.id, [field.name], field.children.map { |child| of(child) })
        end

        def to_json(json : JSON::Builder) : Nil
          json.object do
            @id.try { |id| json.field "field-id", id }
            json.field "names", @names
            json.field("fields") { json.array { @fields.each(&.to_json(json)) } } unless @fields.empty?
          end
        end
      end

      getter entries : Array(Entry)

      def initialize(@entries : Array(Entry))
      end

      # The names that `fields` have themselves.
      def self.of(fields : Array(IcebergField)) : NameMapping
        new(fields.map { |field| Entry.of(field) })
      end

      def self.parse(text : String) : NameMapping
        new(parse_entries(JSON.parse(text)))
      rescue ex : JSON::ParseException | KeyError | TypeCastError | OverflowError
        raise Arrow::SchemaError.new("Invalid Iceberg name mapping: #{ex.message}")
      end

      private def self.parse_entries(json : JSON::Any) : Array(Entry)
        json.as_a.map do |item|
          entry = item.as_h
          inner = entry["fields"]?.try { |fields| fields.raw.nil? ? nil : parse_entries(fields) }
          Entry.new(entry["field-id"]?.try(&.as_i?), entry["names"].as_a.map(&.as_s), inner || [] of Entry)
        end
      end

      # Mapping to store for a table that had the schemas `schemas`, of which `current` is the
      # latest, and the mapping `known` before. A name belongs to the field that had it last.
      def self.build(schemas : Array(Array(IcebergField)), current : Array(IcebergField), known : NameMapping?) : NameMapping
        new(merge(schemas + [current], known.try(&.entries) || [] of Entry))
      end

      private def self.merge(levels : Array(Array(IcebergField)), known : Array(Entry)) : Array(Entry)
        owners = {} of String => Int32
        parts = {} of Int32 => Array(Array(IcebergField))
        levels.each do |fields|
          fields.each do |field|
            owners[field.name] = field.id
            inner = parts[field.id] ||= [] of Array(IcebergField)
            inner << field.children if field.nested?
          end
        end
        known.each { |entry| entry.id.try { |id| entry.names.each { |name| owners[name] ||= id } } }
        entries = {} of Int32 => Entry
        parts.each { |id, inner| entries[id] = Entry.new(id, [] of String, merge(inner, known.find(&.id.== id).try(&.fields) || [] of Entry)) }
        known.each { |entry| entry.id.try { |id| entries[id] ||= Entry.new(id, [] of String, entry.fields) } }
        owners.each { |name, id| entries[id].names << name }
        entries.keys.sort!.map { |id| entries[id] } + known.select(&.id.nil?)
      end

      def to_json_string : String
        JSON.build { |json| json.array { @entries.each(&.to_json(json)) } }
      end

      def empty? : Bool
        @entries.empty?
      end

      # `columns` of a file without field ids with those that the first of `mappings` which
      # knows a name has for it.
      def self.assign(columns : Array(FileColumn), mappings : Array(NameMapping)) : Array(FileColumn)
        assign(columns, mappings.map(&.entries))
      end

      # `parts` has the names that a mapping uses for the parts of lists and maps. Those in
      # files depend on the format and the writer.
      private def self.assign(columns : Array(FileColumn), levels : Array(Array(Entry)), parts : Array(String)? = nil) : Array(FileColumn)
        columns.map do |column|
          name = parts.try(&.[column.index]?) || column.name
          found = levels.compact_map { |entries| entries.find(&.names.includes?(name)) }
          column.with_ids(found.compact_map(&.id).first?, assign(column.children, found.map(&.fields), parts_of(column.type)))
        end
      end

      private def self.parts_of(type : Arrow::DataType) : Array(String)?
        return ["element"] if type.list_like?
        ["key", "value"] if type.map?
      end
    end
  end
end
