require "json"
require "uuid"
require "./errors"
require "./schema"
require "./rest_types"
require "./metadata_changes"

module Arrow
  module Iceberg
    # A definition of a view in one SQL dialect.
    #
    # ```
    # Arrow::Iceberg::ViewRepresentation.new("SELECT id FROM orders", "spark")
    # ```
    struct ViewRepresentation
      # Query of the view.
      getter sql : String

      # Dialect `#sql` is written in, e.g. `"spark"`, `"trino"`, or `"duckdb"`.
      getter dialect : String

      # Kind of representation; the specification only defines `"sql"`.
      getter type : String

      @other : JSON::Any?

      def_equals @sql, @dialect, @type, @other

      # Creates an SQL representation.
      def initialize(@sql : String, @dialect : String)
        @type = "sql"
      end

      # Keeps a representation of a kind this library does not know.
      protected def initialize(@other : JSON::Any, @type : String)
        @sql = @dialect = ""
      end

      # Whether this is an SQL representation.
      def sql? : Bool
        @other.nil?
      end

      # Serializes this representation to Iceberg JSON format.
      def to_json(json : JSON::Builder) : Nil
        if other = @other
          return other.to_json(json)
        end
        json.object do
          json.field "type", @type
          json.field "sql", @sql
          json.field "dialect", @dialect
        end
      end

      # Deserializes a representation from parsed Iceberg JSON.
      def self.from_json_any(any : JSON::Any) : ViewRepresentation
        type = any["type"].as_s
        type.compare("sql", case_insensitive: true) == 0 ? new(any["sql"].as_s, any["dialect"].as_s) : new(any, type)
      end
    end

    # A version of the definition of a view.
    struct ViewVersion
      # Id of the version. `-1` in a request to a catalog refers to one it chooses.
      getter version_id : Int32

      # When the version was created.
      getter timestamp_ms : Int64

      # Schema of the rows of the view.
      getter schema_id : Int32

      # Information about the change, such as `"engine-name"`.
      getter summary : Hash(String, String)

      # The definition in one or more dialects.
      getter representations : Array(ViewRepresentation)

      # Namespace of tables that the definition names without one.
      getter default_namespace : Array(String)

      # Catalog of tables that the definition names without one, unless that of the view.
      getter default_catalog : String?

      def_equals @version_id, @timestamp_ms, @schema_id, @summary, @representations, @default_namespace, @default_catalog

      # Creates a version.
      def initialize(
        @version_id : Int32,
        @timestamp_ms : Int64,
        @schema_id : Int32,
        @representations : Array(ViewRepresentation),
        @default_namespace : Array(String),
        @default_catalog : String? = nil,
        @summary : Hash(String, String) = {} of String => String,
      )
      end

      # SQL of this version in `dialect`, if there is one.
      def sql(dialect : String) : String?
        @representations.find { |r| r.sql? && r.dialect.compare(dialect, case_insensitive: true) == 0 }.try(&.sql)
      end

      # Whether `other` defines the same view.
      def same_definition?(other : ViewVersion) : Bool
        @schema_id == other.schema_id && @summary == other.summary && @representations == other.representations &&
          @default_namespace == other.default_namespace && @default_catalog == other.default_catalog
      end

      # Copy with other ids.
      protected def with(version_id : Int32, schema_id : Int32) : ViewVersion
        ViewVersion.new(version_id, @timestamp_ms, schema_id, @representations, @default_namespace, @default_catalog, @summary)
      end

      # Raises `ArgumentError` if the version defines nothing, or a dialect twice.
      protected def validate! : Nil
        raise ArgumentError.new("A view requires a representation") if @representations.empty?
        dialects = @representations.select(&.sql?).map(&.dialect.downcase)
        repeated = dialects.tally.find { |_, count| count > 1 }
        raise ArgumentError.new("A view can have only one definition in the dialect #{repeated[0].inspect}") if repeated
      end

      # Serializes this version to Iceberg JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "version-id", @version_id
          json.field "timestamp-ms", @timestamp_ms
          json.field "schema-id", @schema_id
          json.field "summary", @summary
          json.field("representations") { json.array { @representations.each(&.to_json(json)) } }
          json.field "default-catalog", @default_catalog if @default_catalog
          json.field "default-namespace", @default_namespace
        end
      end

      # :nodoc:
      def to_json_any : JSON::Any
        JSON.parse(JSON.build { |json| to_json(json) })
      end

      # Deserializes a version from parsed Iceberg JSON.
      def self.from_json_any(any : JSON::Any) : ViewVersion
        new(
          any["version-id"].as_i,
          any["timestamp-ms"].as_i64,
          any["schema-id"].as_i,
          any["representations"].as_a.map { |r| ViewRepresentation.from_json_any(r) },
          any["default-namespace"].as_a.map(&.as_s),
          any["default-catalog"]?.try(&.as_s?),
          RestJson.strings(any["summary"]?),
        )
      end
    end

    # When a version of a view became the current one.
    record ViewHistoryEntry, version_id : Int32, timestamp_ms : Int64

    # Metadata of an Apache Iceberg view: its definitions over time and their schemas.
    #
    # ```
    # view = client.load_view(["analytics"], "daily_orders").metadata
    # view.current_version.sql("spark") # => "SELECT ..."
    # view.schema.fields.map(&.name)
    # ```
    class ViewMetadata
      # Versions of the view format this library supports.
      FORMAT_VERSION = 1

      # Number of versions that are kept unless the view's `version.history.num-entries` says
      # otherwise.
      private HISTORY_ENTRIES = 10

      # Identifies the view, also when it gets renamed.
      getter view_uuid : String

      # Version of the format.
      getter format_version : Int32

      # Base location of the files of the view.
      getter location : String

      # Known schemas of the view.
      getter schemas : Array(IcebergSchema)

      # Id of the version that is used.
      getter current_version_id : Int32

      # Known versions of the view.
      getter versions : Array(ViewVersion)

      # When versions became the current one, oldest first.
      getter history : Array(ViewHistoryEntry)

      # Properties of the view, e.g. `"comment"`.
      getter properties : Hash(String, String)

      # Creates view metadata. Raises `ArgumentError` if the current version or its schema is
      # missing.
      def initialize(
        @view_uuid : String,
        @location : String,
        @schemas : Array(IcebergSchema),
        @current_version_id : Int32,
        @versions : Array(ViewVersion),
        @history : Array(ViewHistoryEntry),
        @properties : Hash(String, String) = {} of String => String,
        @format_version : Int32 = FORMAT_VERSION,
      )
        raise ArgumentError.new("Unsupported Iceberg view format-version #{@format_version}") unless @format_version == FORMAT_VERSION
        current = version(@current_version_id) || raise ArgumentError.new("Iceberg view has no version #{@current_version_id}")
        @current_version = current
        @schema = @schemas.find { |s| s.schema_id == current.schema_id } || raise ArgumentError.new("Iceberg view has no schema #{current.schema_id}")
      end

      # The version that is used.
      getter current_version : ViewVersion

      # Schema of the rows of the view.
      getter schema : IcebergSchema

      # The version `id`, if it is still known.
      def version(id : Int32) : ViewVersion?
        @versions.find { |v| v.version_id == id }
      end

      # Serializes this metadata to Iceberg JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "view-uuid", @view_uuid
          json.field "format-version", @format_version
          json.field "location", @location
          json.field("schemas") { json.array { @schemas.each(&.to_json(json)) } }
          json.field "current-version-id", @current_version_id
          json.field("versions") { json.array { @versions.each(&.to_json(json)) } }
          json.field("version-log") do
            json.array do
              @history.each { |entry| json.object { json.field "version-id", entry.version_id; json.field "timestamp-ms", entry.timestamp_ms } }
            end
          end
          json.field "properties", @properties unless @properties.empty?
        end
      end

      # Deserializes view metadata from parsed Iceberg JSON.
      def self.from_json_any(any : JSON::Any) : ViewMetadata
        new(
          any["view-uuid"].as_s,
          any["location"].as_s,
          any["schemas"].as_a.map { |s| IcebergSchema.from_json_any(s) },
          any["current-version-id"].as_i,
          any["versions"].as_a.map { |v| ViewVersion.from_json_any(v) },
          any["version-log"].as_a.map { |entry| ViewHistoryEntry.new(entry["version-id"].as_i, entry["timestamp-ms"].as_i64) },
          RestJson.strings(any["properties"]?),
          any["format-version"].as_i,
        )
      end

      # Metadata after `updates` to `base`, or for a new view without it. Raises
      # `ArgumentError` for updates that are not possible.
      def self.apply(base : ViewMetadata?, updates : Array(TableUpdate)) : ViewMetadata
        uuid = base.try(&.view_uuid) || UUID.random.to_s
        location = base.try(&.location)
        schemas = base ? base.schemas.dup : [] of IcebergSchema
        versions = base ? base.versions.dup : [] of ViewVersion
        history = base ? base.history.dup : [] of ViewHistoryEntry
        properties = base ? base.properties.dup : {} of String => String
        current = base.try(&.current_version_id)
        last_schema = last_version = nil.as(Int32?)
        added = Set(Int32).new

        updates.each do |update|
          case action = update.action
          when "assign-uuid"
            wanted = required(update.uuid, action)
            raise ArgumentError.new("Cannot change the UUID of an existing view") if base && wanted != uuid
            uuid = wanted
          when "upgrade-format-version"
            version = required(update.format_version, action)
            raise ArgumentError.new("Unsupported format-version #{version} of a view") unless version == FORMAT_VERSION
          when "set-location"      then location = required(update.location, action).rstrip('/')
          when "set-properties"    then properties.merge!(required(update.updates, action))
          when "remove-properties" then required(update.removals, action).each { |key| properties.delete(key) }
          when "add-schema"
            schema = required(update.schema, action)
            schema.validate!(IcebergTableMetadata::FORMAT_VERSIONS.max)
            if existing = schemas.find { |s| MetadataChanges.same_json?(s, schema) }
              last_schema = existing.schema_id
            else
              if schemas.any? { |s| s.schema_id == schema.schema_id }
                schema = IcebergSchema.new(schemas.max_of(&.schema_id) + 1, schema.fields, schema.identifier_field_ids)
              end
              schemas << schema
              last_schema = schema.schema_id
            end
          when "add-view-version"
            version = ViewVersion.from_json_any(required(update.fields["view-version"]?, action))
            version.validate!
            schema_id = version.schema_id == -1 ? last_schema || raise ArgumentError.new("No schema was added") : version.schema_id
            raise ArgumentError.new("Unknown schema #{schema_id}") if schemas.none? { |s| s.schema_id == schema_id }
            version = version.with(version.version_id, schema_id)
            if existing = versions.find(&.same_definition?(version))
              last_version = existing.version_id
            else
              id = version.version_id
              id = (versions.max_of?(&.version_id) || 0) + 1 if id < 1 || versions.any? { |v| v.version_id == id }
              versions << version.with(id, schema_id)
              last_version = id
            end
            added << last_version
          when "set-current-view-version"
            id = required(update.fields["view-version-id"]?, action).as_i
            id = last_version || raise ArgumentError.new("No view version was added") if id == -1
            version = versions.find { |v| v.version_id == id } || raise ArgumentError.new("Unknown view version #{id}")
            next if id == current
            current = id
            # Versions that were just added have the time of their creation.
            history << ViewHistoryEntry.new(id, added.includes?(id) && base.try(&.version(id)).nil? ? version.timestamp_ms : Time.utc.to_unix_ms)
          else
            raise ArgumentError.new("Unsupported view update #{action.inspect}")
          end
        end

        current || raise ArgumentError.new("A new view requires a version")
        kept = properties["version.history.num-entries"]?.try { |raw| raw.to_i? || raise ArgumentError.new("Invalid version.history.num-entries #{raw.inspect}") } || HISTORY_ENTRIES
        raise ArgumentError.new("Invalid version.history.num-entries #{kept}") if kept < 1
        versions, history = expire(versions, history, current, Math.max(kept, added.size))
        new(uuid, location || raise(ArgumentError.new("A new view requires a location")), schemas, current, versions, history, properties)
      end

      # Whether `metadata` may be the result of `updates`.
      def self.applied?(metadata : ViewMetadata, updates : Array(TableUpdate)) : Bool
        updates.all? do |update|
          case update.action
          when "set-properties"    then (update.updates || {} of String => String).all? { |key, value| metadata.properties[key]? == value }
          when "remove-properties" then (update.removals || [] of String).none? { |key| metadata.properties.has_key?(key) }
          when "set-location"      then metadata.location == update.location.try(&.rstrip('/'))
          when "add-schema"        then update.schema.try { |schema| metadata.schemas.any? { |s| MetadataChanges.same_json?(s, schema) } } || false
          when "add-view-version"
            version = update.fields["view-version"]?.try { |raw| ViewVersion.from_json_any(raw) }
            # Others may have used the same definition, but not at the same time.
            !version.nil? && metadata.versions.any? { |v| v.timestamp_ms == version.timestamp_ms && v.same_definition?(version.with(v.version_id, v.schema_id)) }
          else true
          end
        end
      end

      private def self.required(value : T?, action : String) : T forall T
        value.nil? ? raise(ArgumentError.new("#{action} lacks its value")) : value
      end

      # The newest `kept` versions, including the current one, and the part of the history that
      # only names them.
      private def self.expire(versions : Array(ViewVersion), history : Array(ViewHistoryEntry), current : Int32, kept : Int32) : {Array(ViewVersion), Array(ViewHistoryEntry)}
        return {versions, history} if versions.size <= kept
        newest = versions.map(&.version_id).sort!.last(kept)
        newest = [current] + newest.skip(1) unless newest.includes?(current)
        remaining = newest.to_set
        gone = history.rindex { |entry| !remaining.includes?(entry.version_id) }
        {versions.select { |v| remaining.includes?(v.version_id) }, gone ? history.skip(gone + 1) : history}
      end
    end

    # Response of a catalog that loads or changes a view.
    struct LoadViewResponse
      # Location of the metadata file of the view.
      getter metadata_location : String

      # Metadata of the view.
      getter metadata : ViewMetadata

      # Settings for this view, e.g. `"token"`.
      getter config : Hash(String, String)

      # Creates a response.
      def initialize(@metadata_location : String, @metadata : ViewMetadata, @config : Hash(String, String) = {} of String => String)
      end

      # Deserializes a response from parsed Iceberg REST JSON.
      def self.from_json_any(any : JSON::Any) : LoadViewResponse
        new(any["metadata-location"].as_s, ViewMetadata.from_json_any(any["metadata"]), RestJson.strings(any["config"]?))
      end

      # Serializes this response to Iceberg REST JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "metadata-location", @metadata_location
          json.field("metadata") { @metadata.to_json(json) }
          json.field "config", @config unless @config.empty?
        end
      end
    end
  end
end
