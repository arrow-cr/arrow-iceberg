require "./rest_client"
require "./view"

module Arrow
  module Iceberg
    class RestClient
      # Lists the names of the views in a namespace (`GET /v1/[{prefix}/]namespaces/{ns}/views`).
      def list_views(namespace : Array(String) | String) : Array(String)
        list_view_identifiers(namespace).map(&.name)
      end

      # Lists the identifiers of the views in a namespace.
      def list_view_identifiers(namespace : Array(String) | String) : Array(TableIdentifier)
        require_endpoint("GET", "/v1/namespaces/{namespace}/views", "views")
        found = pages("#{v1_prefix}/namespaces/#{encoded(namespace)}/views", "identifiers")
        RestJson.parse("listing") { found.map { |id| TableIdentifier.from_json_any(id) } }
      end

      # Loads a view (`GET /v1/[{prefix}/]namespaces/{ns}/views/{view}`).
      def load_view(namespace : Array(String) | String, name : String) : LoadViewResponse
        require_endpoint("GET", VIEW_ENDPOINT, "views")
        view_response(@transport.request("GET", view_path(namespace, name)))
      end

      # Checks whether a view exists (`HEAD /v1/[{prefix}/]namespaces/{ns}/views/{view}`).
      def view_exists?(namespace : Array(String) | String, name : String) : Bool
        return false unless supported?("GET", VIEW_ENDPOINT) || supported?("HEAD", VIEW_ENDPOINT)
        exists?(view_path(namespace, name), VIEW_ENDPOINT)
      end

      # Creates a view with one or more definitions
      # (`POST /v1/[{prefix}/]namespaces/{ns}/views`). Tables that they name without a namespace
      # are in `default_namespace`, by default that of the view.
      #
      # ```
      # client.create_view(
      #   ["analytics"], "large_orders", schema,
      #   [Arrow::Iceberg::ViewRepresentation.new("SELECT * FROM orders WHERE amount > 1000", "spark")],
      # )
      # ```
      def create_view(
        namespace : Array(String) | String,
        name : String,
        schema : Arrow::Schema | IcebergSchema,
        representations : Array(ViewRepresentation),
        default_namespace : Array(String) | String | Nil = nil,
        default_catalog : String? = nil,
        location : String? = nil,
        properties : Hash(String, String) = {} of String => String,
        summary : Hash(String, String) = {} of String => String,
      ) : LoadViewResponse
        require_endpoint("POST", "/v1/namespaces/{namespace}/views", "views")
        ischema = view_schema(schema)
        inner = RestEncoding.normalize_namespace(default_namespace || namespace)
        version = ViewVersion.new(1, Time.utc.to_unix_ms, ischema.schema_id, representations, inner, default_catalog, summary)
        version.validate!
        body = JSON.build do |json|
          json.object do
            json.field "name", name
            json.field "location", location if location
            json.field("schema") { ischema.to_json(json) }
            json.field("view-version") { version.to_json(json) }
            json.field "properties", properties
          end
        end
        begin
          response = @transport.request("POST", "#{v1_prefix}/namespaces/#{encoded(namespace)}/views", body)
          accepted { view_response(response) }
        rescue ex : RestTransport::AmbiguousError
          found = settle(ex) { load_view(namespace, name) if view_exists?(namespace, name) }
          raise ex unless found && ViewMetadata.applied?(found.metadata, [TableUpdate.add_view_version(version)])
          found
        end
      end

      # Gives a view new definitions, keeping its history, and its properties except for those
      # in `properties`. Raises `ConflictError` if the view was replaced by another one.
      def replace_view(
        namespace : Array(String) | String,
        name : String,
        schema : Arrow::Schema | IcebergSchema,
        representations : Array(ViewRepresentation),
        default_namespace : Array(String) | String | Nil = nil,
        default_catalog : String? = nil,
        properties : Hash(String, String) = {} of String => String,
        summary : Hash(String, String) = {} of String => String,
      ) : LoadViewResponse
        current = load_view(namespace, name).metadata
        inner = RestEncoding.normalize_namespace(default_namespace || namespace)
        next_id = current.versions.max_of(&.version_id) + 1
        version = ViewVersion.new(next_id, Time.utc.to_unix_ms, -1, representations, inner, default_catalog, summary)
        version.validate!
        updates = [TableUpdate.add_schema(view_schema(schema)), TableUpdate.add_view_version(version), TableUpdate.set_current_view_version(-1)]
        updates << TableUpdate.set_properties(properties) unless properties.empty?
        commit_view(namespace, name, [TableRequirement.assert_view_uuid(current.view_uuid)], updates)
      end

      # Commits changes of a view (`POST /v1/[{prefix}/]namespaces/{ns}/views/{view}`).
      #
      # ```
      # updates = [Arrow::Iceberg::TableUpdate.set_properties({"comment" => "Orders above 1000"})]
      # client.commit_view(["analytics"], "large_orders", [] of Arrow::Iceberg::TableRequirement, updates)
      # ```
      def commit_view(namespace : Array(String) | String, name : String, requirements : Array(TableRequirement), updates : Array(TableUpdate)) : LoadViewResponse
        require_endpoint("POST", VIEW_ENDPOINT, "views")
        identifier = TableIdentifier.new(RestEncoding.normalize_namespace(namespace), name)
        body = JSON.build do |json|
          json.object do
            json.field("identifier") { identifier.to_json(json) }
            write_changes(json, requirements, updates)
          end
        end
        path = view_path(namespace, name)
        committing(-> { load_view(namespace, name).as(LoadViewResponse?) }, ->(loaded : LoadViewResponse) { ViewMetadata.applied?(loaded.metadata, updates).as(Bool?) }) do
          response = @transport.request("POST", path, body)
          accepted { view_response(response) }
        end
      end

      # Drops a view (`DELETE /v1/[{prefix}/]namespaces/{ns}/views/{view}`).
      def drop_view(namespace : Array(String) | String, name : String) : Nil
        require_endpoint("DELETE", VIEW_ENDPOINT, "views")
        delete(view_path(namespace, name))
      end

      # Renames a view (`POST /v1/[{prefix}/]views/rename`).
      def rename_view(
        source_namespace : Array(String) | String,
        source_name : String,
        dest_namespace : Array(String) | String,
        dest_name : String,
      ) : Nil
        require_endpoint("POST", "/v1/views/rename", "views")
        send_rename("#{v1_prefix}/views/rename", source_namespace, source_name, dest_namespace, dest_name) { |id| view_exists?(id.namespace, id.name) }
      end

      # Adds the view with the metadata file `metadata_location` to the catalog
      # (`POST /v1/[{prefix}/]namespaces/{ns}/register-view`).
      def register_view(namespace : Array(String) | String, name : String, metadata_location : String) : LoadViewResponse
        require_endpoint("POST", "/v1/namespaces/{namespace}/register-view", "registering views")
        body = {"name" => name, "metadata-location" => metadata_location}.to_json
        begin
          response = @transport.request("POST", "#{v1_prefix}/namespaces/#{encoded(namespace)}/register-view", body)
          accepted { view_response(response) }
        rescue ex : RestTransport::AmbiguousError
          found = settle(ex) { load_view(namespace, name) if view_exists?(namespace, name) }
          raise ex unless found && found.metadata_location == metadata_location
          found
        end
      end

      # Removes a table from the catalog, but keeps all of its files, so that it can be
      # registered elsewhere (`POST /v1/[{prefix}/]namespaces/{ns}/tables/{table}/unregister`).
      # Returns the last state of the table.
      def unregister_table(namespace : Array(String) | String, name : String) : LoadTableResponse
        require_endpoint("POST", "/v1/namespaces/{namespace}/tables/{table}/unregister", "unregistering tables")
        response = @transport.request("POST", "#{table_path(namespace, name)}/unregister", "{}")
        accepted { load_response(response) }
      end

      private VIEW_ENDPOINT = "/v1/namespaces/{namespace}/views/{view}"

      private def view_schema(schema : Arrow::Schema | IcebergSchema) : IcebergSchema
        schema.is_a?(IcebergSchema) ? schema : IcebergSchema.from_arrow_schema(schema, format_version: IcebergTableMetadata::FORMAT_VERSIONS.max)
      end

      private def view_path(namespace : Array(String) | String, name : String) : String
        "#{v1_prefix}/namespaces/#{encoded(namespace)}/views/#{URI.encode_path_segment(name)}"
      end

      private def view_response(response : HTTP::Client::Response) : LoadViewResponse
        RestJson.parse("view response") { LoadViewResponse.from_json_any(JSON.parse(response.body)) }
      end

      # Raises `CatalogError` if the server says what it supports, but not that. Others get asked.
      private def require_endpoint(method : String, path : String, what : String) : Nil
        return if supported?(method, path)
        raise CatalogError.new("The Iceberg REST catalog at #{@base_url} does not support #{what} (#{method} #{path})")
      end
    end
  end
end
