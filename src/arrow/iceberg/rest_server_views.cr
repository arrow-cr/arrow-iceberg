require "./rest_server"
require "./view"

module Arrow
  module Iceberg
    class RestServer
      private class StoredView
        getter metadata : ViewMetadata
        getter metadata_location : String

        def initialize(@metadata : ViewMetadata, @metadata_location : String)
        end
      end

      @views = {} of {Array(String), String} => StoredView

      # Handles requests for views. Returns `false` if there is no such route.
      private def route_views(context : HTTP::Server::Context, method : String, ns : Array(String), name : String?) : Bool
        if name.nil?
          case method
          when "GET"  then handle_list_views(context, ns)
          when "POST" then handle_create_view(context, ns)
          else             return false
          end
          return true
        end
        case method
        when "GET"
          view = @mutex.read { @views[{ns, name}]? }
          if view.nil? && (missing_loc = @mutex.read { @missing_views[{ns, name}]? })
            restored = read_view(missing_loc, ns, name)
            @mutex.write do
              if @missing_views[{ns, name}]? == missing_loc
                @missing_views.delete({ns, name})
                @views[{ns, name}] = restored
              end
            end
            view = restored
          end
          write_view(context, view || @mutex.read { find_view(ns, name) })
        when "HEAD"   then context.response.status_code = @mutex.read { @views.has_key?({ns, name}) } ? 204 : 404
        when "POST"   then handle_commit_view(context, ns, name)
        when "DELETE" then handle_delete_view(context, ns, name)
        else               return false
        end
        true
      end

      private def find_view(ns : Array(String), name : String) : StoredView
        @views[{ns, name}]? || raise NotFoundError.new("View does not exist: #{ns.join('.')}.#{name}", status_code: 404, error_type: "NoSuchViewException")
      end

      # Raises unless a table or view can get the name `name`.
      private def check_available(ns : Array(String), name : String) : Nil
        raise missing_namespace(ns) unless @namespaces.has_key?(ns)
        raise existing_table(ns, name) if @tables.has_key?({ns, name}) || @missing_tables.has_key?({ns, name})
        return unless @views.has_key?({ns, name}) || @missing_views.has_key?({ns, name})
        raise AlreadyExistsError.new("View already exists: #{ns.join('.')}.#{name}", status_code: 409, error_type: "AlreadyExistsException")
      end

      private def handle_list_views(context : HTTP::Server::Context, ns : Array(String)) : Nil
        names = @mutex.read do
          raise missing_namespace(ns) unless @namespaces.has_key?(ns)
          @views.keys.select { |(owner, _)| owner == ns }.map(&.[1]).sort!
        end
        write_identifiers(context, ns, names)
      end

      private def handle_create_view(context : HTTP::Server::Context, ns : Array(String)) : Nil
        parsed = JSON.parse(read_body(context))
        name = parsed["name"].as_s
        check_names([name])
        location = parsed["location"]?.try(&.as_s?) || @mutex.read { default_location(ns, name) }
        schema = IcebergSchema.from_json_any(parsed["schema"])
        version = ViewVersion.from_json_any(parsed["view-version"])
        updates = [
          TableUpdate.set_location(location),
          TableUpdate.set_properties(RestJson.strings(parsed["properties"]?)),
          TableUpdate.add_schema(schema),
          # The request cannot refer to another schema than the one in it.
          TableUpdate.add_view_version(version.with(version.version_id, -1)),
          TableUpdate.set_current_view_version(-1),
        ]
        stored = @mutex.write do
          check_available(ns, name)
          check_not_purging!(store_path_of(location, ns, name))
          view = write_view_metadata(ViewMetadata.apply(nil, updates), 0, ns, name)
          @views[{ns, name}] = view
          save_state
          if @state_path && !@store.exists?(store_path_of(view.metadata_location, ns, name))
            @views.delete({ns, name})
            save_state
            raise ConflictError.new("View metadata for #{ns.join('.')}.#{name} was removed concurrently", status_code: 409, error_type: "CommitFailedException")
          end
          view
        end
        write_view(context, stored)
      end

      private def handle_commit_view(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        requirements, updates = parse_changes(JSON.parse(read_body(context)))
        stored = @mutex.write do
          view = find_view(ns, name)
          requirements.each do |requirement|
            raise ArgumentError.new("Unsupported view requirement #{requirement.type.inspect}") unless requirement.type == "assert-view-uuid"
            next if requirement.uuid == view.metadata.view_uuid
            raise ConflictError.new("Requirement failed: view-uuid mismatch (expected #{requirement.uuid.inspect}, actual #{view.metadata.view_uuid.inspect})", status_code: 409, error_type: "CommitFailedException")
          end
          number = ::File.basename(view.metadata_location).to_i?(strict: false) || 0
          next_meta = ViewMetadata.apply(view.metadata, updates)
          if next_meta.location != view.metadata.location
            check_not_purging!(store_path_of(next_meta.location, ns, name))
          end
          changed = write_view_metadata(next_meta, number + 1, ns, name)
          @views[{ns, name}] = changed
          save_state
          if @state_path && !@store.exists?(store_path_of(changed.metadata_location, ns, name))
            @views[{ns, name}] = view
            save_state
            raise ConflictError.new("View metadata for #{ns.join('.')}.#{name} was removed concurrently", status_code: 409, error_type: "CommitFailedException")
          end
          changed
        end
        write_view(context, stored)
      end

      private def write_view_metadata(metadata : ViewMetadata, number : Int32, ns : Array(String), name : String) : StoredView
        relative = "metadata/#{number.to_s.rjust(5, '0')}-#{UUID.random}.metadata.json"
        ExclusiveWrite.put(@store, join_store_path(store_path_of(metadata.location, ns, name), relative), JSON.build { |json| metadata.to_json(json) }.to_slice)
        StoredView.new(metadata, "#{metadata.location}/#{relative}")
      end

      private def read_view(metadata_location : String, ns : Array(String), name : String) : StoredView
        raw = Boundary.guard("view metadata file #{metadata_location.inspect}") { @store.get(store_path_of(metadata_location, ns, name)) }
        StoredView.new(ViewMetadata.from_json_any(JSON.parse(String.new(IcebergTable.inflate_metadata(raw)))), metadata_location)
      end

      private def handle_register_view(context : HTTP::Server::Context, ns : Array(String)) : Nil
        parsed = JSON.parse(read_body(context))
        name, location = parsed["name"].as_s, parsed["metadata-location"].as_s
        check_names([name])
        stored = @mutex.write do
          check_available(ns, name)
          view = read_view(location, ns, name)
          check_not_purging!(store_path_of(view.metadata.location, ns, name))
          @views[{ns, name}] = view
          save_state
          if @state_path && !@store.exists?(store_path_of(view.metadata_location, ns, name))
            @views.delete({ns, name})
            save_state
            raise ConflictError.new("View metadata for #{ns.join('.')}.#{name} was removed concurrently", status_code: 409, error_type: "CommitFailedException")
          end
          view
        end
        write_view(context, stored)
      end

      private def handle_delete_view(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        @mutex.write do
          if @views.delete({ns, name}).nil? && @missing_views.delete({ns, name}).nil?
            find_view(ns, name)
          end
          save_state
        end
        context.response.status_code = 204
      end

      private def handle_rename_view(context : HTTP::Server::Context) : Nil
        parsed = JSON.parse(read_body(context))
        from, to = TableIdentifier.from_json_any(parsed["source"]), TableIdentifier.from_json_any(parsed["destination"])
        check_names([to.name])
        @mutex.write do
          view = find_view(from.namespace, from.name)
          check_available(to.namespace, to.name)
          @views.delete({from.namespace, from.name})
          @views[{to.namespace, to.name}] = view
          save_state
        end
        context.response.status_code = 204
      end

      private def handle_unregister_table(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        removed = changing({ns, name}) do
          table = @tables[{ns, name}]? || raise missing_table(ns, name)
          @tables.delete({ns, name})
          save_state
          table
        end
        write_changed_table(context, ns, name, removed)
      end

      private def write_view(context : HTTP::Server::Context, view : StoredView) : Nil
        write_json(context, 200) { |json| LoadViewResponse.new(view.metadata_location, view.metadata).to_json(json) }
      end
    end
  end
end
