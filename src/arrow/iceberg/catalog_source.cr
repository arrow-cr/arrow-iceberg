require "sync"
require "./rest_types"
require "./metadata_changes"
require "./commit"

module Arrow
  module Iceberg
    # :nodoc:
    # Table metadata managed by a REST catalog.
    class CatalogSource
      include MetadataSource

      getter identifier : TableIdentifier

      # Loads the table `name`.
      def initialize(@client : RestClient, namespace : Array(String), name : String)
        @identifier = TableIdentifier.new(namespace, name)
        @lock = Sync::Mutex.new
        @current, @etag = @client.load_newer(namespace, name, nil, nil).not_nil!
      end

      # State of the table as last seen.
      def current : LoadTableResponse
        @lock.synchronize { @current }
      end

      def load : {IcebergTableMetadata, String?}
        seen, etag = @lock.synchronize { {@current, @etag} }
        if newer = @client.load_newer(@identifier.namespace, @identifier.name, etag, seen.config["token"]?, seen.metadata)
          loaded, etag = newer
          # What was derived from the same metadata stays valid, but not what it may be used for.
          loaded = loaded.with_metadata(seen.metadata) if !loaded.metadata_location.empty? && loaded.metadata_location == seen.metadata_location
          store(loaded, etag)
          return result(loaded)
        end
        result(seen)
      end

      def plan(metadata : IcebergTableMetadata, request : ScanRequest) : {PlannedScan, ::ObjectStore?}?
        @client.plan_for(@identifier, metadata, request, current.config)
      end

      def metadata_location : String?
        current.metadata_location.presence
      end

      def read_restrictions : ReadRestrictions?
        current.read_restrictions
      end

      def commit(base : IcebergTableMetadata, updated : IcebergTableMetadata) : {IcebergTableMetadata, String?}
        updates = MetadataChanges.updates(base, updated)
        return {base, nil} if updates.empty?
        seen = current
        etag = nil
        begin
          committed, etag = @client.send_commit(@identifier.namespace, @identifier.name, MetadataChanges.requirements(base, updates), updates, seen.config["token"]?, base)
        rescue ex : CommitStateUnknownError
          raise ex
        rescue ex : CatalogError
          # Servers may refuse row ids or sequence numbers that were used in the meantime by
          # other means than a conflict.
          raise ex unless ex.status_code == 400 && load[0].last_updated_ms != base.last_updated_ms
          raise ConflictError.new(ex.message || "Conflict", status_code: 409, error_type: ex.error_type, cause: ex)
        end
        store(LoadTableResponse.new(committed.metadata_location, committed.metadata, seen.config, seen.storage_credentials, seen.read_restrictions), etag)
        result(committed)
      end

      # Both together, as `#load` must not ask for changes since another state than the one it has.
      private def store(current : LoadTableResponse, etag : String?) : Nil
        @lock.synchronize { @current, @etag = current, etag }
      end

      private def result(loaded : LoadTableResponse) : {IcebergTableMetadata, String?}
        {loaded.metadata, nil}
      end
    end

    # :nodoc:
    # Table metadata whose changes are collected for a later commit.
    class StagedSource
      include MetadataSource

      getter identifier : TableIdentifier

      # State before the transaction, or `nil` for a new table.
      getter base : IcebergTableMetadata?

      getter staged : IcebergTableMetadata

      getter read_restrictions : ReadRestrictions?

      # Files written for the changes.
      getter written = [] of String

      # States whose files are not needed any more once the changes are committed.
      getter obsolete = [] of IcebergTableMetadata

      def initialize(@identifier : TableIdentifier, @base : IcebergTableMetadata?, @staged : IcebergTableMetadata, @read_restrictions : ReadRestrictions? = nil)
      end

      def wrote(paths : Array(String)) : Nil
        @written.concat(paths)
      end

      def delete_later(before : IcebergTableMetadata) : Bool
        @obsolete << before
        true
      end

      def load : {IcebergTableMetadata, String?}
        {@staged, nil}
      end

      def commit(base : IcebergTableMetadata, updated : IcebergTableMetadata) : {IcebergTableMetadata, String?}
        raise ConflictError.new("Iceberg table was changed concurrently within a transaction", status_code: 409) unless base.same?(@staged)
        @staged = updated
        {updated, nil}
      end
    end

    # Changes of several tables of a catalog that are committed together.
    # See `RestClient#transaction`.
    class Transaction
      # :nodoc:
      def initialize(@client : RestClient)
        @tables = {} of {Array(String), String} => {IcebergTable, StagedSource}
      end

      # Opens a table whose changes become part of this transaction.
      def table(namespace : Array(String) | String, name : String) : IcebergTable
        parts = RestEncoding.normalize_namespace(namespace)
        entry = @tables[{parts, name}] ||= begin
          source = CatalogSource.new(@client, parts, name)
          metadata = source.current.metadata
          staged = StagedSource.new(source.identifier, metadata, metadata, source.read_restrictions)
          {@client.open_loaded(source).managed_by(staged, nil), staged}
        end
        entry[0]
      end

      # :nodoc:
      def create(identifier : TableIdentifier, loaded : LoadTableResponse) : IcebergTable
        staged = StagedSource.new(identifier, nil, loaded.metadata, loaded.read_restrictions)
        table = @client.open_staged(identifier, loaded).managed_by(staged, nil)
        @tables[{identifier.namespace, identifier.name}] = {table, staged}
        table
      end

      # :nodoc:
      def commit : Nil
        changes = @tables.values.compact_map do |(_, source)|
          updates = MetadataChanges.updates(source.base, source.staged)
          {source.identifier, MetadataChanges.requirements(source.base, updates), updates} unless updates.empty?
        end
        return discard if changes.empty?
        begin
          if changes.size == 1
            @client.commit_table(changes[0][0].namespace, changes[0][0].name, changes[0][1], changes[0][2])
          else
            @client.commit_transaction(changes)
          end
        rescue ex : CommitStateUnknownError
          raise ex
        rescue ex
          discard
          raise ex
        end
        @tables.each_value { |(_, source)| delete_obsolete(source) unless source.obsolete.empty? }
      end

      # Others may have started to use some of the files, so that this asks the catalog again.
      private def delete_obsolete(source : StagedSource) : Nil
        table = @client.open_table(source.identifier.namespace, source.identifier.name)
        return unless source.base.try(&.table_uuid.== table.metadata.table_uuid)
        source.obsolete.each { |before| table.delete_unreachable(before) }
      rescue Arrow::Error
        # What is left behind are orphans.
      end

      # :nodoc:
      # Deletes the files written for changes that will never be committed.
      def discard : Nil
        @tables.each_value { |(table, source)| table.delete_files_at(source.written) }
      end
    end
  end
end
