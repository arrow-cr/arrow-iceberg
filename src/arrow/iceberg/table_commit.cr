require "./table"
require "./commit"
require "./data_writer"

module Arrow
  module Iceberg
    class IcebergTable
      # Commits `update` on the newest state of the table. Files written for it are deleted
      # unless they are used, or it stays unclear whether they are. `written` are the writers
      # of the data and delete files of this update.
      private def commit_update(update : SnapshotUpdate, max_retries : Int32, written : Array(FileWriter) = [] of FileWriter, current : Bool = false) : IcebergSnapshot
        update.types ||= @metadata.all_fields
        producer = SnapshotProducer.new(@store, @table_path, update, @cache.manifests)
        settled = false
        begin
          result = Arrow::Dataset::OCC.retry(max_retries: max_retries) do |attempt|
            refresh_for_commit(attempt) unless current && attempt == 0
            begin
              built = producer.build(@metadata, attempt) do |parent|
                check_branch(update.branch)
                manifests_of(parent)
              end
              begin
                commit_built(built, update)
              rescue ex : Arrow::Error
                raise ex
              rescue ex
                # Nobody considered this error, so that it does not tell what was committed.
                raise CommitStateUnknownError.new("Cannot tell whether a change of Iceberg table #{@table_path.inspect} was committed: #{ex.message}", cause: ex)
              end
              built
            rescue ex : ValidationError
              # Repeating the commit cannot help.
              ex
            end
          end
          raise result if result.is_a?(ValidationError)
          settled = true
          @cache.store_list({result.snapshot.snapshot_id, result.snapshot.manifest_list}, result.manifests)
          producer.clean_up(result, @metadata)
          @source.try(&.wrote(producer.written + written.flat_map(&.files).map { |file| resolve_path(file.file_path) }))
          result.snapshot
        rescue ex : CommitStateUnknownError
          settled = true
          raise ex
        ensure
          unless settled
            producer.clean_up(nil, @metadata)
            written.each(&.discard)
          end
        end
      end

      private def check_branch(name : String) : Nil
        ref = @metadata.reference(name)
        if ref.nil?
          return if name == "main"
          raise NotFoundError.new("Iceberg table #{@table_path.inspect} has no branch #{name.inspect}", status_code: 404)
        end
        raise Error.new("Cannot commit to #{name.inspect}: it is a tag of Iceberg table #{@table_path.inspect}") if ref.tag?
      end

      # Snapshot that `branch` points to.
      private def head_of(branch : String) : IcebergSnapshot?
        check_branch(branch)
        @metadata.reference(branch).try { |ref| @metadata.snapshot_by_id(ref.snapshot_id) }
      end

      private def commit_built(built : SnapshotProducer::Built, update : SnapshotUpdate) : Nil
        snapshot = built.snapshot
        current_id = @metadata.current_snapshot_id
        refs = @metadata.refs
        if update.staged?
          # Only the list of snapshots changes.
        elsif update.branch == "main"
          current_id = snapshot.snapshot_id
        else
          refs = refs.merge({update.branch => @metadata.reference(update.branch).not_nil!.at(snapshot.snapshot_id).to_json_any})
        end
        commit_next(
          snapshots: @metadata.snapshots + [snapshot],
          current_snapshot_id: current_id,
          refs: refs,
          last_sequence_number: Math.max(@metadata.last_sequence_number, snapshot.sequence_number),
          last_updated_ms: snapshot.timestamp_ms,
          next_row_id: built.next_row_id,
        )
      end

      # How long metadata files are kept at least.
      private METADATA_GRACE = 5.minutes

      # Writes the next version of the metadata, with `changes` applied to the current one.
      private def commit_next(**changes) : IcebergTableMetadata
        if source = @source
          updated = @metadata.next_version(**changes)
          @metadata, @metadata_path = source.commit(@metadata, updated)
          return @metadata
        end
        path = @metadata_path
        if path && !IcebergTable.versioned_metadata?(path)
          raise Error.new("Iceberg table #{@table_path.inspect} is managed by a catalog and can only be changed through it")
        end
        name = path ? ::File.basename(path) : "v#{@metadata.metadata_version}.metadata.json"
        # A writer that takes a deleted version for one that never existed would replace all that
        # was committed since. This keeps those versions for longer than any commit takes.
        since = IcebergTable.prunes_metadata?(@metadata) ? (Time.utc - METADATA_GRACE).to_unix_ms : Int64::MAX
        updated = @metadata.next_version(**changes, previous_location: locations.record("metadata/#{name}"), logged_since: since)
        new_path = IcebergTable.commit_metadata(@store, @table_path, updated, @metadata)
        delete_old_metadata(@metadata, updated)
        @metadata_path = new_path
        @metadata = updated
      end

      # Atomic OCC metadata commit using `put_if_absent` on `metadata/v<N>.metadata.json`.
      # Raises `ConflictError` if a concurrent writer already committed that version. Returns
      # the path of the new file.
      protected def self.commit_metadata(store : ::ObjectStore, table_path : String, meta : IcebergTableMetadata, previous : IcebergTableMetadata? = nil) : String
        compressed = compress_metadata?(previous)
        meta_path = metadata_file_path(table_path, meta.metadata_version, compressed)
        unless ExclusiveWrite.put(store, meta_path, encode_metadata(meta, compressed))
          raise ConflictError.new(
            "OCC conflict committing Iceberg metadata version #{meta.metadata_version} at #{meta_path.inspect}",
            status_code: 409,
            error_type: "CommitFailedException",
          )
        end
        if previous && prunes_metadata?(previous) && outrun?(store, table_path, meta.metadata_version)
          delete_quietly(store, meta_path)
          raise ConflictError.new("Iceberg metadata version #{meta.metadata_version} was committed and deleted before", status_code: 409, error_type: "CommitFailedException")
        end
        begin
          store.put(version_hint_path(table_path), meta.metadata_version.to_s.to_slice)
        rescue
          # The commit is complete; readers find versions that the hint does not name.
        end
        meta_path
      end

      protected def self.prunes_metadata?(meta : IcebergTableMetadata) : Bool
        meta.properties["write.metadata.delete-after-commit.enabled"]? == "true"
      end

      # Whether `version`, which was just written, had existed before: a slow writer can miss
      # that others committed it, and deleted it when it became old.
      private def self.outrun?(store : ::ObjectStore, table_path : String, version : Int32) : Bool
        attempt = 0
        loop do
          attempt += 1
          hint = store.get_if_exists(version_hint_path(table_path)).try { |raw| String.new(raw).strip.to_i? }
          return !hint.nil? && hint > version && existing_metadata(store, table_path, version + 1).nil?
        rescue ex
          raise CommitStateUnknownError.new("Cannot tell whether version #{version} of Iceberg table #{table_path.inspect} is the newest: #{ex.message}", cause: ex) if attempt == 3
        end
      end

      # Deletes metadata files that fell out of the log, if the table asks for it.
      private def delete_old_metadata(previous : IcebergTableMetadata, updated : IcebergTableMetadata) : Nil
        return unless IcebergTable.prunes_metadata?(updated)
        kept = updated.metadata_log.to_set
        previous.metadata_log.each do |path|
          IcebergTable.delete_quietly(@store, resolve_path(path)) unless kept.includes?(path)
        rescue Arrow::Error
          # The commit is done; files in another store stay there.
        end
      end

      # Refreshes before attempt `attempt` of a commit. The first one trusts the version hint:
      # if that is stale, the commit conflicts and is retried on the newest version.
      private def refresh_for_commit(attempt : Int32 = 0) : Nil
        # A catalog rejects commits that are not based on its current state.
        return if attempt == 0 && @source
        path = @metadata_path
        return refresh(force: attempt > 0) unless attempt == 0 && path
        hint, head = Boundary.guard("version hint") do
          Concurrently.map(@store, [IcebergTable.version_hint_path(@table_path), path]) { |name| name == path ? head_of_file(path) : @store.get_if_exists(name) }
        end
        replaced = head.nil? || !IcebergTable.names?(head, @metadata.table_uuid)
        return if !replaced && hint && String.new(hint).strip.to_i? == @metadata.metadata_version
        # The directory may hold another table by now, whose version has the same number.
        refresh(force: replaced)
      end

      private HEAD_SIZE = 1024

      # The part of a metadata file that says which table it belongs to.
      private def head_of_file(path : String) : Bytes?
        @store.get_range(path, 0_i64, HEAD_SIZE.to_i64)
      rescue ::ObjectStore::NotFoundError
        nil
      end

      # Whether `uuid` is in `head`, the first bytes of a metadata file.
      protected def self.names?(head : Bytes, uuid : String) : Bool
        if head.size > 2 && head[0] == 0x1f && head[1] == 0x8b
          plain = Bytes.new(HEAD_SIZE // 2)
          size = 0
          begin
            reader = Compress::Gzip::Reader.new(IO::Memory.new(head, writable: false))
            while size < plain.size && (read = reader.read(plain[size..])) > 0
              size += read
            end
          rescue Compress::Gzip::Error | Compress::Deflate::Error | IO::Error
            # The file goes on.
          end
          head = plain[0, size]
        end
        String.new(head).scrub.includes?(uuid)
      end

      # Runs an operation on a copy of this table, so that fibers sharing the table cannot
      # replace the metadata it is being built from.
      private def privately(& : IcebergTable -> T) : T forall T
        ensure_writable!
        copy = dup
        copy.private_copy = true
        begin
          Boundary.guard { yield copy }
        ensure
          # Even an operation that fails may have seen, or committed, newer versions.
          adopt(copy.metadata, copy.metadata_path)
        end
      end

      # Identifies the state of the table that is loaded.
      private def state_id
        {@metadata.metadata_version, @metadata.last_updated_ms, @metadata_path}
      end

      # Runs the block, which writes files for the current state of the table, again if it fails
      # because others added what it refers to.
      private def with_current_names(& : -> T) : T forall T
        yield
      rescue ex : Arrow::SchemaError | NotFoundError
        seen = state_id
        refresh(force: true)
        raise ex if state_id == seen
        yield
      end

      # Repeats an operation that depends on the rows of the table when concurrent commits
      # invalidated it, or made it possible.
      private def repeatedly(max_retries : Int32, & : -> T) : T forall T
        attempt = 0
        loop do
          newest = attempt > 0 || !@source.nil?
          newest ? refresh(force: true) : refresh_for_commit
          result = yield
          return result if newest || !result.nil?
          # Nothing is committed, so that no conflict would tell that the state was outdated.
          seen = state_id
          refresh(force: true)
          return result if state_id == seen
          attempt += 1
        rescue ex : ValidationError
          raise ex if attempt >= max_retries
          attempt += 1
        rescue ex : NotFoundError
          # Others may have expired the snapshot that was read.
          seen = state_id
          refresh(force: true)
          raise ex if attempt >= max_retries || state_id == seen
          attempt += 1
        end
      end

      # Commits a change of the metadata that `&block` derives from its current version.
      private def commit_change(max_retries : Int32, & : -> IcebergTableMetadata) : IcebergTableMetadata
        Arrow::Dataset::OCC.retry(max_retries: max_retries) do |attempt|
          # Only differences are sent to a catalog, which have to be to its current state.
          refresh_for_commit(@source ? attempt + 1 : attempt)
          yield
        end
      end

      private def ensure_writable! : Nil
        if sid = @pinned_snapshot_id
          raise Error.new("Cannot mutate time-travel pinned Iceberg table #{@table_path.inspect} at snapshot #{sid}")
        elsif ts = @pinned_as_of_timestamp_ms
          raise Error.new("Cannot mutate time-travel pinned Iceberg table #{@table_path.inspect} as_of #{ts}")
        end
      end

      # Deletes `path` if possible. Files that are left behind do no harm.
      protected def self.delete_quietly(store : ::ObjectStore, path : String) : Nil
        store.delete(path)
      rescue
      end
    end
  end
end
