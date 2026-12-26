require "uuid"
require "arrow-dataset"
require "object-store"
require "./errors"
require "./schema"
require "./manifest"
require "./metadata"
require "./locations"
require "./uuid_partitions"
require "./read_restrictions"

module Arrow
  module Iceberg
    # :nodoc:
    # Runs blocks concurrently where that pays off.
    module Concurrently
      extend self

      # Whether requests to `store` have no noticeable latency, and its errors are final.
      # Crystal widens `is_a?(A | B)` to a module that both types include.
      def local?(store : ::ObjectStore) : Bool
        store.is_a?(::ObjectStore::MemoryObjectStore) || store.is_a?(::ObjectStore::LocalObjectStore)
      end

      # Maps `items` in order, with up to `workers` fibers if `store` is remote.
      def map(store : ::ObjectStore, items : Array(T), workers : Int32 = 16, &block : T -> U) : Array(U) forall T, U
        return items.map { |item| block.call(item) } if local?(store)
        all(items, workers, &block)
      end

      # Maps `items` in order with up to `workers` fibers.
      def all(items : Array(T), workers : Int32 = 16, &block : T -> U) : Array(U) forall T, U
        return items.map { |item| block.call(item) } if items.size < 2
        results = Array(U?).new(items.size, nil)
        queue = Channel(Int32).new(items.size)
        items.size.times { |i| queue.send(i) }
        queue.close
        count = Math.min(workers, items.size)
        done = Channel(Exception?).new(count)
        count.times do
          spawn do
            error : Exception? = nil
            begin
              while i = queue.receive?
                results[i] = block.call(items[i])
              end
            rescue ex
              error = ex
              # Nothing is left to do for the others.
              while queue.receive?
              end
            end
            done.send(error)
          end
        end
        errors = Array.new(count) { done.receive }
        errors.each { |error| raise error if error }
        results.map(&.as(U))
      end
    end

    # :nodoc:
    # Tells whether what was read for one schema can be used for another, which most of the
    # time are the same as in the call before.
    class Typed
      @last : {IcebergSchema, IcebergSchema, Bool}?

      def same?(known : IcebergSchema?, wanted : IcebergSchema?) : Bool
        return known.nil? && wanted.nil? unless known && wanted
        return true if known.same?(wanted)
        if (last = @last) && last[0].same?(known) && last[1].same?(wanted)
          return last[2]
        end
        known.same_values?(wanted).tap { |same| @last = {known, wanted, same} }
      end
    end

    # :nodoc:
    # Entries of immutable manifest files, shared by all views of a table.
    class ManifestCache
      # Total number of entries kept.
      private CAPACITY = 2_000_000

      private alias Key = {String, Int64?, Int64}

      def initialize
        @lock = Sync::Mutex.new
        @entries = {} of Key => {Array(ManifestEntry), IcebergSchema?}
        @alike = Typed.new
        @size = 0
      end

      # Entries of `manifest`, which must not be modified.
      def fetch(store : ::ObjectStore, locations : Locations, manifest : ManifestFile, schema : IcebergSchema?) : Array(ManifestEntry)
        # What entries inherit depends on the manifest list.
        key = {manifest.manifest_path, manifest.first_row_id, manifest.sequence_number}
        found = @lock.synchronize do
          entries, known = @entries[key]? || next
          next unless @alike.same?(known, schema)
          @entries[key] = {entries, schema} unless known.same?(schema)
          entries
        end
        return found if found
        raw = Boundary.guard("manifest #{manifest.manifest_path.inspect}") { store.get(locations.resolve(manifest.manifest_path)) }
        entries = manifest.read_entries(raw, schema)
        @lock.synchronize do
          @size += entries.size + 1 unless @entries.has_key?(key)
          @entries[key] = {entries, schema}
          while @size > CAPACITY && @entries.size > 1
            _, dropped = @entries.shift
            @size -= dropped[0].size + 1
          end
        end
        entries
      end
    end

    # :nodoc:
    # Writes to a store such that a failed request does not leave open what happened.
    module ExclusiveWrite
      extend self

      private ATTEMPTS = 4

      private enum Found
        Ours
        Others
        Nothing
        Unreadable
      end

      # Creates `path` with `data`, which has to be unique to the caller. Returns `false` if
      # somebody else created it. Raises `CommitStateUnknownError` if that stays unclear.
      def put(store : ::ObjectStore, path : String, data : Bytes) : Bool
        attempt = 0
        loop do
          attempt += 1
          failure = nil
          begin
            return true if store.put_if_absent(path, data)
          rescue ex
            # Drivers also pass on what `HTTP::Client` raises for an invalid response.
            failure = ex
          end
          # A repeated request finds the result of an earlier one that seemed to fail.
          found = look(store, path, data)
          return true if found.ours?
          return false if found.others? || (found.nothing? && failure.nil? && attempt == 1)
          raise failure if failure.is_a?(ArgumentError) && found.unreadable?
          if failure && found.nothing? && Concurrently.local?(store)
            raise StoreError.new("Failed to write Iceberg file #{path.inspect}: #{failure.message}", cause: failure)
          end
          if attempt >= ATTEMPTS || Concurrently.local?(store)
            raise CommitStateUnknownError.new("Cannot tell whether Iceberg file #{path.inspect} was written: #{failure.try(&.message) || "it cannot be read"}", cause: failure)
          end
          sleep (20 * attempt).milliseconds
        end
      end

      # Whose contents `path` has. They only count as those of others when they were read
      # twice, as a damaged response must not lead to files being deleted that are in use.
      private def look(store : ::ObjectStore, path : String, data : Bytes) : Found
        found = store.get_if_exists(path) || return Found::Nothing
        return Found::Ours if found == data
        again = store.get_if_exists(path)
        return Found::Ours if again == data
        again == found ? Found::Others : Found::Unreadable
      rescue
        Found::Unreadable
      end
    end

    # :nodoc:
    # Where the metadata of a table is stored if not in version files next to its data.
    module MetadataSource
      # Current metadata and the store path it was read from.
      abstract def load : {IcebergTableMetadata, String?}

      # Replaces `base` by `updated`, raising `ConflictError` if `base` is not current.
      # Returns the committed metadata, which may differ in what the catalog assigns.
      abstract def commit(base : IcebergTableMetadata, updated : IcebergTableMetadata) : {IcebergTableMetadata, String?}

      # Files of a scan, and the store to read them from if not that of the table, or `nil` if
      # the table has to find them on its own. See `ScanRequest`.
      def plan(metadata : IcebergTableMetadata, request : ScanRequest) : {PlannedScan, ::ObjectStore?}?
      end

      # Location of the metadata file that `#load` returned the contents of, if known.
      def metadata_location : String?
      end

      # What readers may see of the table.
      def read_restrictions : ReadRestrictions?
      end

      # Gets the store paths of the files that were written for a change that `#commit` accepted.
      def wrote(paths : Array(String)) : Nil
      end

      # Takes over the deletion of files that `before` refers to and the table does not need any
      # more, if what `#commit` accepted is not final yet.
      def delete_later(before : IcebergTableMetadata) : Bool
        false
      end
    end

    # :nodoc:
    # What a scan reads.
    record ScanRequest,
      snapshot_id : Int64,
      schema : IcebergSchema,
      columns : Array(String)? = nil,
      predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
      limit : Int64? = nil,
      snapshot_schema : Bool = false,
      # Whether more rows than `limit` have to be read to return that many.
      filtered : Bool = false,
      # Snapshot whose successors are read, for a scan of what was appended since.
      start_snapshot_id : Int64? = nil

    # :nodoc:
    # Change of the files of a table, committed as one snapshot.
    class SnapshotUpdate
      alias Validation = IcebergTableMetadata, IcebergSnapshot? ->

      getter operation : String
      getter branch : String

      # Files to add; delete files are told apart by their content.
      getter added = [] of DataFile

      # Files to remove, by key. Committing fails unless all are part of the branch.
      getter removed = {} of {String, Int64?} => DataFile

      # Additional entries of the snapshot summary.
      getter properties = {} of String => String

      # :nodoc:
      # Fields as they were when `#added` was described.
      property types : IcebergSchema?

      # Checked against the state every attempt is based on.
      property validation : Validation?

      # Data sequence number of the added data files, if they hold rows added earlier.
      property data_sequence_number : Int64?

      # Whether the snapshot is only added to the table, without changing the branch.
      property? staged : Bool = false

      # Chooses the manifests to combine into one, instead of merging small ones.
      property rewrite : (ManifestFile -> Bool)?

      property timestamp_ms : Int64?

      # Called for every attempt to add or remove files that depend on the current state.
      property prepare : (SnapshotUpdate, IcebergTableMetadata, IcebergSnapshot? -> Nil)?

      def initialize(@operation : String, @branch : String = "main")
      end

      def add(files : Enumerable(DataFile)) : self
        @added.concat(files)
        self
      end

      def remove(files : Enumerable(DataFile)) : self
        files.each { |file| @removed[file.key] = file }
        self
      end

      def reset(added : Int32, removed : Hash({String, Int64?}, DataFile)) : Nil
        @added.truncate(0, added)
        @removed.clear.merge!(removed)
      end
    end

    # :nodoc:
    # Builds the manifests, manifest list, and snapshot of a `SnapshotUpdate`. Manifests do
    # not contain what depends on the state a commit is based on, and are reused when it has
    # to be repeated.
    class SnapshotProducer
      private MERGE_ENABLED = "commit.manifest-merge.enabled"
      private MERGE_COUNT   = "commit.manifest.min-count-to-merge"
      private TARGET_SIZE   = "commit.manifest.target-size-bytes"

      getter snapshot_id : Int64

      @snapshot_id = 0_i64
      @format_version = 0
      @added_count = -1

      def initialize(@store : ::ObjectStore, @table_path : String, @update : SnapshotUpdate, @cache : ManifestCache)
        @written = [] of String
        @added_manifests = [] of ManifestFile
        # Replacements by the path of the manifest(s) they replace.
        @filtered = {} of String => {Array(ManifestFile), Array(DataFile)}
        @merged = {} of Array(String) => Array(ManifestFile)
        @file_number = 0
      end

      # Result of `#build`.
      record Built, snapshot : IcebergSnapshot, manifests : Array(ManifestFile), next_row_id : Int64, list_path : String

      # Prepares a commit on top of `meta`.
      def build(meta : IcebergTableMetadata, attempt : Int32, & : IcebergSnapshot? -> Array(ManifestFile)) : Built
        parent = meta.reference(@update.branch).try { |ref| meta.snapshot_by_id(ref.snapshot_id) }
        restart(meta) if @snapshot_id == 0 || @format_version != meta.format_version || meta.snapshot_by_id(@snapshot_id)
        base_added, base_removed = @update.added.size, @update.removed.dup
        begin
          @update.validation.try &.call(meta, parent)
          @update.prepare.try &.call(@update, meta, parent)
          build_from(meta, parent, attempt, yield parent)
        ensure
          if @update.prepare
            @update.reset(base_added, base_removed)
            @added_count = -1
          end
        end
      end

      private def restart(meta : IcebergTableMetadata) : Nil
        @snapshot_id = IcebergTable.next_snapshot_id(meta, @update.timestamp_ms || Time.utc.to_unix_ms)
        @format_version = meta.format_version
        @added_count = -1
        @filtered.clear
        @merged.clear
      end

      private def build_from(meta : IcebergTableMetadata, parent : IcebergSnapshot?, attempt : Int32, parents : Array(ManifestFile)) : Built
        locations = Locations.new(@store, @table_path, meta.location)
        write_added(meta, locations)
        # Lists start with the newest manifest, as those of other implementations do.
        kept, dropped = filter(parents.reverse, meta, locations)
        manifests = kept + @added_manifests
        manifests = if rewrite = @update.rewrite
                      combine(manifests, meta, locations, rewrite)
                    else
                      merge_small(manifests, meta, locations)
                    end

        sequence = meta.format_version > 1 ? meta.last_sequence_number + 1 : 0_i64
        first_row_id = next_row_id = meta.next_row_id
        manifests = manifests.reverse.map do |manifest|
          row_id = manifest.first_row_id
          if meta.format_version > 2 && !manifest.deletes? && row_id.nil?
            row_id = next_row_id
            next_row_id += manifest.added_rows_count + manifest.existing_rows_count
          end
          manifest.assigned(sequence, row_id)
        end

        list_name = "metadata/snap-#{@snapshot_id}-#{attempt}-#{UUID.random}.avro"
        list = ManifestList.new(manifests).to_avro_ocf(
          snapshot_id: @snapshot_id,
          parent_snapshot_id: parent.try(&.snapshot_id),
          sequence_number: sequence,
          format_version: meta.format_version,
          first_row_id: first_row_id,
        )
        write(list_name, list)

        # Clocks of writers differ, but a snapshot must not appear older than its parent.
        timestamp = @update.timestamp_ms || Math.max(Time.utc.to_unix_ms, meta.last_updated_ms)
        snapshot = IcebergSnapshot.new(
          snapshot_id: @snapshot_id,
          parent_snapshot_id: parent.try(&.snapshot_id),
          sequence_number: sequence,
          timestamp_ms: timestamp,
          manifest_list: locations.record(list_name),
          summary: summary(parent, dropped),
          schema_id: meta.current_schema_id,
          first_row_id: meta.format_version > 2 ? first_row_id : nil,
          added_rows: meta.format_version > 2 ? next_row_id - first_row_id : nil,
        )
        Built.new(snapshot, manifests, next_row_id, IcebergTable.resolve_store_path(@table_path, list_name))
      end

      # Files written by this producer that were not deleted.
      getter written

      # Deletes files written by this producer that `built` does not use.
      def clean_up(built : Built?, meta : IcebergTableMetadata) : Nil
        used = Set(String).new
        if built
          locations = Locations.new(@store, @table_path, meta.location)
          used << built.list_path
          built.manifests.each { |manifest| used << locations.resolve(manifest.manifest_path) }
        end
        @written.reject! do |path|
          next false if used.includes?(path)
          IcebergTable.delete_quietly(@store, path)
          true
        end
      rescue Error
        # Older manifests may lie in another store. What is left behind are orphans.
      end

      private def write(name : String, data : Bytes) : Nil
        path = IcebergTable.resolve_store_path(@table_path, name)
        # Names are unique, so that nothing can be replaced. A failed write may leave a file.
        @written << path
        @store.put(path, data)
      end

      private def write_manifests(entries : Array(ManifestEntry), spec : IcebergPartitionSpec, content : Int32, meta : IcebergTableMetadata, locations : Locations) : Array(ManifestFile)
        UuidPartitions.split(entries, spec, meta.all_fields).map { |group| write_manifest(group, spec, content, meta, locations) }
      end

      private def write_manifest(entries : Array(ManifestEntry), spec : IcebergPartitionSpec, content : Int32, meta : IcebergTableMetadata, locations : Locations) : ManifestFile
        name = "metadata/#{@snapshot_id}-#{UUID.random}-m#{@file_number}.avro"
        @file_number += 1
        manifest, avro = ManifestFile.build_avro(
          manifest_path: locations.record(name),
          iceberg_schema: meta.current_schema,
          field_types: meta.all_fields,
          partition_spec: spec,
          sequence_number: meta.format_version > 1 ? ManifestFile.unassigned_sequence : 0_i64,
          snapshot_id: @snapshot_id,
          entries: entries,
          content: content,
          format_version: meta.format_version,
        )
        write(name, avro)
        manifest
      end

      private def spec_of(id : Int32?, meta : IcebergTableMetadata) : IcebergPartitionSpec
        return meta.default_partition_spec unless id
        meta.partition_spec_by_id(id) || raise Error.new("Iceberg table has no partition spec #{id}")
      end

      private def write_added(meta : IcebergTableMetadata, locations : Locations) : Nil
        return if @added_count == @update.added.size
        @added_manifests.clear
        @added_count = @update.added.size
        groups = @update.added.group_by { |file| {file.data? ? 0 : 1, file.partition_spec_id || meta.default_spec_id} }
        types = @update.types
        types = nil if types && types.same_values?(meta.all_fields)
        groups.each do |(content, spec_id), files|
          pinned = content == 0 ? @update.data_sequence_number : nil
          entries = files.map do |file|
            # They were described before the state was read that this commit is based on.
            file = file.described_by(spec_of(spec_id, meta), types, meta.all_fields) if types
            ManifestEntry.new(ManifestEntryStatus::Added, @snapshot_id, file, pinned || ManifestFile.unassigned_sequence, inherits: true, pinned: !pinned.nil?)
          end
          @added_manifests.concat write_manifests(entries, spec_of(spec_id, meta), content, meta, locations)
        end
      end

      # Manifests without the removed files, and the files that were actually removed.
      private def filter(parents : Array(ManifestFile), meta : IcebergTableMetadata, locations : Locations) : {Array(ManifestFile), Array(DataFile)}
        # Manifests without files only record what earlier snapshots removed.
        parents = parents.reject { |m| m.live_files_count == 0 && m.added_snapshot_id != @snapshot_id && m.counted? }
        return {parents, [] of DataFile} if @update.removed.empty?
        removed_data = @update.removed.values.select(&.data?).map(&.file_path).to_set
        dropped = [] of DataFile
        found = Set({String, Int64?}).new
        kept = parents.flat_map do |manifest|
          next [manifest] unless candidate?(manifest, removed_data, meta)
          replacement, files = @filtered[manifest.manifest_path] ||= begin
            entries = @cache.fetch(@store, locations, manifest, meta.all_fields)
            gone = entries.reject(&.status.deleted?).map(&.data_file).select { |file| drop?(file, removed_data) }
            if gone.empty?
              {[manifest], gone}
            else
              keys = gone.map(&.key).to_set
              carried = entries.reject(&.status.deleted?).map do |entry|
                if keys.includes?(entry.data_file.key)
                  entry.carried(ManifestEntryStatus::Deleted, @snapshot_id)
                else
                  entry.carried(ManifestEntryStatus::Existing)
                end
              end
              {write_manifests(carried, spec_of(manifest.partition_spec_id, meta), manifest.content, meta, locations), gone}
            end
          end
          files.each { |file| found << file.key }
          dropped.concat(files)
          files.empty? ? [manifest] : replacement
        end
        if missing = @update.removed.find { |key, _| !found.includes?(key) }
          raise ValidationError.new("Iceberg file #{missing[1].file_path.inspect} was removed concurrently")
        end
        {kept, dropped}
      end

      private def drop?(file : DataFile, removed_data : Set(String)) : Bool
        return true if @update.removed.has_key?(file.key)
        # A deletion vector must not outlive its data file.
        file.deletion_vector? && file.referenced_data_file.try { |target| removed_data.includes?(target) } || false
      end

      # Whether `manifest` may contain a file to remove.
      private def candidate?(manifest : ManifestFile, removed_data : Set(String), meta : IcebergTableMetadata) : Bool
        spec = meta.partition_spec_by_id(manifest.partition_spec_id)
        @update.removed.each_value do |file|
          next if manifest.deletes? && file.data? && meta.format_version < 3
          next if !manifest.deletes? && !file.data?
          if id = file.partition_spec_id
            # This also finds deletion vectors, which use the partition of their data file.
            next if id != manifest.partition_spec_id
            next if spec && !PartitionRange.may_contain?(manifest, spec, meta.all_fields, file.partition)
          end
          return true
        end
        false
      end

      # Combines small manifests, the oldest first, once enough have accumulated.
      private def merge_small(manifests : Array(ManifestFile), meta : IcebergTableMetadata, locations : Locations) : Array(ManifestFile)
        return manifests if manifests.size < 2 || meta.properties[MERGE_ENABLED]? == "false"
        minimum = Math.max(2, meta.properties[MERGE_COUNT]?.try(&.to_i?) || 100)
        return manifests if manifests.size < minimum
        # The newest manifests are left alone until there are enough of them.
        merge(manifests, meta, locations) { |group, newest| newest ? group.size >= minimum : group.size > 1 }
      end

      private def combine(manifests : Array(ManifestFile), meta : IcebergTableMetadata, locations : Locations, choose : ManifestFile -> Bool) : Array(ManifestFile)
        chosen, kept = manifests.partition { |manifest| choose.call(manifest) }
        kept + merge(chosen, meta, locations) { |group, _| group.size > 1 }
      end

      private def merge(manifests : Array(ManifestFile), meta : IcebergTableMetadata, locations : Locations, & : Array(ManifestFile), Bool -> Bool) : Array(ManifestFile)
        target = Math.max(1_i64, meta.properties[TARGET_SIZE]?.try(&.to_i64?) || 8_388_608_i64)
        result = [] of ManifestFile
        groups = manifests.group_by do |m|
          spec = meta.partition_spec_by_id(m.partition_spec_id)
          {m.content, m.partition_spec_id, spec.try { |known| UuidPartitions.signs(m, known, meta.all_fields) }}
        end
        groups.each do |(content, spec_id, _), group|
          spec = meta.partition_spec_by_id(spec_id)
          next result.concat(group) unless spec && spec.supported?
          bins = [] of Array(ManifestFile)
          size = 0_i64
          group.each do |manifest|
            if bins.empty? || size + manifest.manifest_length > target
              bins << [] of ManifestFile
              size = 0_i64
            end
            bins.last << manifest
            size += manifest.manifest_length
          end
          bins.each { |bin| yield(bin, bin.same?(bins.last)) ? result.concat(merged(bin, spec, content, meta, locations)) : result.concat(bin) }
        end
        result
      end

      private def merged(bin : Array(ManifestFile), spec : IcebergPartitionSpec, content : Int32, meta : IcebergTableMetadata, locations : Locations) : Array(ManifestFile)
        return bin if bin.size == 1
        @merged[bin.map(&.manifest_path)] ||= begin
          contents = Concurrently.map(@store, bin) do |manifest|
            manifest.entries.empty? ? @cache.fetch(@store, locations, manifest, meta.all_fields) : manifest.entries
          end
          entries = [] of ManifestEntry
          contents.each_with_index do |list, i|
            own = bin[i].added_snapshot_id == @snapshot_id
            list.each do |entry|
              if own && entry.snapshot_id == @snapshot_id
                entries << entry
              elsif !entry.status.deleted?
                entries << entry.carried(ManifestEntryStatus::Existing)
              end
            end
          end
          write_manifests(entries, spec, content, meta, locations)
        end
      end

      private def summary(parent : IcebergSnapshot?, dropped : Array(DataFile)) : Hash(String, String)
        summary = {"operation" => @update.operation}
        added = @update.added
        count = ->(key : String, number : Int32 | Int64) { summary[key] = number.to_s if number > 0 }

        added_data, added_deletes = added.partition(&.data?)
        gone_data, gone_deletes = dropped.partition(&.data?)
        summary["added-data-files"] = added_data.size.to_s if added_data.size > 0 || @update.operation == "append"
        summary["added-records"] = added_data.sum(0_i64, &.record_count).to_s if added_data.size > 0 || @update.operation == "append"
        count.call("deleted-data-files", gone_data.size)
        count.call("deleted-records", gone_data.sum(0_i64, &.record_count))
        size = ->(files : Array(DataFile)) { files.sum(0_i64) { |f| f.content_size_in_bytes || f.file_size_in_bytes } }
        count.call("added-files-size", size.call(added))
        count.call("removed-files-size", size.call(dropped))
        {"added" => added_deletes, "removed" => gone_deletes}.each do |verb, files|
          count.call("#{verb}-delete-files", files.size)
          positions, equality = files.partition(&.position_deletes?)
          count.call("#{verb}-dvs", positions.count(&.deletion_vector?))
          count.call("#{verb}-position-delete-files", positions.count { |f| !f.deletion_vector? })
          count.call("#{verb}-equality-delete-files", equality.size)
          count.call("#{verb}-position-deletes", positions.sum(0_i64, &.record_count))
          count.call("#{verb}-equality-deletes", equality.sum(0_i64, &.record_count))
        end
        count.call("changed-partition-count", (added + dropped).map { |f| {f.partition_spec_id, f.partition} }.uniq!.size)

        totals = {
          {"total-data-files", "added-data-files", "deleted-data-files"},
          {"total-records", "added-records", "deleted-records"},
          {"total-files-size", "added-files-size", "removed-files-size"},
          {"total-delete-files", "added-delete-files", "removed-delete-files"},
          {"total-position-deletes", "added-position-deletes", "removed-position-deletes"},
          {"total-equality-deletes", "added-equality-deletes", "removed-equality-deletes"},
        }
        totals.each do |(total, plus, minus)|
          # Unknown totals stay unknown.
          previous = parent ? parent.summary[total]?.try(&.to_i64?) : 0_i64
          next unless previous
          summary[total] = Math.max(0_i64, previous + (summary[plus]?.try(&.to_i64) || 0_i64) - (summary[minus]?.try(&.to_i64) || 0_i64)).to_s
        rescue OverflowError
          # The previous total was nonsense.
        end
        summary.merge!(@update.properties)
      end
    end

    # :nodoc:
    # Uses the partition summaries of manifest lists to skip manifests.
    module PartitionRange
      extend self

      # Whether `manifest` may contain a file of `partition`.
      def may_contain?(manifest : ManifestFile, spec : IcebergPartitionSpec, schema : IcebergSchema, partition : Hash(String, String)) : Bool
        summaries = manifest.partitions
        return true unless summaries && summaries.size == spec.fields.size
        spec.fields.each_with_index do |pf, i|
          next unless pf.supported?
          summary = summaries[i]
          raw = partition[pf.name]?
          if raw.nil?
            return false unless summary.contains_null?
            next
          end
          source = schema.field_by_id(pf.source_id)
          type = PartitionSummary.arrow_type(pf, source)
          value = PartitionSummary.parse(raw, pf, type)
          next if value.nil? || (value.is_a?(Float32 | Float64) && value.nan?)
          {summary.lower_bound, summary.upper_bound}.each_with_index do |bytes, upper|
            bound = bytes.try { |b| PartitionSummary.decode(b, pf, source, upper == 1) }.try { |s| PartitionSummary.parse(s, pf, type) }
            next if bound.nil?
            order = Arrow::Predicate.compare_values(value, bound)
            next unless order && (upper == 0 ? order < 0 : order > 0)
            # The order that the writer compared UUIDs in is not known.
            next if source.try(&.type) == "uuid" && Arrow::Predicate.compare_values(Literals.signed(value), Literals.signed(bound)) != order
            return false
          end
        end
        true
      rescue Arrow::CastError | ArgumentError
        true
      end
    end
  end
end
