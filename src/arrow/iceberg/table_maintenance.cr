require "./table_rows"
require "./store_roots"
require "./row_work"

module Arrow
  module Iceberg
    class IcebergTable
      private DAY_MS = 86_400_000_i64

      # Result of `#expire_snapshots`.
      record ExpireResult,
        # Ids of the removed snapshots.
        snapshot_ids : Array(Int64),
        # Names of the removed branches and tags.
        refs : Array(String),
        # Store paths of the deleted files.
        deleted_files : Array(String)

      # Result of `#rewrite_data_files`.
      record RewriteResult,
        # New snapshot, or `nil` if there was nothing to rewrite.
        snapshot : IcebergSnapshot?,
        # Number of replaced data files.
        rewritten_files : Int32,
        # Number of new data files.
        added_files : Int32

      # Removes snapshots older than `older_than` from the table and deletes the files that only
      # they need. Snapshots that branches and tags refer to are kept, as are the last
      # `retain_last` snapshots of every branch.
      #
      # The defaults come from the table properties `history.expire.max-snapshot-age-ms` (5 days),
      # `history.expire.min-snapshots-to-keep` (1), and `history.expire.max-ref-age-ms`, which
      # branches and tags may override. `snapshot_ids` expire regardless of their age.
      # Readers of removed snapshots fail once their files are gone. Files that cannot be
      # deleted, e.g. because the store fails, are left to `#remove_orphan_files`.
      def expire_snapshots(
        older_than : Time? = nil,
        retain_last : Int32? = nil,
        snapshot_ids : Array(Int64)? = nil,
        delete_files : Bool = true,
        max_retries : Int32 = 5,
      ) : ExpireResult
        return privately(&.expire_snapshots(older_than, retain_last, snapshot_ids, delete_files, max_retries)) unless private_copy?
        raise ArgumentError.new("retain_last must be positive") if retain_last && retain_last < 1
        result = nil
        before = nil
        commit_change(max_retries) do
          require_garbage_collection!
          before = @metadata
          now = Time.utc.to_unix_ms
          refs, kept = retained(now, older_than.try(&.to_unix_ms), retain_last, only_ids: !snapshot_ids.nil? && older_than.nil? && retain_last.nil?)
          if snapshot_ids
            heads = refs.map { |_, ref| ref.snapshot_id }
            snapshot_ids.each do |id|
              raise Error.new("Cannot expire Iceberg snapshot #{id}: a branch or tag refers to it") if heads.includes?(id)
              kept.delete(id)
            end
          end
          gone = @metadata.snapshots.reject { |snapshot| kept.includes?(snapshot.snapshot_id) }
          gone_refs = @metadata.references.keys.reject { |name| refs.has_key?(name) }
          result = ExpireResult.new(gone.map(&.snapshot_id), gone_refs, [] of String)
          next @metadata if gone.empty? && gone_refs.empty?
          commit_next(
            snapshots: @metadata.snapshots.select { |snapshot| kept.includes?(snapshot.snapshot_id) },
            refs: @metadata.refs.reject(gone_refs),
          )
        end
        result = result.not_nil!
        if delete_files && !result.snapshot_ids.empty?
          result = result.copy_with(deleted_files: delete_unreachable(before.not_nil!))
        end
        result
      end

      # Deletes files below the table's path, except those of other tables there, that no
      # snapshot or metadata file refers to, and
      # that are older than `older_than`, by default three days. They are left behind by writers
      # that crashed. Files of commits that are still running look the same, so that
      # `older_than` has to be longer than any commit takes. Returns their store paths; with
      # `dry_run`, nothing is deleted.
      def remove_orphan_files(older_than : Time = 3.days.ago, dry_run : Bool = false) : Array(String)
        return privately(&.remove_orphan_files(older_than, dry_run)) unless private_copy?
        refresh(force: true)
        require_garbage_collection!
        before = current_metadata_path
        listed = StoreRoots.files_below(@store, @table_path)
        # What is committed after the listing only refers to files that are too new to delete,
        # or that the state read here refers to as well.
        refresh(force: true)
        used = with_newest do
          require_all_snapshots!
          reachable_files(@metadata, deleted_too: true)
        end
        used << IcebergTable.version_hint_path(@table_path)
        current = current_metadata_path
        raise Error.new("Cannot tell which files Iceberg table #{@table_path.inspect} uses: it was not committed yet") unless current
        used << current
        used.concat(@metadata.metadata_log.map { |path| resolve_path(path) })
        # Our catalog gives versions that belong to a transaction a second name.
        (@metadata.metadata_log + [current]).each do |path|
          version = IcebergTable.extract_metadata_version(path)
          {false, true}.each { |compressed| used << IcebergTable.metadata_file_path(@table_path, version, compressed) }
        end
        # Stores may list a file under another name than the one it is used by.
        used = used.map { |path| StoreRoots.canonical(@store, path) }.to_set
        # Others may have committed since the listing.
        known = {before, current}.map { |path| path.try { |name| StoreRoots.canonical(@store, name) } }
        unless listed.any? { |path| known.includes?(StoreRoots.canonical(@store, path)) }
          raise Error.new("Cannot tell which files Iceberg table #{@table_path.inspect} uses: its store does not list #{current.inspect}")
        end
        others = other_tables(listed)
        within = "#{StoreRoots.canonical(@store, @table_path)}/"
        shared = inside_table?(within)
        listed = listed.reject do |path|
          name = StoreRoots.canonical(@store, path)
          others.any? { |root| name.starts_with?(root) } || shared && !name.lchop(within).starts_with?(/(?:data|metadata)\//)
        end
        orphans = listed.reject { |path| used.includes?(StoreRoots.canonical(@store, path)) || newer_metadata?(path) }
        orphans = orphans.select do |path|
          @store.head(path).last_modified.try { |time| time < older_than } || false
        rescue ::ObjectStore::NotFoundError
          false
        end
        delete_all(orphans) unless dry_run
        orphans
      end

      # Runs the block, which reads what the snapshots of the table refer to, again if others
      # expired some of them meanwhile.
      private def with_newest(& : -> T) : T forall T
        attempt = 0
        loop do
          attempt += 1
          return yield
        rescue ex : NotFoundError
          seen = state_id
          refresh(force: true)
          raise ex if attempt == 10 || state_id == seen
        end
      end

      private def current_metadata_path : String?
        @source ? @source.try(&.metadata_location).try { |path| resolve_path(path) } : @metadata_path
      end

      # Directories of tables and views below that of this table, which `files` are in.
      private def other_tables(files : Array(String)) : Set(String)
        own = "#{StoreRoots.canonical(@store, @table_path)}/"
        files.compact_map { |path|
          next unless path.ends_with?(".metadata.json") || path.ends_with?(".metadata.json.gz")
          root = StoreRoots.canonical(@store, path)[/\A(.*\/)metadata\/[^\/]+\z/, 1]?
          root if root && root != own && root.starts_with?(own)
        }.to_set
      end

      # Whether the directory `own` is one where another table can have files, such as `data/`
      # of a table that is called like that and lies in a directory with others.
      private def inside_table?(own : String) : Bool
        steps = own.split('/', remove_empty: true)
        steps.each_with_index.any? do |step, index|
          next false unless step.in?("data", "metadata")
          directory = (steps[0, index] << "metadata/").join('/')
          StoreRoots.files_below(@store, @table_path.starts_with?('/') ? "/#{directory}" : directory).any? do |path|
            name = StoreRoots.canonical(@store, path)
            name.ends_with?(/\.metadata\.json(?:\.gz)?/) && name.rpartition('/')[0] == directory.rstrip('/')
          end
        end
      end

      # Combines small data files, applies delete files, and moves rows to the current partition
      # spec and sort order. Reading becomes faster while the rows stay the same.
      #
      # A partition is rewritten if it has at least `min_input_files` data files that are smaller
      # than three quarters or larger than 1.8 times of `target_size`, by default the property
      # `write.target-file-size-bytes` (512 MB). Files with at least `delete_file_threshold`
      # applicable delete files are always rewritten. `rewrite_all` includes all other files.
      # Only files that may hold rows matching `predicate` are considered.
      def rewrite_data_files(
        predicate : Arrow::Predicate? = nil,
        target_size : Int64? = nil,
        min_input_files : Int32 = 5,
        delete_file_threshold : Int32 = 1,
        rewrite_all : Bool = false,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
        branch : String = "main",
      ) : RewriteResult
        return privately(&.rewrite_data_files(predicate, target_size, min_input_files, delete_file_threshold, rewrite_all, pool, options, max_retries, branch)) unless private_copy?
        repeatedly(max_retries) do
          nothing = RewriteResult.new(nil, 0, 0)
          next nothing unless base = head_of(branch)
          filter = predicate.try { |pred| RowFilter.new(pred, @metadata.current_schema) }
          target = target_size || @metadata.properties["write.target-file-size-bytes"]?.try(&.to_i64?) || 536_870_912_i64
          raise ArgumentError.new("The target size must be positive") if target <= 0
          work = RowWork.new(self, base, pool, options)
          update = SnapshotUpdate.new("replace", branch)
          replaced = [] of DataFile
          begin
            work.candidates(filter).group_by { |file| {file.partition_spec_id, file.partition} }.each_value do |group|
              files = to_rewrite(group, work.change.index, target, min_input_files, delete_file_threshold, rewrite_all)
              next if files.empty?
              replaced.concat(files)
              work.compact(files, target)
            end
            next nothing if replaced.empty?
            work.change.replace(update, replaced)
            update.remove(work.change.index.only_for(replaced, work.change.data))
            update.add(work.writer.files)
            # Equality deletes that are added concurrently still have to apply to the rows.
            update.data_sequence_number = base.sequence_number if @metadata.format_version > 1
            work.change.guard(update, ignore_equality: true)
          rescue ex
            work.abandon
            raise ex
          end
          snapshot = commit_update(update, max_retries, work.writers, current: true)
          RewriteResult.new(snapshot, replaced.size, work.writer.files.size)
        end
      end

      # Combines manifests, so that planning a scan reads fewer files. Returns `nil` if there is
      # at most one manifest per partition spec and kind already.
      def rewrite_manifests(max_retries : Int32 = 5, branch : String = "main") : IcebergSnapshot?
        return privately(&.rewrite_manifests(max_retries, branch)) unless private_copy?
        refresh(force: true)
        head = head_of(branch) || return
        manifests = manifests_of(head)
        live = manifests.reject { |m| m.counted? && m.live_files_count == 0 }
        return if live.size == manifests.size && manifest_groups(live).all? { |group| group.size == 1 }
        update = SnapshotUpdate.new("replace", branch)
        update.rewrite = ->(_manifest : ManifestFile) { true }
        snapshot = commit_update(update, max_retries, current: true)
        snapshot
      end

      # Manifests that may be combined.
      private def manifest_groups(manifests : Array(ManifestFile)) : Array(Array(ManifestFile))
        types = @metadata.all_fields
        manifests.group_by do |m|
          spec = @metadata.partition_spec_by_id(m.partition_spec_id)
          {m.content, m.partition_spec_id, spec.try { |known| UuidPartitions.signs(m, known, types) }}
        end.values
      end

      # :nodoc:
      # Deletes the files at the store paths `paths` as far as possible.
      def delete_files_at(paths : Array(String)) : Nil
        delete_all(paths)
      end

      # Files of a partition that should be rewritten.
      private def to_rewrite(group : Array(DataFile), index : DeleteIndex, target : Int64, minimum : Int32, delete_threshold : Int32, all : Bool) : Array(DataFile)
        return group if all
        with_deletes = group.select { |file| index.applicable(file).size >= Math.max(1, delete_threshold) }
        unfit = group.select { |file| file.file_size_in_bytes < target // 4 * 3 || file.file_size_in_bytes > target / 5 * 9 }
        unfit = [] of DataFile if unfit.size < minimum || (unfit.size == 1 && unfit[0].file_size_in_bytes <= target)
        stale = group.reject { |file| file.partition_spec_id == @metadata.default_spec_id }
        chosen = (with_deletes + unfit).to_set
        # Files of another spec are moved along with the others.
        chosen.concat(stale) unless chosen.empty?
        group.select { |file| chosen.includes?(file) }
      end

      # Branches and tags that did not expire, and the ids of all snapshots to keep.
      private def retained(now : Int64, older_than : Int64?, retain_last : Int32?, only_ids : Bool) : {Hash(String, SnapshotRef), Set(Int64)}
        properties = @metadata.properties
        return {@metadata.references, @metadata.snapshots.map(&.snapshot_id).to_set} if only_ids
        default_age = properties["history.expire.max-snapshot-age-ms"]?.try(&.to_i64?) || 5 * DAY_MS
        default_count = retain_last || properties["history.expire.min-snapshots-to-keep"]?.try(&.to_i?) || 1
        default_ref_age = properties["history.expire.max-ref-age-ms"]?.try(&.to_i64?) || Int64::MAX
        cutoff = older_than || now - default_age

        refs = @metadata.references.select do |name, ref|
          snapshot = @metadata.snapshot_by_id(ref.snapshot_id)
          name == "main" || (snapshot && now - snapshot.timestamp_ms <= (ref.max_ref_age_ms || default_ref_age))
        end
        kept = Set(Int64).new
        reached = Set(Int64).new
        refs.each_value do |ref|
          kept << ref.snapshot_id
          reached << ref.snapshot_id
          next if ref.tag?
          minimum = ref.min_snapshots_to_keep || default_count
          oldest = ref.max_snapshot_age_ms.try { |age| now - age } || cutoff
          @metadata.ancestors(ref.snapshot_id).each_with_index do |snapshot, i|
            reached << snapshot.snapshot_id
            # Everything behind the first expired snapshot expires as well.
            break unless i < minimum || snapshot.timestamp_ms >= oldest
            kept << snapshot.snapshot_id
          end
          @metadata.ancestors(ref.snapshot_id).each { |snapshot| reached << snapshot.snapshot_id }
        end
        # Snapshots of no branch, such as staged ones, only have an age.
        @metadata.snapshots.each { |s| kept << s.snapshot_id if s.timestamp_ms >= cutoff && !reached.includes?(s.snapshot_id) }
        {refs, kept}
      end

      # Snapshots may be missing in the metadata, also in what a catalog answers to a commit.
      private def require_all_snapshots! : Nil
        known = @metadata.snapshots.map(&.snapshot_id).to_set
        if lost = @metadata.references.find { |_, ref| !known.includes?(ref.snapshot_id) }
          raise Error.new("Cannot tell which files Iceberg table #{@table_path.inspect} uses: #{lost[0].inspect} refers to the unknown snapshot #{lost[1].snapshot_id}")
        end
      end

      private def require_garbage_collection! : Nil
        require_all_snapshots!
        return unless @metadata.properties["gc.enabled"]? == "false"
        raise Error.new("Cannot delete files of Iceberg table #{@table_path.inspect}: its property gc.enabled is false, as others may use its files")
      end

      # Deletes the files that `before` refers to and the current metadata does not.
      protected def delete_unreachable(before : IcebergTableMetadata) : Array(String)
        paths = with_newest { unreachable_files(before) }
        delete_all(paths) unless @source.try(&.delete_later(before))
        paths
      rescue
        # The snapshots are expired already, whatever is wrong with the files.
        [] of String
      end

      private def unreachable_files(before : IcebergTableMetadata) : Array(String)
        require_all_snapshots!
        kept_ids = @metadata.snapshots.map(&.snapshot_id).to_set
        kept_manifests = @metadata.snapshots.flat_map { |s| manifests_of(s).map(&.manifest_path) }.to_set
        gone = before.snapshots.reject { |s| kept_ids.includes?(s.snapshot_id) }
        lists = {gone, @metadata.snapshots}.map(&.reject(&.manifest_list.empty?).map { |s| resolve_path(s.manifest_list) })
        lists = lists[0] - lists[1]
        statistics = statistics_files(before) - statistics_files(@metadata)
        # Expired manifests may be missing after an earlier attempt was interrupted.
        manifests = gone.flat_map do |s|
          manifests_of(s)
        rescue NotFoundError
          [] of ManifestFile
        end
        manifests = manifests.uniq(&.manifest_path).reject { |m| kept_manifests.includes?(m.manifest_path) }
        candidates = manifests.flat_map do |manifest|
          entries_of(manifest).map { |entry| resolve_path(entry.data_file.file_path) }
        rescue NotFoundError
          [] of String
        end
        unless candidates.empty?
          used = reachable_files(@metadata, deleted_too: false)
          candidates = candidates.uniq.reject { |path| used.includes?(path) }
        end
        # Data goes first: the manifests are needed to find it if this gets interrupted.
        candidates + statistics + manifests.map { |m| resolve_path(m.manifest_path) } + lists
      end

      # Store paths of the files that the snapshots of `meta` refer to. Entries for deleted
      # files count if `deleted_too`.
      private def reachable_files(meta : IcebergTableMetadata, deleted_too : Bool) : Set(String)
        used = statistics_files(meta).to_set
        seen = Set(String).new
        manifests = [] of ManifestFile
        meta.snapshots.each do |snapshot|
          used << resolve_path(snapshot.manifest_list) unless snapshot.manifest_list.empty?
          manifests_of(snapshot).each { |manifest| manifests << manifest if seen.add?(manifest.manifest_path) }
        end
        Concurrently.map(@store, manifests) { |manifest| entries_of(manifest) }.each_with_index do |entries, i|
          used << resolve_path(manifests[i].manifest_path)
          entries.each { |entry| used << resolve_path(entry.data_file.file_path) if deleted_too || !entry.status.deleted? }
        end
        used
      end

      private def entries_of(manifest : ManifestFile) : Array(ManifestEntry)
        @cache.manifests.fetch(@store, locations, manifest, @metadata.all_fields)
      end

      private def statistics_files(meta : IcebergTableMetadata) : Array(String)
        {"statistics", "partition-statistics"}.flat_map do |key|
          entries = meta.extra[key]?.try(&.as_a?) || [] of JSON::Any
          entries.compact_map { |entry| entry["statistics-path"]?.try(&.as_s?).try { |path| resolve_path(path) } }
        end
      end

      # Whether `path` is a metadata file of a version that was committed in the meantime.
      private def newer_metadata?(path : String) : Bool
        return false unless IcebergTable.versioned_metadata?(path)
        IcebergTable.extract_metadata_version(path) >= @metadata.metadata_version
      end

      # Files that cannot be deleted become orphans.
      private def delete_all(paths : Array(String)) : Nil
        Concurrently.map(@store, paths) { |path| IcebergTable.delete_quietly(@store, path) }
      end
    end
  end
end
