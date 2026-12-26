require "./table_commit"

module Arrow
  module Iceberg
    class IcebergTable
      # Creates the branch `name` at `snapshot_id`, by default at the current snapshot.
      #
      # ```
      # table.create_branch("audit")
      # table.append([batch], pool: pool, branch: "audit")
      # table.fast_forward("main", "audit")
      # ```
      #
      # The other arguments limit what `#expire_snapshots` keeps, instead of table properties.
      def create_branch(
        name : String,
        snapshot_id : Int64? = nil,
        min_snapshots_to_keep : Int32? = nil,
        max_snapshot_age_ms : Int64? = nil,
        max_ref_age_ms : Int64? = nil,
        replace : Bool = false,
        max_retries : Int32 = 5,
      ) : SnapshotRef
        return privately(&.create_branch(name, snapshot_id, min_snapshots_to_keep, max_snapshot_age_ms, max_ref_age_ms, replace, max_retries)) unless private_copy?
        create_ref(name, snapshot_id, replace, max_retries) { |id| SnapshotRef.new(id, "branch", min_snapshots_to_keep, max_snapshot_age_ms, max_ref_age_ms) }
      end

      # Creates the tag `name` for `snapshot_id`, by default for the current snapshot.
      def create_tag(name : String, snapshot_id : Int64? = nil, max_ref_age_ms : Int64? = nil, replace : Bool = false, max_retries : Int32 = 5) : SnapshotRef
        return privately(&.create_tag(name, snapshot_id, max_ref_age_ms, replace, max_retries)) unless private_copy?
        create_ref(name, snapshot_id, replace, max_retries) { |id| SnapshotRef.new(id, "tag", max_ref_age_ms: max_ref_age_ms) }
      end

      # Removes the branch or tag `name`. Its snapshots stay until they expire.
      def remove_ref(name : String, max_retries : Int32 = 5) : Nil
        return privately(&.remove_ref(name, max_retries)) unless private_copy?
        raise Error.new("Cannot remove the main branch of an Iceberg table") if name == "main"
        commit_change(max_retries) do
          reference!(name)
          commit_next(refs: @metadata.refs.reject(name))
        end
        nil
      end

      # Moves the branch `name` to the head of the branch or tag `target`, which has to be a
      # descendant.
      def fast_forward(name : String, target : String, max_retries : Int32 = 5) : IcebergSnapshot
        return privately(&.fast_forward(name, target, max_retries)) unless private_copy?
        commit_change(max_retries) do
          id = reference!(target).snapshot_id
          from = @metadata.reference(name)
          raise Error.new("Cannot move #{name.inspect}: it is a tag of the Iceberg table") if from.try(&.tag?)
          reference!(name) if from.nil? && name != "main"
          if from && @metadata.ancestors(id).none? { |snapshot| snapshot.snapshot_id == from.snapshot_id }
            raise Error.new("Cannot fast-forward #{name.inspect} to #{target.inspect}: it has snapshots that #{target.inspect} lacks")
          end
          next @metadata if from && from.snapshot_id == id
          move_branch(name, id)
        end
        head_of(name).not_nil!
      end

      # Makes `snapshot_id`, an ancestor of the current snapshot, current again. Newer snapshots
      # stay in the table until they expire.
      def rollback_to(snapshot_id : Int64, branch : String = "main", max_retries : Int32 = 5) : IcebergSnapshot
        return privately(&.rollback_to(snapshot_id, branch, max_retries)) unless private_copy?
        commit_change(max_retries) do
          snapshot!(snapshot_id)
          head = head_of(branch)
          if @metadata.ancestors(head.try(&.snapshot_id)).none? { |snapshot| snapshot.snapshot_id == snapshot_id }
            raise Error.new("Cannot roll back to Iceberg snapshot #{snapshot_id}: it is not an ancestor of #{branch.inspect}")
          end
          next @metadata if head && head.snapshot_id == snapshot_id
          move_branch(branch, snapshot_id)
        end
        head_of(branch).not_nil!
      end

      # Makes the last snapshot that was current before `timestamp_ms` current again.
      def rollback_to_time(timestamp_ms : Int64, max_retries : Int32 = 5) : IcebergSnapshot
        return privately(&.rollback_to_time(timestamp_ms, max_retries)) unless private_copy?
        refresh(force: true)
        found = @metadata.ancestors(@metadata.current_snapshot_id).find { |snapshot| snapshot.timestamp_ms < timestamp_ms }
        found || raise NotFoundError.new("Iceberg table #{@table_path.inspect} has no snapshot before #{timestamp_ms}", status_code: 404)
        rollback_to(found.snapshot_id, max_retries: max_retries)
      end

      # Makes any snapshot of the table current.
      def set_current_snapshot(snapshot_id : Int64, branch : String = "main", max_retries : Int32 = 5) : IcebergSnapshot
        return privately(&.set_current_snapshot(snapshot_id, branch, max_retries)) unless private_copy?
        commit_change(max_retries) do
          snapshot!(snapshot_id)
          check_branch(branch)
          next @metadata if @metadata.reference(branch).try(&.snapshot_id) == snapshot_id
          move_branch(branch, snapshot_id)
        end
        head_of(branch).not_nil!
      end

      # Applies the changes of the snapshot `snapshot_id`, which may be staged or belong to
      # another branch, to `branch`. If it was based on the head of the branch, the branch
      # moves to it, and otherwise a new snapshot is created. A snapshot is applied once, and so
      # is each `wap.id` of a snapshot summary.
      def cherry_pick(snapshot_id : Int64, branch : String = "main", max_retries : Int32 = 5) : IcebergSnapshot
        return privately(&.cherry_pick(snapshot_id, branch, max_retries)) unless private_copy?
        refresh(force: true)
        picked = snapshot!(snapshot_id)
        head = head_of(branch)
        check_unpublished(picked, @metadata, head, branch)
        if picked.parent_snapshot_id == head.try(&.snapshot_id)
          begin
            commit_change(0) do
              raise ConflictError.new("The branch moved") unless head_of(branch).try(&.snapshot_id) == head.try(&.snapshot_id)
              move_branch(branch, snapshot_id)
            end
            return head_of(branch).not_nil!
          rescue ConflictError
            refresh_for_commit(1)
          end
        end

        added, removed = changes_of(picked)
        if added.any? { |file| !file.data? } || removed.any? { |file| !file.data? }
          raise Error.new("Cannot cherry-pick Iceberg snapshot #{snapshot_id}: its delete files only apply to its own state")
        end
        update = SnapshotUpdate.new(picked.operation || "append", branch)
        update.add(added)
        unless removed.empty?
          # Deletes that were added to the replaced files since must not get lost.
          base = picked.parent_snapshot_id.try { |id| @metadata.snapshot_by_id(id) } || raise Error.new("Cannot cherry-pick Iceberg snapshot #{snapshot_id}: its parent expired")
          change = RowChange.new(self, @metadata, base, file_reader, Arrow::MemoryPool.default)
          change.replace(update, removed)
          change.guard(update)
        end
        unchanged = update.validation
        update.properties["source-snapshot-id"] = snapshot_id.to_s
        picked.summary["wap.id"]?.try { |id| update.properties["published-wap-id"] = id }
        update.validation = ->(meta : IcebergTableMetadata, parent : IcebergSnapshot?) do
          check_unpublished(picked, meta, parent, branch)
          unchanged.try &.call(meta, parent)
          nil
        end
        commit_update(update, max_retries)
      end

      # Raises if the history of `head` has the changes of `picked` already.
      private def check_unpublished(picked : IcebergSnapshot, meta : IcebergTableMetadata, head : IcebergSnapshot?, branch : String) : Nil
        wap_id = picked.summary["wap.id"]?
        meta.ancestors(head.try(&.snapshot_id)).each do |snapshot|
          if snapshot.snapshot_id == picked.snapshot_id || snapshot.summary["source-snapshot-id"]? == picked.snapshot_id.to_s
            raise Error.new("Iceberg snapshot #{picked.snapshot_id} is already part of #{branch.inspect}")
          end
          if wap_id && (snapshot.summary["wap.id"]? == wap_id || snapshot.summary["published-wap-id"]? == wap_id)
            raise Error.new("Iceberg snapshots with the id #{wap_id.inspect} were already published to #{branch.inspect}")
          end
        end
      end

      # Files that `snapshot` added to and removed from its parent.
      private def changes_of(snapshot : IcebergSnapshot) : {Array(DataFile), Array(DataFile)}
        added = [] of DataFile
        removed = [] of DataFile
        locations = self.locations
        manifests_of(snapshot).each do |manifest|
          next unless manifest.added_snapshot_id == snapshot.snapshot_id
          @cache.manifests.fetch(@store, locations, manifest, @metadata.all_fields).each do |entry|
            next unless entry.snapshot_id == snapshot.snapshot_id
            added << entry.data_file if entry.status.added?
            removed << entry.data_file if entry.status.deleted?
          end
        end
        {added, removed}
      end

      private def create_ref(name : String, snapshot_id : Int64?, replace : Bool, max_retries : Int32, & : Int64 -> SnapshotRef) : SnapshotRef
        raise ArgumentError.new("Iceberg references need a name") if name.empty?
        created = nil
        commit_change(max_retries) do
          id = snapshot_id || @metadata.current_snapshot_id || raise Error.new("Iceberg table #{@table_path.inspect} has no snapshots to refer to")
          snapshot!(id)
          existing = @metadata.reference(name)
          raise AlreadyExistsError.new("Iceberg reference #{name.inspect} already exists", status_code: 409) if existing && !replace
          ref = created = yield id
          raise Error.new("The main reference of an Iceberg table has to be a branch") if name == "main" && ref.tag?
          commit_next(refs: @metadata.refs.merge({name => ref.to_json_any}), current_snapshot_id: name == "main" ? id : @metadata.current_snapshot_id)
        end
        created.not_nil!
      end

      private def move_branch(name : String, snapshot_id : Int64) : IcebergTableMetadata
        return commit_next(current_snapshot_id: snapshot_id) if name == "main"
        commit_next(refs: @metadata.refs.merge({name => @metadata.reference(name).not_nil!.at(snapshot_id).to_json_any}))
      end

      private def reference!(name : String) : SnapshotRef
        @metadata.reference(name) || raise NotFoundError.new("Iceberg table #{@table_path.inspect} has no branch or tag #{name.inspect}", status_code: 404)
      end

      private def snapshot!(id : Int64) : IcebergSnapshot
        @metadata.snapshot_by_id(id) || raise NotFoundError.new("Iceberg table #{@table_path.inspect} has no snapshot #{id}", status_code: 404)
      end
    end
  end
end
