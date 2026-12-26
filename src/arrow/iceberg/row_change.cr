require "./commit"
require "./deletes"
require "./delete_writer"
require "./row_filter"

module Arrow
  module Iceberg
    # How deleted and updated rows are stored.
    enum WriteMode
      # Files with affected rows are replaced, which keeps reads fast.
      CopyOnWrite
      # Affected rows are recorded in delete files, which keeps writes fast.
      MergeOnRead

      # Mode that the properties of `meta` choose for `operation`, e.g. `"delete"`.
      def self.of(meta : IcebergTableMetadata, operation : String) : WriteMode
        # Format version 1 has no delete files.
        return CopyOnWrite if meta.format_version == 1
        name = meta.properties["write.#{operation}.mode"]? || return CopyOnWrite
        parse?(name) || raise Error.new("Invalid Iceberg write mode #{name.inspect}")
      end
    end

    # Which concurrent commits an operation on rows tolerates.
    enum IsolationLevel
      # The result is as if operations ran one after the other. An operation is repeated when
      # rows it might affect were added concurrently.
      Serializable
      # Rows that are added while an operation runs are left alone.
      Snapshot

      # Level that the properties of `meta` choose for `operation`, e.g. `"delete"`.
      def self.of(meta : IcebergTableMetadata, operation : String) : IsolationLevel
        name = meta.properties["write.#{operation}.isolation-level"]? || return Serializable
        parse?(name) || raise Error.new("Invalid Iceberg isolation level #{name.inspect}")
      end
    end

    # :nodoc:
    # Change of rows of the files in a snapshot, and the conditions under which it is still
    # valid on top of later snapshots.
    class RowChange
      # Data files of the snapshot this change is based on.
      getter data : Array(DataFile)

      # Rows deleted before this change.
      getter index : DeleteIndex

      @deletes : Array(DataFile)
      @copied = false

      def initialize(@table : IcebergTable, @meta : IcebergTableMetadata, @base : IcebergSnapshot?, @reader : FileReader, @pool : Arrow::MemoryPool)
        @data, @deletes = @base.try { |snapshot| @table.load_files_for_snapshot(snapshot) } || {[] of DataFile, [] of DataFile}
        @index = DeleteIndex.new(@reader, @deletes, @meta, @pool)
        @targets = [] of DataFile
        @relied = [] of DataFile
      end

      # Remembers that the change is only right as long as the rows of `file` stay, although
      # it leaves them alone.
      def rely_on(file : DataFile) : Nil
        @relied << file
      end

      # Removes `files` completely, including rows that others add deletes for.
      def drop(update : SnapshotUpdate, files : Array(DataFile)) : Nil
        update.remove(files)
        @targets.concat(files)
      end

      # Removes `files` whose remaining rows are stored elsewhere.
      def replace(update : SnapshotUpdate, files : Array(DataFile)) : Nil
        drop(update, files)
        @copied = true unless files.empty?
      end

      # Deletes the live `rows` of files. With `copied`, they are also stored elsewhere.
      def delete_rows(update : SnapshotUpdate, rows : Hash(DataFile, Array(Int64)), writer : DeleteWriter, copied : Bool = false) : Nil
        @targets.concat(rows.keys)
        @copied ||= copied
        if @meta.format_version < 3
          update.add(writer.write(rows.to_a))
          return
        end
        # A data file has at most one deletion vector, which includes all earlier position deletes.
        merged = rows.map do |file, positions|
          earlier = @index.positional_rows(file)
          update.remove(@index.superseded(file))
          {file, earlier ? (earlier + positions).uniq!.sort! : positions}
        end
        update.add(writer.write(merged))
        @copied = true
      end

      # Makes `update` fail if commits after the base conflict with it. `filter` finds the
      # added rows that the change would have affected; without it, all added rows are.
      # Added equality deletes can be ignored if they still apply to the rows that were moved.
      def guard(update : SnapshotUpdate, isolation : IsolationLevel = IsolationLevel::Snapshot, filter : RowFilter? = nil, ignore_equality : Bool = false) : Nil
        update.validation = ->(meta : IcebergTableMetadata, parent : IcebergSnapshot?) do
          unless meta.format_version == @meta.format_version
            # Each version has its own kind of delete files.
            raise ValidationError.new("The format version of the Iceberg table was changed concurrently")
          end
          check(meta, parent, isolation, filter, ignore_equality) unless parent.try(&.snapshot_id) == @base.try(&.snapshot_id)
          nil
        end
      end

      private def check(meta : IcebergTableMetadata, parent : IcebergSnapshot?, isolation : IsolationLevel, filter : RowFilter?, ignore_equality : Bool) : Nil
        base = @base.try(&.snapshot_id)
        if base && meta.ancestors(parent.try(&.snapshot_id)).none? { |snapshot| snapshot.snapshot_id == base }
          raise ValidationError.new("The branch of the Iceberg table was moved concurrently")
        end
        data, deletes = parent.try { |snapshot| @table.load_files_for_snapshot(snapshot) } || {[] of DataFile, [] of DataFile}
        live = data.map(&.key).to_set
        if gone = @targets.find { |file| !live.includes?(file.key) }
          raise ValidationError.new("Iceberg data file #{gone.file_path.inspect} was removed concurrently")
        end
        relied = isolation.serializable? ? @relied : [] of DataFile
        if gone = relied.find { |file| !live.includes?(file.key) }
          raise ValidationError.new("Iceberg data file #{gone.file_path.inspect}, which holds matching rows, was removed concurrently")
        end
        unless relied.empty?
          index = DeleteIndex.new(@reader, difference(deletes, @deletes), meta, @pool)
          if hit = relied.find { |file| !index.applicable(file).empty? }
            raise ValidationError.new("Rows of Iceberg data file #{hit.file_path.inspect} were deleted concurrently")
          end
        end
        if @copied
          added_deletes = difference(deletes, @deletes)
          added_deletes.reject! { |file| file.equality_deletes? && follows?(file, meta) } if ignore_equality
          changed = added_deletes + difference(@deletes, deletes)
          index = DeleteIndex.new(@reader, changed, meta, @pool)
          if hit = @targets.find { |file| !index.applicable(file).empty? }
            raise ValidationError.new("Rows of Iceberg data file #{hit.file_path.inspect} were deleted concurrently")
          end
        end
        return if isolation.snapshot?
        schema = meta.current_schema
        added = difference(data, @data).find do |file|
          spec = file.partition_spec_id.try { |id| meta.partition_spec_by_id(id) } || meta.default_partition_spec
          filter.nil? || !filter.excludes?(file, schema, spec)
        end
        return unless added
        raise ValidationError.new("Iceberg data file #{added.file_path.inspect}, which may hold affected rows, was added concurrently")
      end

      # Whether the equality deletes `file` still apply to rows that moved to new files, which
      # have the default spec.
      private def follows?(file : DataFile, meta : IcebergTableMetadata) : Bool
        id = file.partition_spec_id || meta.default_spec_id
        id == @meta.default_spec_id || meta.partition_spec_by_id(id).try(&.fields.all?(&.transform.== "void")) == true
      end

      private def difference(files : Array(DataFile), others : Array(DataFile)) : Array(DataFile)
        known = others.map(&.key).to_set
        files.reject { |file| known.includes?(file.key) }
      end
    end
  end
end
