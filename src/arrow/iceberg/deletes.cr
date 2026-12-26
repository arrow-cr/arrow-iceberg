require "arrow-array"
require "arrow-dataset"
require "./errors"
require "./manifest"
require "./file_schema"
require "./puffin"
require "./nested"
require "./commit"

module Arrow
  module Iceberg
    # :nodoc:
    # Row positions deleted from data files by the position deletes, deletion vectors, and
    # equality deletes of a snapshot, honouring sequence numbers and partitions. Delete files
    # are read when a data file they may apply to is.
    class DeleteIndex
      # Field that holds the path of a data file in position delete files.
      PATH_FIELD = 2_147_483_546

      # Columns of position delete files with their reserved field ids.
      POSITION_DELETE_SCHEMA = IcebergSchema.new(0, [
        IcebergField.new(PATH_FIELD, "file_path", true, "string"),
        IcebergField.new(2_147_483_545, "pos", true, "long"),
      ])

      private alias Key = Array(ScalarValue)
      # Partition a delete file is limited to; `nil` if it applies to all partitions.
      private alias Scope = {Int32, Hash(String, String)}?

      # Equality deletes on the same columns and partition, with the newest delete per key.
      private class EqualityGroup
        getter fields : Array(IcebergField)
        getter files = [] of DataFile
        getter newest = 0_i64
        # Set once the files have been read.
        property keys : Hash(Key, Int64)?

        def initialize(@fields : Array(IcebergField))
        end

        def add(file : DataFile, sequence : Int64) : Nil
          @files << file
          @newest = Math.max(@newest, sequence)
        end
      end

      # Sequence numbers of files that do not come from a manifest, e.g. of a scan plan
      # built by hand: every delete applies to them.
      private UNKNOWN_DATA   = -1_i64
      private UNKNOWN_DELETE = Int64::MAX

      # Position delete files that only apply to one data file, by its path.
      @targeted = Hash(String, Array(DataFile)).new
      # Other position delete files.
      @scoped = Hash(Scope, Array(DataFile)).new
      # Newest deletion vector by data file.
      @vectors = Hash(String, DataFile).new
      @equality = Hash({Array(Int32), Scope}, EqualityGroup).new
      # Equality delete files that catalogs assigned to data files, by their key.
      @single = Hash({String, Int64?}, EqualityGroup).new
      # Contents of position delete files that were read.
      @loaded = Hash(String, Hash(String, Array(Int64))).new

      # Indexes the delete files `files`. If `targets` are given, contents that apply to them
      # are fetched concurrently from remote stores. `assigned` has the delete files of each
      # data file, by its key, if a catalog has already found them.
      def initialize(@reader : FileReader, files : Array(DataFile), @metadata : IcebergTableMetadata?, @pool : Arrow::MemoryPool, targets : Array(DataFile)? = nil, @assigned : Hash({String, Int64?}, Array(DataFile))? = nil)
        files.each do |file|
          case
          when file.deletion_vector?  then add_vector(file)
          when file.position_deletes? then add_positions(file)
          when file.equality_deletes? then add_equality(file)
          end
        end
        preload(targets) if targets && !@reader.local?
      end

      # Data file that `file` is limited to, if it says so.
      def self.target(file : DataFile) : String?
        if path = file.referenced_data_file
          return path
        end
        lower, upper = file.opaque_lower_bounds.try(&.[PATH_FIELD]?), file.opaque_upper_bounds.try(&.[PATH_FIELD]?)
        String.new(lower) if lower && lower == upper
      end

      # Delete files that may delete rows of `file`.
      def applicable(file : DataFile) : Array(DataFile)
        if assigned = @assigned
          return assigned[file.key]? || [] of DataFile
        end
        sequence = file.data_sequence_number || UNKNOWN_DATA
        found = positional(file, sequence)
        @equality.each do |(_, scope), group|
          next unless in_scope?(scope, file)
          group.files.each { |delete| found << delete if (delete.data_sequence_number || UNKNOWN_DELETE) > sequence }
        end
        found
      end

      # Sorted positions deleted from `file`, or `nil` if there are none.
      def positions(file : DataFile) : Array(Int64)?
        sequence = file.data_sequence_number || UNKNOWN_DATA
        found = positional_rows(file)
        if assigned = @assigned
          groups = (assigned[file.key]? || [] of DataFile).select(&.equality_deletes?).map { |delete| @single[delete.key] ||= equality_group(delete) }
          groups.group_by(&.files[0].equality_ids.uniq.sort!).each_value do |same|
            matched = matching_rows(file, same, UNKNOWN_DATA)
            found = found ? (found + matched).uniq!.sort! : matched unless matched.empty?
          end
          return found
        end
        parts = found ? 1 : 0
        @equality.each do |(_, scope), group|
          next if group.newest <= sequence || !in_scope?(scope, file)
          matched = matching_rows(file, [group], sequence)
          next if matched.empty?
          found = found ? found + matched : matched
          parts += 1
        end
        found = found.uniq.sort! if found && parts > 1
        found
      end

      # Sorted positions that position deletes and deletion vectors delete from `file`.
      def positional_rows(file : DataFile) : Array(Int64)?
        path = resolve(file.file_path)
        lists = positional(file, file.data_sequence_number || UNKNOWN_DATA).compact_map do |delete|
          delete.deletion_vector? ? load_vector(delete, file) : load_positions(delete)[path]?
        end
        lists.size < 2 ? lists.first? : lists.flatten.uniq!.sort!
      end

      # Delete files that apply to some of `files`, but to none of the other files in `all`.
      def only_for(files : Array(DataFile), all : Array(DataFile)) : Array(DataFile)
        found = files.flat_map { |file| applicable(file) }.uniq!(&.key)
        return found if found.empty?
        removed = files.map(&.key).to_set
        others = all.reject { |file| removed.includes?(file.key) }.flat_map { |file| applicable(file) }.map(&.key).to_set
        # Equality deletes may apply to files that are committed concurrently.
        found.reject { |delete| others.includes?(delete.key) || delete.equality_deletes? }
      end

      # Delete files that only apply to `file` and become useless with a new deletion vector.
      def superseded(file : DataFile) : Array(DataFile)
        path = resolve(file.file_path)
        (@targeted[path]? || [] of DataFile) + [@vectors[path]?].compact
      end

      # Position deletes and deletion vectors that apply to `file`.
      private def positional(file : DataFile, sequence : Int64) : Array(DataFile)
        path = resolve(file.file_path)
        if assigned = @assigned
          deletes = (assigned[file.key]? || [] of DataFile).select(&.position_deletes?)
          vector = deletes.find(&.deletion_vector?)
          return vector ? [vector] : deletes
        end
        # A deletion vector includes everything that position deletes removed before.
        if (vector = @vectors[path]?) && (vector.data_sequence_number || UNKNOWN_DELETE) >= sequence
          return [vector]
        end
        found = [] of DataFile
        {@targeted[path]?, @scoped[nil]?, scope_of(file).try { |scope| @scoped[scope]? }}.each do |files|
          files.try &.each { |delete| found << delete if (delete.data_sequence_number || UNKNOWN_DELETE) >= sequence }
        end
        found
      end

      private def resolve(path : String) : String
        @reader.locations.resolve(path)
      end

      private def scope_of(file : DataFile) : {Int32, Hash(String, String)}?
        file.partition_spec_id.try { |id| {id, file.partition} }
      end

      private def in_scope?(scope : Scope, file : DataFile) : Bool
        scope.nil? || scope == {file.partition_spec_id, file.partition}
      end

      private def add_vector(file : DataFile) : Nil
        target = file.referenced_data_file || raise Error.new("Iceberg deletion vector in #{file.file_path.inspect} does not name its data file")
        path = resolve(target)
        existing = @vectors[path]?
        if existing.nil? || (existing.data_sequence_number || UNKNOWN_DELETE) < (file.data_sequence_number || UNKNOWN_DELETE)
          @vectors[path] = file
        end
      end

      private def add_positions(file : DataFile) : Nil
        if target = DeleteIndex.target(file)
          (@targeted[resolve(target)] ||= [] of DataFile) << file
        else
          # Earlier versions of this library did not record the partition of every file.
          scope = file.partition.empty? ? nil : scope_of(file)
          (@scoped[scope] ||= [] of DataFile) << file
        end
      end

      private def add_equality(file : DataFile) : Nil
        ids, fields = equality_fields(file)
        spec = file.partition_spec_id.try { |id| @metadata.try(&.partition_spec_by_id(id)) }
        # Partition fields that were removed from old tables stay as void ones.
        scope = spec && !spec.fields.all?(&.transform.== "void") ? scope_of(file) : nil
        group = @equality[{ids, scope}] ||= EqualityGroup.new(fields)
        group.add(file, file.data_sequence_number || UNKNOWN_DELETE)
      end

      private def equality_fields(file : DataFile) : {Array(Int32), Array(IcebergField)}
        raise Error.new("Iceberg equality delete file #{file.file_path.inspect} names no columns") if file.equality_ids.empty?
        ids = file.equality_ids.uniq.sort!
        fields = ids.map do |id|
          @reader.path_to(id) || raise Error.new("Iceberg equality delete file #{file.file_path.inspect} refers to unknown field #{id}")
        end
        {ids, fields}
      end

      private def equality_group(file : DataFile) : EqualityGroup
        group = EqualityGroup.new(equality_fields(file)[1])
        group.add(file, UNKNOWN_DELETE)
        group
      end

      # Reads what applies to `targets` ahead of time.
      private def preload(targets : Array(DataFile)) : Nil
        wanted = targets.flat_map { |file| applicable(file) }.uniq!(&.key)
        positional = wanted.select { |file| file.position_deletes? && !file.deletion_vector? }
        contents = Concurrently.map(@reader.store, positional) { |file| {file.file_path, read_positions(file)} }
        contents.each { |path, rows| @loaded[path] = rows }
        @reader.preload(wanted.select(&.equality_deletes?))
      end

      private def load_vector(vector : DataFile, file : DataFile) : Array(Int64)
        offset, length = vector.content_offset, vector.content_size_in_bytes
        unless offset && length && offset >= 0 && 0 < length <= Int32::MAX
          raise Error.new("Iceberg deletion vector in #{vector.file_path.inspect} has no valid position")
        end
        blob = Boundary.guard("deletion vector file #{vector.file_path.inspect}") { @reader.store.get_range(resolve(vector.file_path), offset, length) }
        # Without a trusted row count positions are bounded by the size of the blob.
        rows = DeletionVector.decode(blob, limit: file.record_count)
        if rows.size != vector.record_count
          raise Error.new("Iceberg deletion vector in #{vector.file_path.inspect} deletes #{rows.size} rows, expected #{vector.record_count}")
        end
        rows
      end

      private def load_positions(file : DataFile) : Hash(String, Array(Int64))
        @loaded[file.file_path] ||= read_positions(file)
      end

      private def read_positions(file : DataFile) : Hash(String, Array(Int64))
        path = resolve(file.file_path)
        loaded = begin
          if FileFormat.of(file.file_format, file.file_path).parquet?
            Arrow::Dataset::PositionalDeletes.load_parquet_delete_files(@reader.store, [{path, file.file_size_in_bytes}], pool: @pool, meta_cache: @reader.meta_cache)
          else
            read_position_rows(file)
          end
        rescue ex : ::ObjectStore::NotFoundError | Arrow::Dataset::MissingFileError
          raise NotFoundError.new("Iceberg delete file #{file.file_path.inspect} does not exist", status_code: 404, cause: ex)
        rescue ex : ::ObjectStore::Error
          raise StoreError.new("Failed to read Iceberg delete file #{file.file_path.inspect}: #{ex.message}", cause: ex)
        rescue ex : IO::EOFError | IndexError | OverflowError | ArgumentError | TypeCastError
          raise Error.new("Invalid Iceberg delete file #{file.file_path.inspect}: #{ex.message}", cause: ex)
        end
        if loaded.empty? && file.record_count > 0
          raise Error.new("Iceberg position delete file #{file.file_path.inspect} holds no positions, expected #{file.record_count}")
        end
        resolved = {} of String => Array(Int64)
        loaded.each do |target, positions|
          key = resolve(target)
          resolved[key] = resolved[key]?.try { |rows| (rows + positions).uniq!.sort! } || positions
        end
        resolved
      end

      # Position deletes in other formats than Parquet.
      private def read_position_rows(file : DataFile) : Hash(String, Array(Int64))
        rows = {} of String => Array(Int64)
        fields = POSITION_DELETE_SCHEMA.fields
        stream = @reader.open([file], fields, POSITION_DELETE_SCHEMA.to_arrow_schema, @pool) { nil }
        begin
          while batch = stream.next_batch
            begin
              paths, positions = batch.columns
              batch.row_count.times do |i|
                path, pos = StatsCollector.extract_value(paths, i), StatsCollector.extract_value(positions, i)
                raise Error.new("Iceberg delete file #{file.file_path.inspect} holds a null") unless path.is_a?(String) && pos.is_a?(Int64)
                (rows[path] ||= [] of Int64) << pos
              end
            ensure
              batch.release
            end
          end
        ensure
          stream.close
        end
        rows.each_value(&.uniq!.sort!)
        rows
      end

      private def load_equality(group : EqualityGroup) : Hash(Key, Int64)
        keys = Hash(Key, Int64).new
        group.files.each do |file|
          sequence = file.data_sequence_number || UNKNOWN_DELETE
          rows = 0_i64
          each_key(file, group.fields) do |key|
            previous = keys[key]?
            keys[key] = sequence if previous.nil? || previous < sequence
            rows += 1
          end
          if rows != file.record_count
            raise Error.new("Iceberg equality delete file #{file.file_path.inspect} holds #{rows} rows, expected #{file.record_count}")
          end
        end
        keys
      end

      # Rows that `groups`, which are all about the same fields, delete.
      private def matching_rows(file : DataFile, groups : Array(EqualityGroup), sequence : Int64) : Array(Int64)
        keys = groups.map { |group| group.keys ||= load_equality(group) }
        rows = [] of Int64
        position = 0_i64
        each_key(file, groups[0].fields) do |key|
          rows << position if keys.any? { |known| known[key]?.try(&.> sequence) }
          position += 1
        end
        rows
      end

      # Yields a new array with the values of `fields` for every row.
      private def each_key(file : DataFile, fields : Array(IcebergField), & : Key ->) : Nil
        # A field in structs comes with nothing but these around it.
        schema = Arrow::Schema.new(fields.map_with_index { |f, i| Arrow::Field.new(i.to_s, f.to_arrow_type, nullable: true) })
        stream = @reader.open([file], fields, schema, @pool) { nil }
        begin
          while batch = stream.next_batch
            begin
              leaves = batch.columns.map { |column| innermost(column) }
              batch.physical_row_count.times do |i|
                yield leaves.map { |leaf| RowKeys.comparable(leaf.value(i)).as(ScalarValue) }
              end
            ensure
              batch.release
            end
          end
        ensure
          stream.close
        end
      end

      private def innermost(column : Arrow::ColumnArray) : Nested::Leaf
        around = [] of Arrow::ColumnArray
        while column.is_a?(Arrow::StructArray)
          around << column
          column = column.child(0)
        end
        Nested::Leaf.new(column, around.empty? ? nil : around)
      end
    end

    # :nodoc:
    # Values as hash keys.
    module RowKeys
      extend self

      # Equality deletes treat NaN as equal to itself and tell `-0.0` from `0.0`.
      def comparable(value : ScalarValue) : ScalarValue
        case value
        when Float32 then value.nan? ? "NaN" : value.unsafe_as(Int32)
        when Float64 then value.nan? ? "NaN" : value.unsafe_as(Int64)
        else              value
        end
      end
    end
  end
end
