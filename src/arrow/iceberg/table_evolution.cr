require "./table_commit"

module Arrow
  module Iceberg
    class IcebergTable
      # Evolves the table schema to `new_schema`, preserving existing column field IDs
      # and assigning new IDs to added columns, committing the new metadata via OCC.
      # Columns are matched by name; see `#rename_column` for renaming them.
      #
      # ```
      # new_schema = Arrow::Schema.new(table.schema.fields + [
      #   Arrow::Field.new("notes", Arrow::DataType.utf8_view, nullable: true),
      # ])
      # table.evolve_schema(new_schema)
      # ```
      def evolve_schema(
        new_schema : Arrow::Schema,
        max_retries : Int32 = 5,
      ) : IcebergTableMetadata
        return privately(&.evolve_schema(new_schema, max_retries)) unless private_copy?
        commit_schema(max_retries) do |current, id|
          evolved, last_id = current.evolve(new_schema, id, @metadata.last_column_id, @metadata.format_version)
          {evolved, last_id}
        end
      end

      # Appends a single column. A `name` such as `"address.city"` adds a field to a struct,
      # which may be in a list or map: `"people.element.name"`.
      #
      # In format version 3, existing rows get `initial_default` instead of null, and rows that
      # are later appended without the column get `write_default`, which is `initial_default` if
      # not given. A required column needs an initial default.
      def add_column(
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        doc : String? = nil,
        max_retries : Int32 = 5,
        initial_default : Arrow::PredicateValue | JSON::Any = nil,
        write_default : Arrow::PredicateValue | JSON::Any = initial_default,
      ) : IcebergTableMetadata
        return privately(&.add_column(name, data_type, nullable, doc, max_retries, initial_default, write_default)) unless private_copy?
        commit_schema(max_retries) do |current, id|
          if @metadata.format_version < 3 && !(initial_default.nil? && write_default.nil?)
            raise Arrow::UnsupportedError.new("Column defaults need Iceberg format version 3")
          end
          raise Arrow::SchemaError.new("Column #{name.inspect} already exists in Iceberg schema #{current.schema_id}") if current.field_by_name(name)
          parent, own_name = parent_of(current, name)
          last_id = Math.max(@metadata.last_column_id, current.max_field_id)
          field = Arrow::Field.new(own_name, data_type, nullable: nullable, metadata: doc ? {"doc" => doc} : nil)
          added = IcebergField.from_arrow_field(field, last_id += 1, @metadata.format_version) { last_id += 1 }
          added.validate_type(@metadata.format_version, name)
          added = added.with(
            initial_default: default_json(initial_default, added),
            write_default: default_json(write_default, added),
          )
          fields = change_siblings(current.fields, parent) { |siblings| siblings + [added] }
          {IcebergSchema.new(id, fields, current.identifier_field_ids), last_id}
        end
      end

      # The same for a field given with its Arrow metadata, such as that of an extension type.
      def add_column(field : Arrow::Field, max_retries : Int32 = 5) : IcebergTableMetadata
        return privately(&.add_column(field, max_retries)) unless private_copy?
        commit_schema(max_retries) do |current, id|
          raise Arrow::SchemaError.new("Column #{field.name.inspect} already exists in Iceberg schema #{current.schema_id}") if current.field_by_name(field.name)
          parent, own_name = parent_of(current, field.name)
          last_id = Math.max(@metadata.last_column_id, current.max_field_id)
          added = IcebergField.from_arrow_field(field.with_name(own_name), last_id += 1, @metadata.format_version) { last_id += 1 }
          {IcebergSchema.new(id, change_siblings(current.fields, parent) { |siblings| siblings + [added] }, current.identifier_field_ids), last_id}
        end
      end

      # Renames the column or struct field `name` to `new_name`, which does not repeat the path
      # of the latter. Existing files are not changed.
      def rename_column(name : String, new_name : String, max_retries : Int32 = 5) : IcebergTableMetadata
        return privately(&.rename_column(name, new_name, max_retries)) unless private_copy?
        change_fields(max_retries) do |schema, fields|
          field = field_at(schema, name)
          change_siblings(fields, struct_of(schema, field, name)) do |siblings|
            raise Arrow::SchemaError.new("Column #{new_name.inspect} already exists in the Iceberg table") if siblings.any? { |other| other.name == new_name && other.id != field.id }
            siblings.map { |other| other.id == field.id ? other.with(name: new_name) : other }
          end
        end
      end

      # Removes the column or struct field `name`. One added later with the same name is
      # different.
      def drop_column(name : String, max_retries : Int32 = 5) : IcebergTableMetadata
        return privately(&.drop_column(name, max_retries)) unless private_copy?
        change_fields(max_retries) do |schema, fields|
          field = field_at(schema, name)
          gone = [field.id]
          field.each_nested { |inner| gone << inner.id }
          if schema.identifier_field_ids.any? { |id| gone.includes?(id) }
            raise Arrow::SchemaError.new("Cannot drop #{name.inspect}: it identifies the rows of the Iceberg table")
          end
          change_siblings(fields, struct_of(schema, field, name)) do |siblings|
            raise Arrow::SchemaError.new("Cannot drop the only column of an Iceberg table, or the only field of a struct") if siblings.size == 1
            siblings.reject { |other| other.id == field.id }
          end
        end
      end

      # Puts the columns, or the fields of the struct `parent`, in the order of `names`, which
      # has to list all of them.
      def reorder_columns(names : Array(String), max_retries : Int32 = 5, parent : String? = nil) : IcebergTableMetadata
        return privately(&.reorder_columns(names, max_retries, parent)) unless private_copy?
        change_fields(max_retries) do |schema, fields|
          id = parent.try do |name|
            field = field_at(schema, name)
            raise Arrow::SchemaError.new("Iceberg column #{name.inspect} is not a struct") unless field.struct?
            field.id
          end
          change_siblings(fields, id) do |siblings|
            unless names.size == siblings.size && names.to_set == siblings.map(&.name).to_set
              raise Arrow::SchemaError.new("Expected all of the Iceberg columns #{siblings.map(&.name)}, got #{names}")
            end
            names.map { |name| siblings.find!(&.name.== name) }
          end
        end
      end

      # Changes attributes of the column or nested field `name`: widens its type, allows nulls, or replaces its
      # documentation.
      def update_column(
        name : String,
        data_type : Arrow::DataType? = nil,
        nullable : Bool? = nil,
        doc : String? = nil,
        max_retries : Int32 = 5,
      ) : IcebergTableMetadata
        return privately(&.update_column(name, data_type, nullable, doc, max_retries)) unless private_copy?
        commit_schema(max_retries) do |current, id|
          existing = field_at(current, name)
          field = existing.to_arrow_field
          metadata = field.metadata.try(&.dup) || {} of String => String
          metadata["doc"] = doc if doc
          # Another type is no longer what the metadata says.
          metadata.select!("doc") if data_type && data_type != field.data_type
          field = Arrow::Field.new(field.name, data_type || field.data_type, nullable: nullable.nil? ? field.nullable? : nullable, metadata: metadata.empty? ? nil : metadata)
          current.evolve_at(existing.id, field, id, @metadata.last_column_id, @metadata.format_version)
        end
      end

      # Sets the value that rows appended without the column or struct field `name` get, or none
      # if `nil` (format version 3). Those of nested types are given in Iceberg's JSON form.
      def set_write_default(name : String, value : Arrow::PredicateValue | JSON::Any, max_retries : Int32 = 5) : IcebergTableMetadata
        return privately(&.set_write_default(name, value, max_retries)) unless private_copy?
        change_fields(max_retries) do |schema, fields|
          raise Arrow::UnsupportedError.new("Column defaults need Iceberg format version 3") if @metadata.format_version < 3
          id = field_at(schema, name).id
          change_field(fields, id) { |field| field.with(write_default: default_json(value, field)) }
        end
      end

      # Declares that the values of the required columns `names` identify a row. These may be
      # fields of required structs.
      def set_identifier_fields(names : Array(String), max_retries : Int32 = 5) : IcebergTableMetadata
        return privately(&.set_identifier_fields(names, max_retries)) unless private_copy?
        commit_schema(max_retries) do |current, id|
          ids = names.map do |name|
            field_at(current, name).id.tap { |field_id| current.validate_identifier!(field_id) }
          end
          {IcebergSchema.new(id, current.fields, ids.uniq), @metadata.last_column_id}
        end
      end

      # Partitions data written from now on by `definitions`, given as column names and
      # transforms. Existing files keep their partitioning.
      #
      # ```
      # table.replace_partition_spec([{"created_at", "day"}, {"id", "bucket[16]"}])
      # ```
      def replace_partition_spec(definitions : Array({String, String}), max_retries : Int32 = 5) : IcebergTableMetadata
        return privately(&.replace_partition_spec(definitions, max_retries)) unless private_copy?
        commit_change(max_retries) do
          wanted = IcebergPartitionSpec.from_schema(@metadata.current_schema, definitions)
          known = @metadata.partition_specs.flat_map(&.fields)
          last_id = @metadata.last_partition_id
          current = @metadata.default_partition_spec
          fields = wanted.fields.map do |field|
            # Equal fields of all specs share their id.
            id = known.find { |f| f.source_ids == field.source_ids && f.transform == field.transform }.try(&.field_id) || (last_id += 1)
            PartitionField.new(field.source_ids, id, field.name, field.transform)
          end
          if @metadata.format_version == 1
            # Partition values are identified by their position there, so that fields that are
            # dropped stay in place without values.
            rest = fields.dup
            fields = current.fields.map do |old|
              kept = rest.find { |f| f.field_id == old.field_id }
              next rest.delete(kept).not_nil! if kept
              name = rest.any?(&.name.== old.name) ? "#{old.name}_#{old.field_id}" : old.name
              PartitionField.new(old.source_ids, old.field_id, name, "void")
            end + rest
          end
          spec = IcebergPartitionSpec.new(0, fields)
          if existing = @metadata.partition_specs.find(&.equivalent?(spec))
            next @metadata if existing.spec_id == @metadata.default_spec_id
            next commit_next(default_spec_id: existing.spec_id)
          end
          id = @metadata.partition_specs.max_of(&.spec_id) + 1
          commit_next(
            partition_specs: @metadata.partition_specs + [IcebergPartitionSpec.new(id, fields)],
            default_spec_id: id,
            last_partition_id: last_id,
          )
        end
      end

      # Sorts the rows of data files written from now on, given column names, transforms,
      # directions, and the position of nulls. An empty list removes the order.
      #
      # ```
      # table.replace_sort_order([{"id", "identity", Arrow::Iceberg::SortDirection::Descending, Arrow::Iceberg::NullOrder::Last}])
      # ```
      def replace_sort_order(fields : Array({String, String, SortDirection, NullOrder}), max_retries : Int32 = 5) : IcebergTableMetadata
        return privately(&.replace_sort_order(fields, max_retries)) unless private_copy?
        commit_change(max_retries) do
          schema = @metadata.current_schema
          sorted = fields.map do |(name, transform, direction, nulls)|
            field = field_at(schema, name)
            PartitionTransform.validate!(transform)
            PartitionTransform.validate_source!(transform, schema, field.id)
            SortField.new([field.id], transform, direction, nulls)
          end
          orders = @metadata.sort_orders
          orders = [SortOrder.new] + orders unless orders.any?(&.unsorted?)
          order = orders.find { |o| o.fields == sorted }
          unless order
            order = SortOrder.new(Math.max(1, orders.max_of(&.order_id) + 1), sorted)
            orders << order
          end
          next @metadata if order.order_id == @metadata.default_sort_order.order_id && order.fields == @metadata.default_sort_order.fields
          commit_next(extra: @metadata.extra.merge({
            "sort-orders"           => JSON::Any.new(orders.map(&.to_json_any)),
            "default-sort-order-id" => JSON::Any.new(order.order_id.to_i64),
          }))
        end
      end

      # Changes the format version. It can only be raised, and readers that do not support
      # the new version cannot read the table any more.
      def upgrade_format_version(version : Int32, max_retries : Int32 = 5) : IcebergTableMetadata
        return privately(&.upgrade_format_version(version, max_retries)) unless private_copy?
        commit_change(max_retries) do
          unless IcebergTableMetadata::FORMAT_VERSIONS.includes?(version)
            raise Arrow::UnsupportedError.new("Unsupported Iceberg format version #{version}")
          end
          if version < @metadata.format_version
            raise Error.new("Cannot change Iceberg format version #{@metadata.format_version} back to #{version}")
          end
          next @metadata if version == @metadata.format_version
          commit_next(format_version: version)
        end
      end

      # Sets the table properties `updates` and removes `removals`.
      def update_properties(updates : Hash(String, String) = {} of String => String, removals : Array(String) = [] of String, max_retries : Int32 = 5) : IcebergTableMetadata
        return privately(&.update_properties(updates, removals, max_retries)) unless private_copy?
        commit_change(max_retries) do
          commit_next(properties: @metadata.properties.reject(removals).merge(updates))
        end
      end

      # Commits a schema derived by the block from the current one and the id of the new one.
      private def commit_schema(max_retries : Int32, & : IcebergSchema, Int32 -> {IcebergSchema, Int32}) : IcebergTableMetadata
        commit_change(max_retries) do
          current = @metadata.current_schema
          evolved, last_id = yield current, @metadata.schemas.max_of(&.schema_id) + 1
          check_partition_sources(current, evolved)
          check_sort_sources(current, evolved)
          check_names(evolved)
          check_added(current, evolved)
          existing = @metadata.schemas.find { |s| s.fields == evolved.fields && s.identifier_field_ids == evolved.identifier_field_ids }
          if existing
            next @metadata if existing.schema_id == current.schema_id
            next commit_next(current_schema_id: existing.schema_id, last_column_id: last_id)
          end
          commit_next(schemas: @metadata.schemas + [evolved], current_schema_id: evolved.schema_id, last_column_id: last_id)
        end
      end

      # Rows that exist already have no value for a new column.
      private def check_added(current : IcebergSchema, evolved : IcebergSchema) : Nil
        return if @metadata.snapshots.empty?
        check_added(evolved.fields, evolved) { |field| !current.has_field?(field.id) }
      end

      # What is in a new column or field does not matter.
      private def check_added(fields : Array(IcebergField), schema : IcebergSchema, &added : IcebergField -> Bool) : Nil
        fields.each do |field|
          next check_added(field.children, schema, &added) unless added.call(field)
          next unless field.required? && field.initial_default.nil?
          raise Arrow::SchemaError.new("The new Iceberg column #{schema.name_of(field.id).inspect} must be nullable or have an initial default")
        end
      end

      private def change_fields(max_retries : Int32, & : IcebergSchema, Array(IcebergField) -> Array(IcebergField)) : IcebergTableMetadata
        commit_schema(max_retries) do |current, id|
          fields = yield current, current.fields.dup
          changed = IcebergSchema.new(id, fields)
          {IcebergSchema.new(id, fields, current.identifier_field_ids.select { |field_id| changed.has_field?(field_id) }), @metadata.last_column_id}
        end
      end

      # `fields` with the field `id` of any level replaced.
      private def change_field(fields : Array(IcebergField), id : Int32, &change : IcebergField -> IcebergField) : Array(IcebergField)
        fields.map do |field|
          next change.call(field) if field.id == id
          field.nested? ? field.with(children: change_field(field.children, id, &change)) : field
        end
      end

      # `fields` with the fields of the struct `parent` changed, or if `nil` the columns.
      private def change_siblings(fields : Array(IcebergField), parent : Int32?, &change : Array(IcebergField) -> Array(IcebergField)) : Array(IcebergField)
        return change.call(fields) if parent.nil?
        change_field(fields, parent) { |field| field.with(children: change.call(field.children)) }
      end

      # Id of the struct that a new field `name` belongs to, `nil` for a column, and the name
      # that it has there.
      private def parent_of(schema : IcebergSchema, name : String) : {Int32?, String}
        at = name.size
        # The longest path that is a struct counts.
        while at = name.rindex('.', at - 1)
          field = schema.field_by_name(name[0, at])
          return {field.id, name[at + 1..]} if field && field.struct?
          break if at == 0
        end
        {nil, name}
      end

      # Id of the struct that `field` is in, `nil` if it is a column.
      private def struct_of(schema : IcebergSchema, field : IcebergField, name : String) : Int32?
        path = schema.place(field.id).not_nil!.path
        return if path.size == 1
        parent = path[1...-1].reduce(schema.fields[path[0]]) { |inner, at| inner.children[at] }
        raise Arrow::SchemaError.new("#{name.inspect} is a part of a list or map in the Iceberg table, not a field") unless parent.struct?
        parent.id
      end

      private def check_partition_sources(current : IcebergSchema, evolved : IcebergSchema) : Nil
        @metadata.default_partition_spec.fields.each do |pf|
          next if pf.transform == "void"
          pf.source_ids.each do |id|
            before = current.field_by_id(id) || next
            after = evolved.field_by_id(id)
            unless after
              raise Arrow::SchemaError.new("Cannot drop #{before.name.inspect}: Iceberg partition field #{pf.name.inspect} is derived from it")
            end
          end
        end
        # Files keep the partition spec that they were written with.
        @metadata.partition_specs.each &.fields.each do |pf|
          # A day is the same whether it is that of a date or of a timestamp.
          next if pf.transform == "void" || PartitionTransform.temporal?(pf.transform)
          pf.source_ids.each do |id|
            before, after = current.field_by_id(id) || next, evolved.field_by_id(id) || next
            # Dates and timestamps are bucketed differently, and their identity values differ.
            next unless before.type == "date" && after.type != "date"
            raise Arrow::SchemaError.new("Cannot change the type of #{before.name.inspect}: Iceberg partition field #{pf.name.inspect} is derived from it")
          end
        end
      end

      private def check_sort_sources(current : IcebergSchema, evolved : IcebergSchema) : Nil
        @metadata.default_sort_order.fields.each do |field|
          field.source_ids.each do |id|
            before = current.field_by_id(id) || next
            next if evolved.field_by_id(id)
            raise Arrow::SchemaError.new("Cannot drop #{before.name.inspect}: the Iceberg table is sorted by it")
          end
        end
      end

      private def check_names(schema : IcebergSchema) : Nil
        names = Set(String).new
        schema.fields.each do |field|
          raise Arrow::SchemaError.new("Iceberg column #{field.name.inspect} exists twice") unless names.add?(field.name)
        end
      end

      private def field_at(schema : IcebergSchema, name : String) : IcebergField
        schema.field_by_name(name) || raise Arrow::SchemaError.new("Column #{name.inspect} does not exist in the Iceberg table")
      end

      private def default_json(value : Arrow::PredicateValue | JSON::Any, field : IcebergField) : JSON::Any?
        return if value.nil?
        if field.type.in?("variant", "unknown") || TypeNames.geo?(field.type)
          raise Arrow::SchemaError.new("Iceberg columns of type #{field.type} have no default but null")
        end
        if value.is_a?(JSON::Any)
          return if value.raw.nil?
          raise Arrow::SchemaError.new("The default of Iceberg struct #{field.name.inspect} can only be {}") if field.struct? && value.as_h?.try(&.empty?) != true
          Defaults.check(value, field)
          return value
        end
        raise Arrow::SchemaError.new("The default of Iceberg column #{field.name.inspect} has to be given as JSON") if field.nested?
        type = field.to_arrow_type
        value = typed_value(value, field.to_arrow_field)
        # Fails for values of other types.
        Scalars.column(type, [value] of ScalarValue, Arrow::MemoryPool.default).release
        SingleValueJson.dump(value, field.type, type)
      end
    end
  end
end
