require "arrow-dataset"
require "object-store"
require "./errors"
require "./store_roots"

module Arrow
  module Iceberg
    # :nodoc:
    # Translates between the absolute URIs recorded in table metadata and the keys of
    # the object store that holds the table at `table_path`.
    struct Locations
      getter location : String

      def initialize(@store : ::ObjectStore, @table_path : String, location : String)
        @location = normalize(location).rstrip('/')
      end

      # Default location of a new table: an absolute URI if the store allows deriving one.
      def self.default(store : ::ObjectStore, table_path : String) : String
        StoreRoots.uri(store).try { |root| return "#{root}/#{table_path.lstrip('/')}" }
        return table_path unless store.is_a?(::ObjectStore::LocalObjectStore)
        "file://#{::File.expand_path(store.root.to_s).rstrip('/')}/#{table_path.lstrip('/')}"
      end

      def absolute? : Bool
        @location.starts_with?('/') || uri?(@location)
      end

      # Path to record for the table-relative path `rel`. Tables that were created with a
      # relative location keep using relative paths.
      def record(rel : String) : String
        absolute? ? "#{@location}/#{rel}" : rel
      end

      # Store key of a path recorded in table metadata.
      def resolve(recorded : String) : String
        raise Error.new("Invalid Iceberg file path #{recorded.inspect}") unless recorded.valid_encoding? && !recorded.includes?('\0')
        path = normalize(recorded)
        return below(path[(@location.size + 1)..]) if absolute? && path.starts_with?("#{@location}/")
        unless uri?(path) || (path.starts_with?('/') && absolute?)
          # Others record the path from the root of the store. The directories of a table can
          # have the same name as the table.
          own = "#{@table_path.strip('/')}/"
          full = path.lstrip('/').starts_with?(own) && (!path.starts_with?(DIRECTORIES) || path[own.size..].starts_with?(DIRECTORIES))
          return below(full ? path.lstrip('/')[own.size..] : path.lstrip('/'))
        end

        # A file of the same store, but outside of the table's own directory.
        if (root = root_uri) && path.starts_with?(root)
          return path[root.size..]
        end
        # Files may be recorded by another name of the same bucket or container.
        if key = StoreRoots.key(@store, path)
          own = StoreRoots.key(@store, @location) if uri?(@location)
          return below(key[(own.size + 1)..]) if own && !own.empty? && key.starts_with?("#{own}/")
          return key
        end
        store = @store
        if store.is_a?(::ObjectStore::LocalObjectStore) && (path.starts_with?('/') || path.starts_with?("file:"))
          root = "#{::File.expand_path(store.root.to_s).rstrip('/')}/"
          full = path.lchop("file://")
          return full[root.size..] if full.starts_with?(root)
        end
        raise Error.new("Iceberg file #{recorded.inspect} lies outside the object store of table #{@table_path.inspect}")
      end

      private DIRECTORIES = /(?:data|metadata)\//

      # Store key of the table-relative path `rel`.
      def self.join(table_path : String, rel : String) : String
        root = table_path.rstrip('/')
        root.empty? ? rel.lstrip('/') : "#{root}/#{rel}"
      end

      # Where earlier versions put `rel` in tables at the root of a store that are named `data`
      # or `metadata`: in the table's own directory instead of one of that name in it.
      def self.former(table_path : String, rel : String) : String?
        root = table_path.strip('/')
        "#{table_path.rstrip('/')}#{rel.lchop(root)}" if root.in?("data", "metadata") && rel.starts_with?("#{root}/")
      end

      private def below(rel : String) : String
        path = Locations.join(@table_path, rel)
        former = Locations.former(@table_path, rel) || return path
        begin
          !@store.exists?(path) && @store.exists?(former) ? former : path
        rescue ::ObjectStore::Error | IO::Error
          path
        end
      end

      # Prefix of `location` that corresponds to the root of the store.
      private def root_uri : String?
        suffix = "/#{@table_path.strip('/')}"
        absolute? && @location.ends_with?(suffix) ? @location[0..-suffix.size] : nil
      end

      private def uri?(path : String) : Bool
        path.matches?(/\A[A-Za-z][A-Za-z0-9+.\-]*:/) && path.includes?(":/")
      end

      private def normalize(path : String) : String
        path = "s3://#{path.partition("://")[2]}" if path.starts_with?("s3a://") || path.starts_with?("s3n://")
        path.starts_with?("file:/") ? "file:///#{path.lchop("file:").lstrip('/')}" : path
      end
    end
  end
end
