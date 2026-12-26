require "sync"
require "./manifest"
require "./commit"

module Arrow
  module Iceberg
    # :nodoc:
    # Parsed contents of immutable files, shared by all views of a table.
    class TableCache
      private MAX_LISTS = 64
      private MAX_FILES = 16

      # Identifies a snapshot even if another table replaced this one.
      alias Key = {Int64, String}
      # Data and delete files of a snapshot.
      alias Files = {Array(DataFile), Array(DataFile)}

      getter manifests = ManifestCache.new
      getter parquet : Arrow::Dataset::ParquetMetaCache

      def initialize(@parquet : Arrow::Dataset::ParquetMetaCache = Arrow::Dataset::ParquetMetaCache.new)
        @lock = Sync::Mutex.new
        @lists = {} of Key => Array(ManifestFile)
        @files = {} of Key => {Files, IcebergSchema}
        @alike = Typed.new
      end

      # Manifests of the snapshot `key`, which must not be modified.
      def list?(key : Key) : Array(ManifestFile)?
        @lock.synchronize { recent(@lists, key) }
      end

      def store_list(key : Key, manifests : Array(ManifestFile)) : Array(ManifestFile)
        @lock.synchronize { insert(@lists, key, manifests, MAX_LISTS) }
      end

      # Files of the snapshot `key`, which must not be modified, with values as in `schema`.
      def files?(key : Key, schema : IcebergSchema) : Files?
        @lock.synchronize do
          files, known = recent(@files, key) || next
          files if @alike.same?(known, schema)
        end
      end

      def store_files(key : Key, files : Files, schema : IcebergSchema) : Files
        @lock.synchronize { insert(@files, key, {files, schema}, MAX_FILES)[0] }
      end

      private def recent(cache : Hash(Key, V), key : Key) : V? forall V
        value = cache.delete(key) || return
        cache[key] = value
      end

      private def insert(cache : Hash(Key, V), key : Key, value : V, capacity : Int32) : V forall V
        cache.delete(key)
        cache[key] = value
        while cache.size > capacity
          cache.shift
        end
        value
      end
    end
  end
end
