require "object-store"

module ObjectStore
  # Has the name and the properties of the driver for S3, which stores one bucket.
  class S3ObjectStore < MemoryObjectStore
    getter bucket : String

    def initialize(@bucket : String)
      super()
    end
  end

  # Same for Google Cloud Storage.
  class GCSObjectStore < MemoryObjectStore
    getter bucket : String
    getter prefix : String

    def initialize(@bucket : String, @prefix : String)
      super()
    end
  end

  # Same for Azure.
  class AzureObjectStore < MemoryObjectStore
    getter account : String
    getter container : String
    getter prefix : String
    getter endpoint : String

    def initialize(@account : String, @container : String, @prefix : String = "", @endpoint : String = "https://#{account}.blob.core.windows.net")
      super()
    end
  end
end
