require "arrow-array"
require "arrow-dataset"

module Arrow
  module Iceberg
    # Base exception raised by Apache Iceberg table and catalog operations.
    class Error < Arrow::Error
    end

    # Base exception raised by Apache Iceberg catalog clients, servers, and
    # optimistic concurrency control (OCC) commit paths.
    class CatalogError < Error
      getter status_code : Int32?
      getter error_type : String?

      def initialize(
        message : String,
        @status_code : Int32? = nil,
        @error_type : String? = nil,
        cause : Exception? = nil,
      )
        super(message, cause: cause)
      end
    end

    # Raised when a requested namespace, table, or metadata resource does not exist (HTTP 404).
    class NotFoundError < CatalogError
      include Arrow::Dataset::NotFoundError
    end

    # Raised when an optimistic concurrency control (OCC) requirement fails or a
    # concurrent metadata commit collides (HTTP 409 Conflict).
    class ConflictError < CatalogError
      include Arrow::Dataset::ConflictError
    end

    # Raised when attempting to create a namespace or table that already exists (HTTP 409).
    class AlreadyExistsError < ConflictError
      include Arrow::Dataset::AlreadyExistsError
    end

    # Raised when catalog authentication or authorization fails (HTTP 401 / 403).
    class AuthError < CatalogError
    end
  end
end
