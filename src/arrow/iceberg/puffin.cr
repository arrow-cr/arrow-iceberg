require "digest/crc32"
require "json"
require "arrow-parquet"
require "./errors"
require "./lz4"

module Arrow
  module Iceberg
    # Deletion vector: the sorted positions of the deleted rows of one data file, stored as
    # a 64-bit Roaring bitmap in the portable serialization format.
    #
    # ```
    # blob = Arrow::Iceberg::DeletionVector.encode([1_i64, 5_i64, 6_i64])
    # Arrow::Iceberg::DeletionVector.decode(blob, limit: 100_i64) # => [1, 5, 6]
    # ```
    module DeletionVector
      extend self

      private MAGIC                 = Bytes[0xD1, 0xD3, 0x39, 0x64]
      private COOKIE_NO_RUNS        = 12_346
      private COOKIE_RUNS           = 12_347
      private NO_OFFSET_THRESHOLD   =      4
      private ARRAY_MAX_CARDINALITY =  4_096
      private LE                    = IO::ByteFormat::LittleEndian
      private BE                    = IO::ByteFormat::BigEndian

      # Encodes sorted, distinct, non-negative `positions` as a `deletion-vector-v1` blob.
      def encode(positions : Array(Int64)) : Bytes
        positions.each_with_index do |position, i|
          if position < 0 || (i > 0 && position <= positions[i - 1])
            raise ArgumentError.new("Deletion vector positions must be sorted, distinct, and not negative")
          end
        end
        io = IO::Memory.new(64 + positions.size * 2)
        io.write_bytes(0_u32)
        io.write(MAGIC)
        keys = positions.chunk_while { |a, b| a >> 32 == b >> 32 }.to_a
        io.write_bytes(keys.size.to_u64, LE)
        keys.each do |group|
          io.write_bytes((group[0] >> 32).to_u32, LE)
          encode_bitmap(io, group)
        end
        length = io.pos - 4
        BE.encode(length.to_u32, io.to_slice[0, 4])
        io.write_bytes(Digest::CRC32.checksum(io.to_slice[4, length]), BE)
        io.to_slice
      end

      # Decodes a `deletion-vector-v1` blob, refusing vectors with more than `limit` rows or
      # with rows at or beyond `limit`.
      def decode(blob : Bytes, limit : Int64) : Array(Int64)
        corrupt("too short") if blob.size < 20
        length = BE.decode(UInt32, blob[0, 4]).to_i64
        corrupt("length #{length} does not match #{blob.size} bytes") unless length == blob.size - 8
        body = blob[4, length.to_i32]
        corrupt("bad magic number") unless body[0, 4] == MAGIC
        corrupt("checksum mismatch") unless Digest::CRC32.checksum(body) == BE.decode(UInt32, blob[-4, 4])
        count = LE.decode(UInt64, body[4, 8])
        corrupt("too many bitmaps") if count > body.size
        positions = [] of Int64
        pos = 12
        previous = -1_i64
        count.times do
          key = LE.decode(UInt32, body[pos, 4]).to_i64
          corrupt("bitmap keys are not ascending") unless key > previous && key <= Int32::MAX
          previous = key
          pos = decode_bitmap(body, pos + 4, key << 32, positions, limit)
        end
        corrupt("trailing bytes") unless pos == body.size
        corrupt("row #{positions.last} is beyond the data file") if (last = positions.last?) && last >= limit
        positions
      rescue ex : IndexError | OverflowError | IO::EOFError
        raise Error.new("Invalid Iceberg deletion vector: truncated", cause: ex)
      end

      private def corrupt(reason : String) : NoReturn
        raise Error.new("Invalid Iceberg deletion vector: #{reason}")
      end

      private def encode_bitmap(io : IO::Memory, positions : Array(Int64)) : Nil
        start = io.pos
        containers = positions.chunk_while { |a, b| a >> 16 == b >> 16 }.to_a
        runs = containers.map { |rows| run_count(rows) }
        # A run takes 4 bytes, an array entry 2, and a bitset always 8192.
        as_runs = containers.map_with_index { |rows, i| 2 + 4 * runs[i] < Math.min(rows.size * 2, 8192) }
        any_runs = as_runs.includes?(true)
        if any_runs
          io.write_bytes((COOKIE_RUNS | ((containers.size - 1) << 16)).to_u32!, LE)
          flags = Bytes.new((containers.size + 7) // 8)
          as_runs.each_with_index { |run, i| flags[i // 8] |= 1_u8 << (i % 8) if run }
          io.write(flags)
        else
          io.write_bytes(COOKIE_NO_RUNS.to_u32, LE)
          io.write_bytes(containers.size.to_u32, LE)
        end
        containers.each do |rows|
          io.write_bytes((rows[0] >> 16 & 0xFFFF).to_u16, LE)
          io.write_bytes((rows.size - 1).to_u16, LE)
        end
        if !any_runs || containers.size >= NO_OFFSET_THRESHOLD
          offset = io.pos - start + 4 * containers.size
          containers.each_with_index do |rows, i|
            io.write_bytes(offset.to_u32, LE)
            offset += as_runs[i] ? 2 + 4 * runs[i] : (rows.size <= ARRAY_MAX_CARDINALITY ? rows.size * 2 : 8192)
          end
        end
        containers.each_with_index do |rows, i|
          if as_runs[i]
            encode_runs(io, rows, runs[i])
          elsif rows.size <= ARRAY_MAX_CARDINALITY
            rows.each { |row| io.write_bytes((row & 0xFFFF).to_u16, LE) }
          else
            words = Array(UInt64).new(1024, 0_u64)
            rows.each { |row| low = (row & 0xFFFF).to_i32; words[low >> 6] |= 1_u64 << (low & 63) }
            words.each { |word| io.write_bytes(word, LE) }
          end
        end
      end

      private def run_count(rows : Array(Int64)) : Int32
        count = 1
        (1...rows.size).each { |i| count += 1 unless rows[i] == rows[i - 1] + 1 }
        count
      end

      private def encode_runs(io : IO, rows : Array(Int64), count : Int32) : Nil
        io.write_bytes(count.to_u16, LE)
        start = rows[0]
        rows.each_with_index do |row, i|
          next if i + 1 < rows.size && rows[i + 1] == row + 1
          io.write_bytes((start & 0xFFFF).to_u16, LE)
          io.write_bytes((row - start).to_u16, LE)
          start = rows[i + 1] if i + 1 < rows.size
        end
      end

      private def decode_bitmap(data : Bytes, pos : Int32, base : Int64, positions : Array(Int64), limit : Int64) : Int32
        cookie = LE.decode(UInt32, data[pos, 4])
        pos += 4
        runs = Bytes.empty
        if (cookie & 0xFFFF_u32) == COOKIE_RUNS
          count = (cookie >> 16).to_i32 + 1
          runs = data[pos, (count + 7) // 8]
          pos += runs.size
        elsif cookie == COOKIE_NO_RUNS
          count = LE.decode(UInt32, data[pos, 4]).to_i32
          corrupt("too many containers") if count > 65_536
          pos += 4
        else
          corrupt("unknown bitmap cookie #{cookie}")
        end
        header = data[pos, count * 4]
        pos += header.size
        if runs.empty? || count >= NO_OFFSET_THRESHOLD
          data[pos, count * 4]
          pos += count * 4
        end

        previous = -1
        count.times do |c|
          key = u16(header, c * 4)
          corrupt("container keys are not ascending") unless key > previous
          previous = key
          cardinality = u16(header, c * 4 + 2) + 1
          corrupt("more than #{limit} rows") if positions.size.to_i64 + cardinality > limit
          high = base | (key.to_i64 << 16)
          before = positions.size
          if !runs.empty? && runs[c // 8].bit(c % 8) == 1
            pos = decode_runs(data, pos, high, positions, before + cardinality)
          elsif cardinality <= ARRAY_MAX_CARDINALITY
            pos = decode_array(data, pos, cardinality, high, positions)
          else
            pos = decode_bits(data, pos, high, positions)
          end
          corrupt("container cardinality mismatch") unless positions.size - before == cardinality
        end
        pos
      end

      private def decode_runs(data : Bytes, pos : Int32, high : Int64, positions : Array(Int64), maximum : Int32) : Int32
        count = u16(data, pos)
        pos += 2
        next_low = 0
        count.times do
          start = u16(data, pos)
          length = u16(data, pos + 2) + 1
          pos += 4
          corrupt("invalid runs") if start < next_low || start + length > 65_536 || positions.size + length > maximum
          next_low = start + length
          length.times { |i| positions << (high | (start + i)) }
        end
        pos
      end

      private def decode_array(data : Bytes, pos : Int32, cardinality : Int32, high : Int64, positions : Array(Int64)) : Int32
        previous = -1
        cardinality.times do |i|
          low = u16(data, pos + i * 2)
          corrupt("rows are not ascending") unless low > previous
          previous = low
          positions << (high | low)
        end
        pos + cardinality * 2
      end

      private def decode_bits(data : Bytes, pos : Int32, high : Int64, positions : Array(Int64)) : Int32
        1024.times do |w|
          word = LE.decode(UInt64, data[pos + w * 8, 8])
          while word != 0_u64
            positions << (high | (w * 64 + word.trailing_zeros_count))
            word &= word &- 1_u64
          end
        end
        pos + 8192
      end

      private def u16(data : Bytes, pos : Int32) : Int32
        LE.decode(UInt16, data[pos, 2]).to_i32
      end
    end

    # Puffin container files, which hold deletion vectors and column statistics.
    #
    # ```
    # blob = Arrow::Iceberg::Puffin::Blob.new("my-type", [1], "payload".to_slice)
    # data, _ = Arrow::Iceberg::Puffin.write([blob])
    # Arrow::Iceberg::Puffin.read_blobs(data).map(&.type) # => ["my-type"]
    # ```
    module Puffin
      extend self

      private MAGIC = "PFA1".to_slice
      private LE    = IO::ByteFormat::LittleEndian
      # Largest uncompressed size of a footer or blob that is decompressed.
      private MAX_SIZE = 256_i64 << 20

      # Blob type of deletion vectors.
      DELETION_VECTOR = "deletion-vector-v1"

      # Contents and description of one blob.
      record Blob,
        type : String,
        fields : Array(Int32),
        data : Bytes,
        properties : Hash(String, String) = {} of String => String,
        snapshot_id : Int64 = -1_i64,
        sequence_number : Int64 = -1_i64

      # Location and description of a blob according to the footer of its file.
      record BlobMetadata,
        type : String,
        fields : Array(Int32),
        snapshot_id : Int64,
        sequence_number : Int64,
        offset : Int64,
        length : Int64,
        codec : String?,
        properties : Hash(String, String)

      # Encodes a file holding `blobs`. Returns its contents and the location of every blob.
      def write(blobs : Array(Blob), properties : Hash(String, String) = {"created-by" => "arrow-iceberg"}) : {Bytes, Array(BlobMetadata)}
        io = IO::Memory.new
        io.write(MAGIC)
        entries = blobs.map do |blob|
          offset = io.pos.to_i64
          io.write(blob.data)
          BlobMetadata.new(blob.type, blob.fields, blob.snapshot_id, blob.sequence_number, offset, blob.data.size.to_i64, nil, blob.properties)
        end
        io.write(MAGIC)
        payload = footer_json(entries, properties)
        io << payload
        io.write_bytes(payload.bytesize.to_i32, LE)
        io.write_bytes(0_u32, LE)
        io.write(MAGIC)
        {io.to_slice, entries}
      end

      private def footer_json(entries : Array(BlobMetadata), properties : Hash(String, String)) : String
        JSON.build do |json|
          json.object do
            json.field "blobs" do
              json.array do
                entries.each do |entry|
                  json.object do
                    json.field "type", entry.type
                    json.field "fields", entry.fields
                    json.field "snapshot-id", entry.snapshot_id
                    json.field "sequence-number", entry.sequence_number
                    json.field "offset", entry.offset
                    json.field "length", entry.length
                    json.field "properties", entry.properties unless entry.properties.empty?
                  end
                end
              end
            end
            json.field "properties", properties unless properties.empty?
          end
        end
      end

      # Reads the descriptions of all blobs of the file `data`.
      def read_metadata(data : Bytes) : Array(BlobMetadata)
        corrupt("too short") if data.size < 20
        corrupt("bad magic number") unless data[0, 4] == MAGIC && data[-4, 4] == MAGIC
        size = LE.decode(Int32, data[-12, 4])
        flags = data[-8, 4]
        corrupt("bad footer length") if size < 0 || size.to_i64 + 20 > data.size
        corrupt("unknown flags") if flags[0] > 1 || flags[1..].any?(&.!= 0)
        corrupt("bad footer magic number") unless data[data.size - 16 - size, 4] == MAGIC
        payload = data[data.size - 12 - size, size]
        payload = Lz4Frame.decompress(payload, MAX_SIZE) if flags[0] == 1
        text = String.new(payload)
        corrupt("footer is not UTF-8") unless text.valid_encoding?
        JSON.parse(text).as_h["blobs"].as_a.map { |blob| parse_blob(blob, data.size.to_i64) }
      rescue ex : JSON::ParseException | KeyError | TypeCastError | OverflowError
        raise Error.new("Invalid Puffin file: #{ex.message}", cause: ex)
      end

      # Reads and decompresses all blobs of the file `data`.
      def read_blobs(data : Bytes) : Array(Blob)
        read_metadata(data).map do |meta|
          raw = data[meta.offset.to_i32, meta.length.to_i32]
          contents = case meta.codec
                     when nil    then raw
                     when "lz4"  then Lz4Frame.decompress(raw, MAX_SIZE)
                     when "zstd" then unzstd(raw)
                     else             raise Error.new("Unknown Puffin compression codec #{meta.codec.inspect}")
                     end
          Blob.new(meta.type, meta.fields, contents, meta.properties, meta.snapshot_id, meta.sequence_number)
        end
      end

      private def unzstd(raw : Bytes) : Bytes
        size = zstd_content_size(raw)
        corrupt("blob is too large") if size > MAX_SIZE
        Arrow::Parquet::ZstdCodec.decompress(raw, size.to_i32)
      rescue ex : IndexError | IO::EOFError
        raise Error.new("Invalid Puffin file: truncated Zstandard frame", cause: ex)
      end

      # Uncompressed size, which Puffin requires the frame header to state.
      private def zstd_content_size(raw : Bytes) : UInt64
        corrupt("bad Zstandard magic number") unless LE.decode(UInt32, raw[0, 4]) == 0xFD2FB528_u32
        descriptor = raw[4]
        single_segment = descriptor.bit(5) == 1
        pos = 5 + (single_segment ? 0 : 1) + {0, 1, 2, 4}[descriptor & 3]
        case descriptor >> 6
        when 0
          corrupt("Zstandard frame without content size") unless single_segment
          raw[pos].to_u64
        when 1 then LE.decode(UInt16, raw[pos, 2]).to_u64 + 256
        when 2 then LE.decode(UInt32, raw[pos, 4]).to_u64
        else        LE.decode(UInt64, raw[pos, 8])
        end
      end

      private def parse_blob(blob : JSON::Any, file_size : Int64) : BlobMetadata
        json = blob.as_h
        offset, length = json["offset"].as_i64, json["length"].as_i64
        corrupt("blob lies outside of the file") if offset < 4 || length < 0 || length > file_size || offset > file_size - length
        properties = {} of String => String
        json["properties"]?.try(&.as_h?).try &.each { |k, v| properties[k] = v.as_s }
        BlobMetadata.new(
          json["type"].as_s,
          json["fields"].as_a.map(&.as_i),
          json["snapshot-id"].as_i64,
          json["sequence-number"].as_i64,
          offset,
          length,
          json["compression-codec"]?.try(&.as_s?),
          properties,
        )
      end

      private def corrupt(reason : String) : NoReturn
        raise Error.new("Invalid Puffin file: #{reason}")
      end
    end
  end
end
