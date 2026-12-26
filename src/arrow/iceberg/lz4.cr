require "./errors"

module Arrow
  module Iceberg
    # :nodoc:
    # Decoder of LZ4 frames, which Puffin files use for footers and blobs. Checksums are
    # skipped; the contents are validated by their own parsers.
    module Lz4Frame
      extend self

      private MAGIC = 0x184D2204_u32
      private LE    = IO::ByteFormat::LittleEndian

      # Decompresses the single frame `src`, refusing to produce more than `limit` bytes.
      def decompress(src : Bytes, limit : Int64) : Bytes
        corrupt("bad magic number") unless LE.decode(UInt32, src[0, 4]) == MAGIC
        flags = src[4]
        corrupt("unsupported version") unless flags >> 6 == 1
        corrupt("dictionaries are not supported") if flags.bit(0) == 1
        pos = 6
        expected : UInt64? = nil
        if flags.bit(3) == 1
          expected = LE.decode(UInt64, src[pos, 8])
          corrupt("too large") if expected > limit
          pos += 8
        end
        pos += 1 # header checksum
        output = [] of UInt8
        loop do
          header = LE.decode(UInt32, src[pos, 4])
          pos += 4
          break if header == 0
          block = src[pos, (header & 0x7FFF_FFFF).to_i32]
          pos += block.size
          if header.bit(31) == 1
            corrupt("too large") if output.size + block.size > limit
            block.each { |byte| output << byte }
          else
            decode_block(block, output, limit)
          end
          pos += 4 if flags.bit(4) == 1
        end
        corrupt("produced #{output.size} bytes, expected #{expected}") if expected && expected != output.size
        Slice.new(output.to_unsafe, output.size).dup
      rescue ex : IndexError | OverflowError | IO::EOFError
        raise Error.new("Invalid LZ4 frame: truncated", cause: ex)
      end

      private def decode_block(src : Bytes, output : Array(UInt8), limit : Int64) : Nil
        pos = 0
        while pos < src.size
          token = src[pos]
          pos += 1
          literals, pos = read_length(src, pos, token >> 4)
          corrupt("too large") if output.size.to_i64 + literals > limit
          src[pos, literals].each { |byte| output << byte }
          pos += literals
          break if pos == src.size
          distance = LE.decode(UInt16, src[pos, 2]).to_i32
          pos += 2
          length, pos = read_length(src, pos, token & 15)
          length += 4
          corrupt("bad match distance") if distance == 0 || distance > output.size
          corrupt("too large") if output.size.to_i64 + length > limit
          length.times { output << output[output.size - distance] }
        end
      end

      private def read_length(src : Bytes, pos : Int32, nibble : UInt8) : {Int32, Int32}
        length = nibble.to_i32
        return {length, pos} if nibble < 15
        loop do
          byte = src[pos]
          pos += 1
          length += byte
          return {length, pos} if byte < 255
        end
      end

      private def corrupt(reason : String) : NoReturn
        raise Error.new("Invalid LZ4 frame: #{reason}")
      end
    end
  end
end
