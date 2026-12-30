#include "xpress.hpp"

#include "duckdb/common/constants.hpp"
#include "duckdb/common/exception.hpp"

#include <cstring>

#ifdef _MSC_VER
#include <intrin.h>
#endif

namespace duckdb {

namespace {

static constexpr idx_t kXpressMaxBlock = 65535;
static constexpr idx_t kXpressPad = 64;
static constexpr idx_t kXpressFastInputMargin = 384;

static inline uint16_t LoadLE16(const uint8_t *p) {
  uint16_t v;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

static inline uint32_t LoadLE32(const uint8_t *p) {
  uint32_t v;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

static inline uint32_t Clz32(uint32_t x) {
#if defined(__GNUC__) || defined(__clang__)
  return x ? static_cast<uint32_t>(__builtin_clz(x)) : 32u;
#elif defined(_MSC_VER)
  unsigned long index = 0;
  return _BitScanReverse(&index, x) ? (31u - static_cast<uint32_t>(index))
                                    : 32u;
#else
  if (x == 0) {
    return 32u;
  }
  uint32_t n = 0;
  while ((x & 0x80000000u) == 0) {
    x <<= 1;
    n++;
  }
  return n;
#endif
}

static inline void XpressCopyMatch(uint8_t *dst, const uint8_t *src, size_t len,
                                   size_t offset) {
  // Caller guarantees >= kXpressPad bytes of writable padding beyond out_end.
  if (offset >= 16) {
    for (;;) {
      std::memcpy(dst, src, 16);
      dst += 16;
      src += 16;
      if (len <= 16) {
        return;
      }
      len -= 16;
    }
  }
  if (offset >= 8) {
    for (;;) {
      std::memcpy(dst, src, 8);
      dst += 8;
      src += 8;
      if (len <= 8) {
        return;
      }
      len -= 8;
    }
  }
  if (offset == 1) {
    uint64_t v = 0x0101010101010101ULL * src[0];
    for (;;) {
      std::memcpy(dst, &v, 8);
      dst += 8;
      if (len <= 8) {
        return;
      }
      len -= 8;
    }
  }
  if (offset == 2) {
    uint16_t w = LoadLE16(src);
    uint64_t v = static_cast<uint64_t>(w) * 0x0001000100010001ULL;
    for (;;) {
      std::memcpy(dst, &v, 8);
      dst += 8;
      if (len <= 8) {
        return;
      }
      len -= 8;
    }
  }
  if (offset == 4) {
    uint32_t d = LoadLE32(src);
    uint64_t v = (static_cast<uint64_t>(d) << 32) | static_cast<uint64_t>(d);
    for (;;) {
      std::memcpy(dst, &v, 8);
      dst += 8;
      if (len <= 8) {
        return;
      }
      len -= 8;
    }
  }
  // offset in {3, 5, 6, 7}: construct an exact 8-byte repeating pattern and
  // store at stride 'offset' without uninitialized reads.
  uint8_t pat[8];
  for (size_t i = 0; i < 8; i++) {
    pat[i] = src[i % offset];
  }
  uint64_t v;
  std::memcpy(&v, pat, 8);
  for (;;) {
    std::memcpy(dst, &v, 8);
    dst += offset;
    if (len <= offset) {
      return;
    }
    len -= offset;
  }
}

static void DecompressXpressLz77BlockTail(const uint8_t *in,
                                          const uint8_t *in_end, uint8_t *out,
                                          const uint8_t *out_begin,
                                          uint8_t *out_end,
                                          const uint8_t *half) {
  while (out < out_end) {
    if (static_cast<size_t>(in_end - in) < 4) {
      throw IOException("XPRESS payload ended unexpectedly");
    }
    uint32_t flags = LoadLE32(in);
    in += 4;

    for (int bit = 31; bit >= 0 && out < out_end; bit--) {
      if ((flags & (uint32_t(1) << bit)) == 0) {
        if (in >= in_end) {
          throw IOException("XPRESS literal exceeded compressed block");
        }
        *out++ = *in++;
        continue;
      }

      if (static_cast<size_t>(in_end - in) < 2) {
        throw IOException("XPRESS payload ended unexpectedly");
      }
      uint16_t match_bytes = LoadLE16(in);
      in += 2;
      size_t match_length = match_bytes & 0x7u;
      size_t match_offset = static_cast<size_t>(match_bytes >> 3) + 1;
      if (match_length == 7) {
        if (!half) {
          if (in >= in_end) {
            throw IOException("XPRESS match length exceeded compressed block");
          }
          match_length = *in & 0x0Fu;
          half = in++;
        } else {
          match_length = *half >> 4;
          half = nullptr;
        }
        if (match_length == 15) {
          if (in >= in_end) {
            throw IOException("XPRESS extended match length missing");
          }
          match_length = *in++;
          if (match_length == 255) {
            if (static_cast<size_t>(in_end - in) < 2) {
              throw IOException("XPRESS payload ended unexpectedly");
            }
            match_length = LoadLE16(in);
            in += 2;
            if (match_length == 0) {
              if (static_cast<size_t>(in_end - in) < 4) {
                throw IOException("XPRESS payload ended unexpectedly");
              }
              match_length = LoadLE32(in);
              in += 4;
            }
            if (match_length < 22) {
              throw IOException("XPRESS extended match length was invalid");
            }
            match_length -= 22;
          }
          match_length += 15;
        }
        match_length += 7;
      }
      match_length += 3;

      if (match_offset == 0 ||
          match_offset > static_cast<size_t>(out - out_begin)) {
        throw IOException("XPRESS match offset was invalid");
      }
      if (match_length > static_cast<size_t>(out_end - out)) {
        throw IOException("XPRESS match exceeded expected block size");
      }
      XpressCopyMatch(out, out - match_offset, match_length, match_offset);
      out += match_length;
    }
  }
}

static void DecompressXpressLz77BlockFast(const uint8_t *in, size_t in_size,
                                          uint8_t *out, size_t out_size) {
  if (out_size == 0) {
    return;
  }

  const uint8_t *const in_end = in + in_size;
  const uint8_t *const out_begin = out;
  uint8_t *const out_end = out + out_size;
  const uint8_t *half = nullptr;

  while (static_cast<size_t>(in_end - in) >= kXpressFastInputMargin &&
         out < out_end) {
    uint32_t flags = LoadLE32(in);
    in += 4;

    uint32_t flagged = flags >> 31;
    flags = (flags << 1) | 1u; // sentinel bit at bit 0

    do {
      if (!flagged) {
        uint32_t n = Clz32(flags) + 1;
        size_t remaining = static_cast<size_t>(out_end - out);
        if (n > remaining) {
          std::memcpy(out, in, remaining);
          return;
        }
        std::memcpy(out, in, 16);
        if (n > 16) {
          std::memcpy(out + 16, in + 16, 16);
        }
        out += n;
        in += n;
        flagged = 1;
        flags = static_cast<uint32_t>(static_cast<uint64_t>(flags) << n);
      } else {
        uint16_t sym = LoadLE16(in);
        in += 2;
        size_t offset = static_cast<size_t>(sym >> 3) + 1;
        size_t len = sym & 7u;

        if (len == 7) {
          uint32_t nibble;
          if (half) {
            nibble = *half >> 4;
            half = nullptr;
          } else {
            uint8_t b = *in;
            half = in++;
            nibble = b & 0x0Fu;
          }
          len = nibble;
          if (len == 15) {
            len = *in++;
            if (len == 255) {
              len = LoadLE16(in);
              in += 2;
              if (len == 0) {
                len = LoadLE32(in);
                in += 4;
              }
              if (len < 22) {
                throw IOException("XPRESS extended match length was invalid");
              }
              len -= 22;
            }
            len += 15;
          }
          len += 7;
        }
        len += 3;

        if (offset > static_cast<size_t>(out - out_begin)) {
          throw IOException("XPRESS match offset was invalid");
        }
        if (len > static_cast<size_t>(out_end - out)) {
          throw IOException("XPRESS match exceeded expected block size");
        }
        XpressCopyMatch(out, out - offset, len, offset);
        out += len;

        flagged = flags >> 31;
        flags <<= 1;
      }

      if (out >= out_end) {
        return;
      }
    } while (flags != 0);
  }

  DecompressXpressLz77BlockTail(in, in_end, out, out_begin, out_end, half);
}

static bool IsTrailingContinuationByte(const uint8_t *data, idx_t remaining,
                                       idx_t decompressed_bytes) {
  return remaining == 1 && decompressed_bytes > 0 &&
         (data[0] == 0x00 || data[0] == 0x01);
}

} // namespace

std::string DecompressXpressLz77Framed(const std::string &compressed) {
  static constexpr idx_t kMaxTotalDecompressedBytes =
      512ULL * 1024ULL * 1024ULL;
  auto *input = reinterpret_cast<const uint8_t *>(compressed.data());
  auto input_size = static_cast<idx_t>(compressed.size());
  if (input_size == 0) {
    return std::string();
  }

  // Pass 1: validate frame headers and compute exact total decompressed size.
  idx_t total_original = 0;
  idx_t scan_pos = 0;
  while (scan_pos < input_size) {
    auto remaining = input_size - scan_pos;
    if (IsTrailingContinuationByte(input + scan_pos, remaining,
                                   total_original)) {
      break;
    }
    if (remaining < 8) {
      throw IOException("XPRESS payload ended unexpectedly");
    }
    auto original_size = LoadLE32(input + scan_pos);
    auto compressed_size = LoadLE32(input + scan_pos + 4);
    scan_pos += 8;
    if (original_size == 0xFFFFFFFFu && compressed_size == 0xFFFFFFFFu) {
      break;
    }
    if (original_size > kXpressMaxBlock || compressed_size > kXpressMaxBlock) {
      throw IOException("XPRESS block sizes must not exceed 65535 bytes");
    }
    bool is_raw = !(compressed_size > 0 && compressed_size < original_size);
    idx_t wire_size = is_raw ? original_size : compressed_size;
    if (wire_size > input_size - scan_pos) {
      throw IOException("XPRESS block exceeded payload size");
    }
    if (original_size > kMaxTotalDecompressedBytes - total_original) {
      throw IOException("XPRESS decompressed payload exceeded safety limit");
    }
    total_original += original_size;
    scan_pos += wire_size;
  }

  if (total_original == 0) {
    return std::string();
  }

  // Pass 2: single allocation (+ kXpressPad tail pad) and direct block decode.
  std::string output;
  output.resize(total_original + kXpressPad);
  auto *out_base = reinterpret_cast<uint8_t *>(&output[0]);
  idx_t out_pos = 0;
  idx_t input_pos = 0;
  while (input_pos < input_size) {
    auto remaining = input_size - input_pos;
    if (IsTrailingContinuationByte(input + input_pos, remaining, out_pos)) {
      break;
    }
    auto original_size = LoadLE32(input + input_pos);
    auto compressed_size = LoadLE32(input + input_pos + 4);
    input_pos += 8;
    if (original_size == 0xFFFFFFFFu && compressed_size == 0xFFFFFFFFu) {
      break;
    }
    bool is_raw = !(compressed_size > 0 && compressed_size < original_size);
    idx_t wire_size = is_raw ? original_size : compressed_size;
    if (is_raw) {
      if (original_size > 0) {
        std::memcpy(out_base + out_pos, input + input_pos, original_size);
      }
    } else {
      DecompressXpressLz77BlockFast(input + input_pos, compressed_size,
                                    out_base + out_pos, original_size);
    }
    out_pos += original_size;
    input_pos += wire_size;
  }
  output.resize(total_original);
  return output;
}

bool XpressLz77FrameStream::Feed(
    const_data_ptr_t data, idx_t size,
    const std::function<bool(const_data_ptr_t, idx_t)> &on_decompressed) {
  if (seen_end_sentinel) {
    return true;
  }
  if (size > 0) {
    if (read_offset == buffer.size()) {
      buffer.clear();
      read_offset = 0;
    }
    auto old_size = buffer.size();
    auto need = old_size + size;
    if (need > buffer.capacity()) {
      buffer.reserve(MaxValue<idx_t>(need, buffer.capacity() * 2));
    }
    buffer.resize(need);
    std::memcpy(buffer.data() + old_size, data, size);
  }

  while (buffer.size() - read_offset >= FRAME_HEADER_SIZE) {
    auto *input = buffer.data() + read_offset;
    auto original_size = LoadLE32(input);
    auto compressed_size = LoadLE32(input + 4);
    if (original_size == 0xFFFFFFFFu && compressed_size == 0xFFFFFFFFu) {
      read_offset += FRAME_HEADER_SIZE;
      seen_end_sentinel = true;
      break;
    }
    if (original_size > MAX_BLOCK_SIZE || compressed_size > MAX_BLOCK_SIZE) {
      throw IOException("XPRESS block sizes must not exceed 65535 bytes");
    }
    bool is_raw = !(compressed_size > 0 && compressed_size < original_size);
    idx_t wire_size = is_raw ? original_size : compressed_size;
    auto frame_size = FRAME_HEADER_SIZE + wire_size;
    if (buffer.size() - read_offset < frame_size) {
      break;
    }

    auto *frame_payload = input + FRAME_HEADER_SIZE;
    const uint8_t *emit_ptr = nullptr;
    if (is_raw) {
      emit_ptr = frame_payload;
    } else {
      if (frame_out.size() < MAX_BLOCK_SIZE + OUTPUT_PAD_SIZE) {
        frame_out.resize(MAX_BLOCK_SIZE + OUTPUT_PAD_SIZE);
      }
      DecompressXpressLz77BlockFast(frame_payload, compressed_size,
                                    frame_out.data(), original_size);
      emit_ptr = frame_out.data();
    }
    read_offset += frame_size;
    decompressed_bytes += original_size;
    if (original_size > 0 &&
        !on_decompressed(const_data_ptr_cast(emit_ptr), original_size)) {
      CompactIfNeeded();
      return false;
    }
  }
  CompactIfNeeded();
  return true;
}

void XpressLz77FrameStream::Finish() const {
  auto remaining = BufferedBytes();
  if (remaining == 0) {
    return;
  }
  if (seen_end_sentinel && remaining <= 1) {
    return;
  }
  if (IsTrailingContinuationByte(buffer.data() + read_offset, remaining,
                                 decompressed_bytes)) {
    return;
  }
  throw IOException("XPRESS payload ended unexpectedly");
}

idx_t XpressLz77FrameStream::BufferedBytes() const {
  return buffer.size() - read_offset;
}

idx_t XpressLz77FrameStream::DecompressedBytes() const {
  return decompressed_bytes;
}

void XpressLz77FrameStream::CompactIfNeeded() {
  if (read_offset == 0) {
    return;
  }
  if (read_offset == buffer.size()) {
    buffer.clear();
    read_offset = 0;
    return;
  }
  if (read_offset >= 65536 || read_offset * 2 >= buffer.size()) {
    auto remaining = buffer.size() - read_offset;
    std::memmove(buffer.data(), buffer.data() + read_offset, remaining);
    buffer.resize(remaining);
    read_offset = 0;
  }
}

} // namespace duckdb
