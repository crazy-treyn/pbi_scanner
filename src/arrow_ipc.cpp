#include "arrow_ipc.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"

#include <cstring>

namespace duckdb {

namespace {

static constexpr idx_t kLz4Pad = 64;
static constexpr uint32_t kArrowIpcContinuation = 0xFFFFFFFFu;
static constexpr uint32_t kLz4FrameMagic = 0x184D2204u;
static constexpr idx_t kMaxArrowMetadataSize = 32U * 1024U * 1024U;
static constexpr idx_t kMaxArrowBodySize = 512U * 1024U * 1024U;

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

static inline int32_t LoadLEI32(const uint8_t *p) {
  return static_cast<int32_t>(LoadLE32(p));
}

static inline uint64_t LoadLE64(const uint8_t *p) {
  uint64_t v;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

static inline int64_t LoadLEI64(const uint8_t *p) {
  return static_cast<int64_t>(LoadLE64(p));
}

static inline idx_t Align8(idx_t v) { return (v + 7u) & ~idx_t(7u); }

//! Keeps zero-copy decompressed Arrow buffers alive as long as any DuckDB
//! Vector (or slice/flatten derivative) references them.
struct OwnedArrowBufferHolder : public AuxiliaryDataHolder {
  explicit OwnedArrowBufferHolder(std::shared_ptr<std::vector<uint8_t>> buf_p)
      : buf(std::move(buf_p)) {}
  idx_t GetAllocationSize() const override { return buf ? buf->size() : 0; }
  std::shared_ptr<std::vector<uint8_t>> buf;
};

static inline void Lz4CopyMatch(uint8_t *dst, const uint8_t *src, size_t len,
                                size_t offset) {
  // Caller guarantees >= kLz4Pad writable padding bytes beyond out_end.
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

static size_t DecompressLz4Block(const uint8_t *in, size_t in_size,
                                 uint8_t *out, uint8_t *out_history_begin,
                                 uint8_t *out_end) {
  const uint8_t *const in_end = in + in_size;
  uint8_t *const out_start = out;

  while (in < in_end) {
    uint8_t token = *in++;
    size_t lit_len = token >> 4;
    if (lit_len == 15) {
      uint8_t b = 255;
      while (b == 255) {
        if (in >= in_end) {
          throw IOException("Arrow LZ4 block truncated in literal length");
        }
        b = *in++;
        lit_len += b;
      }
    }
    if (static_cast<size_t>(in_end - in) < lit_len) {
      throw IOException("Arrow LZ4 block literal exceeded input size");
    }
    if (static_cast<size_t>(out_end - out) < lit_len) {
      throw IOException("Arrow LZ4 block literal exceeded output buffer");
    }
    if (lit_len > 0) {
      std::memcpy(out, in, lit_len);
      in += lit_len;
      out += lit_len;
    }
    if (in == in_end) {
      break; // Last sequence has literals only
    }
    if (static_cast<size_t>(in_end - in) < 2) {
      throw IOException("Arrow LZ4 block truncated in match offset");
    }
    size_t offset = LoadLE16(in);
    in += 2;
    if (offset == 0 || offset > static_cast<size_t>(out - out_history_begin)) {
      throw IOException("Arrow LZ4 block invalid match offset");
    }
    size_t match_len = static_cast<size_t>(token & 0x0Fu) + 4;
    if ((token & 0x0Fu) == 15) {
      uint8_t b = 255;
      while (b == 255) {
        if (in >= in_end) {
          throw IOException("Arrow LZ4 block truncated in match length");
        }
        b = *in++;
        match_len += b;
      }
    }
    if (static_cast<size_t>(out_end - out) < match_len) {
      throw IOException("Arrow LZ4 block match exceeded output buffer");
    }
    Lz4CopyMatch(out, out - offset, match_len, offset);
    out += match_len;
  }
  return static_cast<size_t>(out - out_start);
}

static std::vector<uint8_t> DecompressLz4Frame(const uint8_t *in, idx_t in_size,
                                               idx_t uncompressed_len) {
  if (in_size < 7) {
    throw IOException("Arrow LZ4_FRAME payload too small");
  }
  uint32_t magic = LoadLE32(in);
  if (magic != kLz4FrameMagic) {
    throw IOException("Arrow LZ4_FRAME invalid magic 0x%08x", magic);
  }
  uint8_t flg = in[4];
  if ((flg & 0xC0u) != 0x40u) {
    throw IOException("Arrow LZ4_FRAME unsupported version in FLG 0x%02x", flg);
  }
  if ((flg & 0x02u) != 0) {
    throw IOException("Arrow LZ4_FRAME invalid reserved bit in FLG 0x%02x",
                      flg);
  }
  uint8_t bd = in[5];
  uint8_t block_max_code = (bd >> 4) & 0x07u;
  if ((bd & 0x8Fu) != 0 || block_max_code < 4 || block_max_code > 7) {
    throw IOException("Arrow LZ4_FRAME invalid BD byte 0x%02x", bd);
  }
  bool block_indep = (flg & 0x20u) != 0;
  bool block_checksum = (flg & 0x10u) != 0;
  bool content_size_flag = (flg & 0x08u) != 0;
  bool content_checksum = (flg & 0x04u) != 0;
  bool dict_id_flag = (flg & 0x01u) != 0;
  if (dict_id_flag) {
    throw IOException("Arrow LZ4_FRAME dictionary id frames are not supported");
  }

  idx_t pos = 6; // magic(4) + FLG(1) + BD(1)
  if (content_size_flag) {
    if (in_size - pos < 8) {
      throw IOException("Arrow LZ4_FRAME truncated content size");
    }
    uint64_t declared_size = LoadLE64(in + pos);
    if (declared_size != static_cast<uint64_t>(uncompressed_len)) {
      throw IOException("Arrow LZ4_FRAME content size %llu does not match "
                        "expected %llu",
                        static_cast<unsigned long long>(declared_size),
                        static_cast<unsigned long long>(uncompressed_len));
    }
    pos += 8;
  }
  if (pos >= in_size) {
    throw IOException("Arrow LZ4_FRAME missing header checksum");
  }
  pos += 1; // Header checksum byte (HC)

  std::vector<uint8_t> out(uncompressed_len + kLz4Pad);
  uint8_t *out_begin = out.data();
  uint8_t *out_ptr = out_begin;
  uint8_t *out_end = out_begin + uncompressed_len;

  while (true) {
    if (in_size - pos < 4) {
      throw IOException("Arrow LZ4_FRAME truncated block header");
    }
    uint32_t block_hdr = LoadLE32(in + pos);
    pos += 4;
    if (block_hdr == 0) {
      break; // EndMark
    }
    bool is_uncompressed = (block_hdr & 0x80000000u) != 0;
    idx_t block_size = block_hdr & 0x7FFFFFFFu;
    if (in_size - pos < block_size) {
      throw IOException("Arrow LZ4_FRAME truncated block body");
    }
    if (is_uncompressed) {
      if (static_cast<idx_t>(out_end - out_ptr) < block_size) {
        throw IOException("Arrow LZ4_FRAME uncompressed block overflow");
      }
      if (block_size > 0) {
        std::memcpy(out_ptr, in + pos, block_size);
        out_ptr += block_size;
      }
    } else {
      uint8_t *hist_begin = block_indep ? out_ptr : out_begin;
      size_t produced = DecompressLz4Block(in + pos, block_size, out_ptr,
                                           hist_begin, out_end);
      out_ptr += produced;
    }
    pos += block_size;
    if (block_checksum) {
      if (in_size - pos < 4) {
        throw IOException("Arrow LZ4_FRAME truncated block checksum");
      }
      pos += 4;
    }
  }
  if (content_checksum) {
    if (in_size - pos < 4) {
      throw IOException("Arrow LZ4_FRAME truncated content checksum");
    }
    pos += 4;
  }
  if (pos != in_size) {
    throw IOException("Arrow LZ4_FRAME has %llu unexpected trailing bytes",
                      static_cast<unsigned long long>(in_size - pos));
  }
  if (static_cast<idx_t>(out_ptr - out_begin) != uncompressed_len) {
    throw IOException("Arrow LZ4_FRAME produced %llu bytes, expected %llu",
                      static_cast<unsigned long long>(out_ptr - out_begin),
                      static_cast<unsigned long long>(uncompressed_len));
  }
  out.resize(uncompressed_len);
  return out;
}

// ============================================================================
// Bounds-checked minimal FlatBuffers reader (Schema.fbs / Message.fbs)
// ============================================================================

struct FbView {
  const uint8_t *data = nullptr;
  idx_t size = 0;

  void Check(idx_t off, idx_t n) const {
    if (off > size || n > size - off) {
      throw IOException("Arrow FlatBuffers out-of-bounds read at offset %llu",
                        static_cast<unsigned long long>(off));
    }
  }
  uint8_t U8(idx_t off) const {
    Check(off, 1);
    return data[off];
  }
  uint16_t U16(idx_t off) const {
    Check(off, 2);
    return LoadLE16(data + off);
  }
  int16_t I16(idx_t off) const { return static_cast<int16_t>(U16(off)); }
  uint32_t U32(idx_t off) const {
    Check(off, 4);
    return LoadLE32(data + off);
  }
  int32_t I32(idx_t off) const { return static_cast<int32_t>(U32(off)); }
  int64_t I64(idx_t off) const {
    Check(off, 8);
    return LoadLEI64(data + off);
  }
};

struct FbTable {
  FbView view;
  idx_t pos = 0;
  idx_t vtable = 0;
  uint16_t vtable_size = 0;
  uint16_t obj_size = 0;

  bool Valid() const { return view.data != nullptr && vtable_size >= 4; }

  static FbTable FromPos(FbView view, idx_t table_pos) {
    FbTable t;
    t.view = view;
    t.pos = table_pos;
    int32_t soff = view.I32(table_pos);
    if (soff < 0) {
      if (static_cast<idx_t>(-int64_t(soff)) > view.size - table_pos) {
        throw IOException("Arrow FlatBuffers invalid negative vtable offset");
      }
      t.vtable = table_pos + static_cast<idx_t>(-int64_t(soff));
    } else {
      if (static_cast<idx_t>(soff) > table_pos) {
        throw IOException("Arrow FlatBuffers invalid vtable offset");
      }
      t.vtable = table_pos - static_cast<idx_t>(soff);
    }
    t.vtable_size = view.U16(t.vtable);
    t.obj_size = view.U16(t.vtable + 2);
    if (t.vtable_size < 4 || (t.vtable_size % 2) != 0) {
      throw IOException("Arrow FlatBuffers invalid vtable size");
    }
    if (t.obj_size < 4) {
      throw IOException("Arrow FlatBuffers inline object too small");
    }
    view.Check(t.vtable, t.vtable_size);
    view.Check(t.pos, t.obj_size);
    return t;
  }

  static FbTable Root(const uint8_t *data, idx_t size) {
    FbView v{data, size};
    idx_t root_off = v.U32(0);
    return FromPos(v, root_off);
  }

  idx_t FieldPos(idx_t field_idx, idx_t width = 1) const {
    idx_t slot = 4 + field_idx * 2;
    if (slot + 2 > vtable_size) {
      return 0;
    }
    uint16_t rel = view.U16(vtable + slot);
    if (rel == 0) {
      return 0;
    }
    if (rel >= obj_size || width > static_cast<idx_t>(obj_size) - rel) {
      throw IOException("Arrow FlatBuffers field offset exceeds inline object");
    }
    return pos + rel;
  }

  bool HasField(idx_t field_idx) const { return FieldPos(field_idx, 1) != 0; }

  uint8_t GetU8(idx_t field_idx, uint8_t def = 0) const {
    idx_t p = FieldPos(field_idx, 1);
    return p ? view.U8(p) : def;
  }
  bool GetBool(idx_t field_idx, bool def = false) const {
    idx_t p = FieldPos(field_idx, 1);
    return p ? (view.U8(p) != 0) : def;
  }
  int16_t GetI16(idx_t field_idx, int16_t def = 0) const {
    idx_t p = FieldPos(field_idx, 2);
    return p ? view.I16(p) : def;
  }
  int32_t GetI32(idx_t field_idx, int32_t def = 0) const {
    idx_t p = FieldPos(field_idx, 4);
    return p ? view.I32(p) : def;
  }
  int64_t GetI64(idx_t field_idx, int64_t def = 0) const {
    idx_t p = FieldPos(field_idx, 8);
    return p ? view.I64(p) : def;
  }

  std::string GetString(idx_t field_idx) const {
    idx_t p = FieldPos(field_idx, 4);
    if (!p) {
      return std::string();
    }
    idx_t s_pos = p + view.U32(p);
    int32_t slen = view.I32(s_pos);
    if (slen < 0) {
      throw IOException("Arrow FlatBuffers negative string length");
    }
    view.Check(s_pos + 4, static_cast<idx_t>(slen));
    return std::string(reinterpret_cast<const char *>(view.data + s_pos + 4),
                       static_cast<idx_t>(slen));
  }

  FbTable GetTable(idx_t field_idx) const {
    idx_t p = FieldPos(field_idx, 4);
    if (!p) {
      return FbTable();
    }
    idx_t target = p + view.U32(p);
    return FromPos(view, target);
  }

  struct VecInfo {
    idx_t count = 0;
    idx_t data_pos = 0;
  };

  VecInfo GetVector(idx_t field_idx, idx_t elem_size = 4) const {
    idx_t p = FieldPos(field_idx, 4);
    if (!p) {
      return VecInfo{};
    }
    idx_t v_pos = p + view.U32(p);
    int32_t cnt = view.I32(v_pos);
    if (cnt < 0) {
      throw IOException("Arrow FlatBuffers negative vector count");
    }
    idx_t count = static_cast<idx_t>(cnt);
    idx_t data_pos = v_pos + 4;
    if (data_pos > view.size || elem_size == 0 ||
        count > (view.size - data_pos) / elem_size) {
      throw IOException("Arrow FlatBuffers vector count exceeds metadata size");
    }
    return VecInfo{count, data_pos};
  }

  FbTable GetTableVectorElem(const VecInfo &vec, idx_t i) const {
    idx_t elem_pos = vec.data_pos + i * 4;
    idx_t target = elem_pos + view.U32(elem_pos);
    return FromPos(view, target);
  }
};

static std::unordered_map<std::string, std::string>
ReadKeyValueMetadata(const FbTable &table, idx_t field_idx) {
  std::unordered_map<std::string, std::string> out;
  auto vec = table.GetVector(field_idx);
  for (idx_t i = 0; i < vec.count; i++) {
    auto kv = table.GetTableVectorElem(vec, i);
    auto k = kv.GetString(0);
    auto v = kv.GetString(1);
    if (!k.empty()) {
      out[k] = std::move(v);
    }
  }
  return out;
}

static inline bool BitIsSet(const uint8_t *bitmap, idx_t bit_idx) {
  return (bitmap[bit_idx >> 3] & (1u << (bit_idx & 7u))) != 0;
}

static void ApplyArrowValidityToVector(Vector &vec, const uint8_t *bitmap,
                                       idx_t bitmap_bytes, int64_t null_count,
                                       idx_t length, idx_t alloc_len,
                                       bool append_null_sentinel) {
  auto &mask = FlatVector::ValidityMutable(vec);
  if (length > 0 && null_count != 0) {
    if (!bitmap || bitmap_bytes == 0) {
      if (null_count == static_cast<int64_t>(length)) {
        mask.SetAllInvalid(alloc_len);
        return;
      }
      throw IOException("Arrow validity bitmap missing for column with "
                        "null_count=%lld",
                        static_cast<long long>(null_count));
    }
    idx_t required_bytes = (length + 7u) >> 3;
    if (bitmap_bytes < required_bytes) {
      throw IOException("Arrow validity bitmap truncated (have %llu bytes, "
                        "need %llu)",
                        static_cast<unsigned long long>(bitmap_bytes),
                        static_cast<unsigned long long>(required_bytes));
    }
    idx_t full_bytes = length >> 3;
    bool any_null = false;
    for (idx_t i = 0; i < full_bytes; i++) {
      if (bitmap[i] != 0xFFu) {
        any_null = true;
        break;
      }
    }
    if (!any_null) {
      for (idx_t i = full_bytes * 8; i < length; i++) {
        if (!BitIsSet(bitmap, i)) {
          any_null = true;
          break;
        }
      }
    }
    if (any_null) {
      mask.Initialize(alloc_len);
      if (full_bytes > 0) {
        std::memcpy(mask.GetData(), bitmap, full_bytes);
      }
      for (idx_t i = full_bytes * 8; i < length; i++) {
        if (!BitIsSet(bitmap, i)) {
          mask.SetInvalid(i);
        }
      }
    }
  }
  if (append_null_sentinel) {
    if (!mask.IsMaskSet()) {
      mask.Initialize(alloc_len);
    }
    mask.SetInvalid(length);
  }
}

static int64_t ScaleTimeToMicros(int64_t v, int16_t unit) {
  switch (unit) {
  case 0: // SECOND
    if (v > NumericLimits<int64_t>::Maximum() / 1000000LL ||
        v < NumericLimits<int64_t>::Minimum() / 1000000LL) {
      throw IOException("Arrow temporal SECOND value overflow");
    }
    return v * 1000000LL;
  case 1: // MILLISECOND
    if (v > NumericLimits<int64_t>::Maximum() / 1000LL ||
        v < NumericLimits<int64_t>::Minimum() / 1000LL) {
      throw IOException("Arrow temporal MILLISECOND value overflow");
    }
    return v * 1000LL;
  case 2: // MICROSECOND
    return v;
  case 3: { // NANOSECOND (floor division toward -infinity)
    int64_t q = v / 1000LL;
    int64_t r = v % 1000LL;
    return (r < 0) ? (q - 1) : q;
  }
  default:
    throw IOException("Arrow unsupported temporal unit %d",
                      static_cast<int>(unit));
  }
}

} // namespace

std::vector<uint8_t> DecompressLz4FrameForTesting(const std::string &frame,
                                                  idx_t uncompressed_len) {
  return DecompressLz4Frame(reinterpret_cast<const uint8_t *>(frame.data()),
                            frame.size(), uncompressed_len);
}

ArrowIpcStreamDecoder::ArrowIpcStreamDecoder(
    OnSchemaFn on_schema_p, OnChunkFn on_chunk_p, ShouldStopFn should_stop_p,
    bool schema_only_p, const std::vector<XmlaColumn> *expected_columns_p)
    : on_schema(std::move(on_schema_p)), on_chunk(std::move(on_chunk_p)),
      should_stop(std::move(should_stop_p)), schema_only(schema_only_p) {
  if (expected_columns_p) {
    expected_columns = *expected_columns_p;
    has_expected_columns = true;
  }
}

ArrowIpcStreamDecoder::DecompressedBuffer
ArrowIpcStreamDecoder::ReadBufferSlice(const uint8_t *body, idx_t body_size,
                                       int64_t offset, int64_t length,
                                       bool compressed, uint8_t codec) {
  DecompressedBuffer result;
  if (length <= 0) {
    return result;
  }
  if (offset < 0 || static_cast<idx_t>(offset) > body_size ||
      static_cast<idx_t>(length) > body_size - static_cast<idx_t>(offset)) {
    throw IOException("Arrow RecordBatch buffer slice out of bounds");
  }
  const uint8_t *slice = body + offset;
  idx_t slice_len = static_cast<idx_t>(length);
  if (!compressed) {
    auto copy =
        std::make_shared<std::vector<uint8_t>>(slice, slice + slice_len);
    result.ptr = copy->data();
    result.size = copy->size();
    result.data = std::move(copy);
    return result;
  }
  if (codec != 0) {
    throw IOException("Arrow unsupported BodyCompression codec %u (expected "
                      "LZ4_FRAME=0)",
                      static_cast<unsigned int>(codec));
  }
  if (slice_len < 8) {
    throw IOException("Arrow compressed buffer shorter than 8-byte length "
                      "prefix");
  }
  int64_t uncomp_len = LoadLEI64(slice);
  if (uncomp_len == 0) {
    return result;
  }
  if (uncomp_len == -1) {
    // Explicitly uncompressed payload after the 8-byte sentinel.
    auto copy =
        std::make_shared<std::vector<uint8_t>>(slice + 8, slice + slice_len);
    result.ptr = copy->data();
    result.size = copy->size();
    result.data = std::move(copy);
    return result;
  }
  if (uncomp_len < 0 || static_cast<idx_t>(uncomp_len) > kMaxArrowBodySize) {
    throw IOException(
        "Arrow invalid compressed buffer uncompressed length %lld",
        static_cast<long long>(uncomp_len));
  }
  auto vec = std::make_shared<std::vector<uint8_t>>(DecompressLz4Frame(
      slice + 8, slice_len - 8, static_cast<idx_t>(uncomp_len)));
  result.ptr = vec->data();
  result.size = vec->size();
  result.data = std::move(vec);
  return result;
}

void ArrowIpcStreamDecoder::HandleSchemaMessage(const uint8_t *meta,
                                                idx_t meta_size) {
  auto msg = FbTable::Root(meta, meta_size);
  auto schema = msg.GetTable(2);
  if (!schema.Valid()) {
    throw IOException("Arrow Schema message missing Schema header");
  }

  // Inspect schema custom_metadata for Power BI IsError / IsExecMetrics.
  auto kv = ReadKeyValueMetadata(schema, 2);
  auto err_it = kv.find("IsError");
  if (err_it != kv.end() && StringUtil::CIEquals(err_it->second, "true")) {
    is_error_stream = true;
    auto fc = kv.find("FaultCode");
    if (fc != kv.end()) {
      fault_code = fc->second;
    }
    auto fs = kv.find("FaultString");
    if (fs != kv.end()) {
      fault_string = fs->second;
    }
    skip_stream = true;
    return;
  }
  auto met_it = kv.find("IsExecMetrics");
  if (met_it != kv.end() && StringUtil::CIEquals(met_it->second, "true")) {
    is_metrics_stream = true;
    skip_stream = true;
    return;
  }

  skip_stream = false;
  dictionaries.clear();

  // Recursive FlatBuffers Field parser with depth cap.
  static constexpr idx_t kMaxFieldDepth = 64;
  std::function<ArrowField(const FbTable &, idx_t)> parse_field =
      [&](const FbTable &ft, idx_t depth) -> ArrowField {
    if (depth >= kMaxFieldDepth) {
      throw IOException("Arrow schema field nesting depth exceeded limit");
    }
    ArrowField f;
    f.name = ft.GetString(0);
    f.nullable = ft.GetBool(1, true);
    uint8_t type_type = ft.GetU8(2, 0);
    auto type_tbl = ft.GetTable(3);

    switch (type_type) {
    case 1: // Null
      f.type_kind = ArrowTypeKind::NULL_TYPE;
      f.duckdb_type = LogicalType::VARCHAR;
      break;
    case 2: // Int
      f.bit_width = type_tbl.Valid() ? type_tbl.GetI32(0, 64) : 64;
      f.is_signed = type_tbl.Valid() ? type_tbl.GetBool(1, false) : true;
      if (f.bit_width != 8 && f.bit_width != 16 && f.bit_width != 32 &&
          f.bit_width != 64) {
        f.type_kind = ArrowTypeKind::UNSUPPORTED;
        break;
      }
      f.type_kind = ArrowTypeKind::INT;
      if (f.is_signed) {
        if (f.bit_width == 8) {
          f.duckdb_type = LogicalType::TINYINT;
        } else if (f.bit_width == 16) {
          f.duckdb_type = LogicalType::SMALLINT;
        } else if (f.bit_width == 32) {
          f.duckdb_type = LogicalType::INTEGER;
        } else {
          f.duckdb_type = LogicalType::BIGINT;
        }
      } else {
        if (f.bit_width == 8) {
          f.duckdb_type = LogicalType::UTINYINT;
        } else if (f.bit_width == 16) {
          f.duckdb_type = LogicalType::USMALLINT;
        } else if (f.bit_width == 32) {
          f.duckdb_type = LogicalType::UINTEGER;
        } else {
          f.duckdb_type = LogicalType::UBIGINT;
        }
      }
      break;
    case 3: // FloatingPoint
      f.fp_precision = type_tbl.Valid() ? type_tbl.GetI16(0, 0) : 2;
      if (f.fp_precision == 1) {
        f.type_kind = ArrowTypeKind::FLOATING_POINT;
        f.duckdb_type = LogicalType::FLOAT;
      } else if (f.fp_precision == 2) {
        f.type_kind = ArrowTypeKind::FLOATING_POINT;
        f.duckdb_type = LogicalType::DOUBLE;
      } else {
        f.type_kind = ArrowTypeKind::UNSUPPORTED;
      }
      break;
    case 4: // Binary
      f.type_kind = ArrowTypeKind::BINARY;
      f.duckdb_type = LogicalType::BLOB;
      break;
    case 5: // Utf8
      f.type_kind = ArrowTypeKind::UTF8;
      f.duckdb_type = LogicalType::VARCHAR;
      break;
    case 6: // Bool
      f.type_kind = ArrowTypeKind::BOOL;
      f.duckdb_type = LogicalType::BOOLEAN;
      break;
    case 7: // Decimal
      f.decimal_precision = type_tbl.Valid() ? type_tbl.GetI32(0, 19) : 19;
      f.decimal_scale = type_tbl.Valid() ? type_tbl.GetI32(1, 4) : 4;
      f.bit_width = type_tbl.Valid() ? type_tbl.GetI32(2, 128) : 128;
      if (f.bit_width == 128 && f.decimal_precision >= 1 &&
          f.decimal_precision <= 38 && f.decimal_scale >= 0 &&
          f.decimal_scale <= f.decimal_precision) {
        f.type_kind = ArrowTypeKind::DECIMAL;
        f.duckdb_type =
            LogicalType::DECIMAL(static_cast<uint8_t>(f.decimal_precision),
                                 static_cast<uint8_t>(f.decimal_scale));
      } else {
        f.type_kind = ArrowTypeKind::UNSUPPORTED;
      }
      break;
    case 8: // Date (FlatBuffers default unit = MILLISECOND(1)!)
      f.date_unit = type_tbl.Valid() ? type_tbl.GetI16(0, 1) : 1;
      if (f.date_unit == 0) {
        f.type_kind = ArrowTypeKind::DATE;
        f.duckdb_type = LogicalType::DATE;
      } else if (f.date_unit == 1) {
        f.type_kind = ArrowTypeKind::DATE;
        // Power BI emits DAX Date AND DateTime as Arrow Date64 (ms since
        // epoch). Map Date64 to DuckDB TIMESTAMP so sub-day time is never
        // truncated and parity with XMLA xsd:dateTime is preserved!
        f.duckdb_type = LogicalType::TIMESTAMP;
      } else {
        f.type_kind = ArrowTypeKind::UNSUPPORTED;
      }
      break;
    case 9: // Time
      f.time_unit = type_tbl.Valid() ? type_tbl.GetI16(0, 1) : 1;
      f.bit_width = type_tbl.Valid() ? type_tbl.GetI32(1, 32) : 32;
      if ((f.bit_width == 32 && (f.time_unit == 0 || f.time_unit == 1)) ||
          (f.bit_width == 64 && (f.time_unit == 2 || f.time_unit == 3))) {
        f.type_kind = ArrowTypeKind::TIME;
        f.duckdb_type = LogicalType::TIME;
      } else {
        f.type_kind = ArrowTypeKind::UNSUPPORTED;
      }
      break;
    case 10: // Timestamp (FlatBuffers default unit = SECOND(0)!)
      f.timestamp_unit = type_tbl.Valid() ? type_tbl.GetI16(0, 0) : 0;
      f.timezone = type_tbl.Valid() ? type_tbl.GetString(1) : std::string();
      if (f.timestamp_unit >= 0 && f.timestamp_unit <= 3) {
        f.type_kind = ArrowTypeKind::TIMESTAMP;
        f.duckdb_type = f.timezone.empty() ? LogicalType::TIMESTAMP
                                           : LogicalType::TIMESTAMP_TZ;
      } else {
        f.type_kind = ArrowTypeKind::UNSUPPORTED;
      }
      break;
    case 14: { // Union (Power BI Variant -> DenseUnion, mode == 1)
      int16_t mode = type_tbl.Valid() ? type_tbl.GetI16(0, 0) : 0;
      if (mode != 1) {
        f.type_kind = ArrowTypeKind::UNSUPPORTED;
        break;
      }
      f.type_kind = ArrowTypeKind::DENSE_UNION;
      f.duckdb_type = LogicalType::VARCHAR;
      if (type_tbl.Valid()) {
        auto tids = type_tbl.GetVector(1, 4);
        f.union_type_ids.reserve(tids.count);
        for (idx_t i = 0; i < tids.count; i++) {
          f.union_type_ids.push_back(type_tbl.view.I32(tids.data_pos + i * 4));
        }
      }
      break;
    }
    case 19: // LargeBinary
      f.type_kind = ArrowTypeKind::LARGE_BINARY;
      f.duckdb_type = LogicalType::BLOB;
      break;
    case 20: // LargeUtf8
      f.type_kind = ArrowTypeKind::LARGE_UTF8;
      f.duckdb_type = LogicalType::VARCHAR;
      break;
    default:
      f.type_kind = ArrowTypeKind::UNSUPPORTED;
      f.duckdb_type = LogicalType::VARCHAR;
      break;
    }

    auto dict_tbl = ft.GetTable(4);
    if (dict_tbl.Valid()) {
      f.has_dictionary = true;
      f.dictionary_id = dict_tbl.GetI64(0, 0);
      auto idx_tbl = dict_tbl.GetTable(1);
      if (idx_tbl.Valid()) {
        f.dict_index_bit_width = idx_tbl.GetI32(0, 32);
        f.dict_index_signed = idx_tbl.GetBool(1, false);
      } else {
        f.dict_index_bit_width = 32;
        f.dict_index_signed = true;
      }
      if (f.dict_index_bit_width != 8 && f.dict_index_bit_width != 16 &&
          f.dict_index_bit_width != 32 && f.dict_index_bit_width != 64) {
        throw NotImplementedException(
            "Arrow REST response column \"%s\" uses unsupported dictionary "
            "index width %d",
            f.name, f.dict_index_bit_width);
      }
    }

    auto children_vec = ft.GetVector(5, 4);
    f.children.reserve(children_vec.count);
    for (idx_t i = 0; i < children_vec.count; i++) {
      f.children.push_back(
          parse_field(ft.GetTableVectorElem(children_vec, i), depth + 1));
    }
    if (f.type_kind == ArrowTypeKind::DENSE_UNION) {
      for (const auto &child : f.children) {
        if (child.has_dictionary ||
            child.type_kind == ArrowTypeKind::UNSUPPORTED) {
          throw NotImplementedException("Arrow REST DenseUnion column \"%s\" "
                                        "has unsupported child \"%s\"",
                                        f.name, child.name);
        }
      }
    }
    return f;
  };

  auto fields_vec = schema.GetVector(1, 4);
  if (schema_emitted) {
    throw IOException("Power BI Arrow REST returned multiple result sets "
                      "(multi-EVALUATE is not supported on Arrow transport)");
  }

  fields.clear();
  columns.clear();
  column_types.clear();
  fields.reserve(fields_vec.count);
  columns.reserve(fields_vec.count);
  column_types.reserve(fields_vec.count);

  for (idx_t i = 0; i < fields_vec.count; i++) {
    auto f = parse_field(schema.GetTableVectorElem(fields_vec, i), 0);
    if (f.type_kind == ArrowTypeKind::UNSUPPORTED) {
      throw NotImplementedException(
          "Arrow REST response column \"%s\" uses an unsupported Arrow type",
          f.name);
    }
    XmlaColumn col;
    col.name = f.name.empty() ? ("column_" + std::to_string(i)) : f.name;
    col.duckdb_type = f.duckdb_type;
    col.coercion_kind = XmlaCoercionKind::INFER;
    col.nullable = f.nullable;
    col.nullable_known = true;
    column_types.push_back(col.duckdb_type);
    columns.push_back(std::move(col));
    fields.push_back(std::move(f));
  }

  if (has_expected_columns) {
    if (columns.size() != expected_columns.size()) {
      throw IOException(
          "Power BI Arrow response schema column count (%llu) "
          "changed from bound schema (%llu)",
          static_cast<unsigned long long>(columns.size()),
          static_cast<unsigned long long>(expected_columns.size()));
    }
    for (idx_t i = 0; i < columns.size(); i++) {
      if (columns[i].duckdb_type != expected_columns[i].duckdb_type) {
        throw IOException(
            "Power BI Arrow response schema type mismatch for column \"%s\" "
            "(expected %s, got %s)",
            columns[i].name.c_str(),
            expected_columns[i].duckdb_type.ToString().c_str(),
            columns[i].duckdb_type.ToString().c_str());
      }
    }
  }

  schema_emitted = true;
  if (on_schema) {
    on_schema(columns);
  }
  if (schema_only) {
    stopped_early = true;
  }
}

std::shared_ptr<Vector> ArrowIpcStreamDecoder::DecodeFlatArrayToVector(
    const ArrowField &field, const uint8_t *body, idx_t body_size,
    bool compressed, uint8_t codec, idx_t &node_idx, idx_t &buf_idx,
    const std::vector<std::pair<int64_t, int64_t>> &nodes,
    const std::vector<std::pair<int64_t, int64_t>> &buffers, idx_t &out_len,
    bool append_null_sentinel) {
  if (node_idx >= nodes.size()) {
    throw IOException("Arrow RecordBatch missing FieldNode for \"%s\"",
                      field.name);
  }
  int64_t raw_length = nodes[node_idx].first;
  int64_t null_count = nodes[node_idx].second;
  if (raw_length < 0 || static_cast<idx_t>(raw_length) > kMaxArrowBodySize) {
    throw IOException("Arrow FieldNode invalid length %lld for \"%s\"",
                      static_cast<long long>(raw_length), field.name);
  }
  if (null_count < -1 || null_count > raw_length) {
    throw IOException("Arrow FieldNode invalid null_count %lld for \"%s\"",
                      static_cast<long long>(null_count), field.name);
  }
  auto length = static_cast<idx_t>(raw_length);
  node_idx++;
  out_len = length;
  idx_t alloc_len = length + (append_null_sentinel ? 1 : 0);
  if (alloc_len == 0) {
    alloc_len = 1;
  }

  auto vec = std::make_shared<Vector>(field.duckdb_type, alloc_len);
  FlatVector::SetSize(*vec, count_t(alloc_len));
  if (append_null_sentinel &&
      field.duckdb_type.InternalType() == PhysicalType::VARCHAR) {
    FlatVector::GetDataMutable<string_t>(*vec)[length] = string_t(uint32_t(0));
  }

  if (field.type_kind == ArrowTypeKind::NULL_TYPE) {
    FlatVector::ValidityMutable(*vec).SetAllInvalid(alloc_len);
    return vec;
  }

  if (field.type_kind == ArrowTypeKind::DENSE_UNION) {
    // V5 DenseUnion has no validity buffer: buffers = [type_ids, offsets] +
    // child arrays.
    if (buf_idx + 2 > buffers.size()) {
      throw IOException("Arrow DenseUnion missing type_ids/offsets buffers");
    }
    auto type_ids_buf =
        ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                        buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    auto offsets_buf =
        ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                        buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    if (length > type_ids_buf.size || length > offsets_buf.size / 4) {
      throw IOException("Arrow DenseUnion type_ids/offsets buffer too short");
    }
    std::vector<std::shared_ptr<Vector>> child_vecs;
    std::vector<idx_t> child_lens;
    child_vecs.reserve(field.children.size());
    child_lens.reserve(field.children.size());
    for (const auto &child : field.children) {
      idx_t clen = 0;
      child_vecs.push_back(DecodeFlatArrayToVector(
          child, body, body_size, compressed, codec, node_idx, buf_idx, nodes,
          buffers, clen, false));
      child_lens.push_back(clen);
    }
    auto &union_mask = FlatVector::ValidityMutable(*vec);
    auto *out_str = FlatVector::GetDataMutable<string_t>(*vec);
    for (idx_t i = 0; i < length; i++) {
      int32_t tid = static_cast<int8_t>(type_ids_buf.ptr[i]);
      int32_t coff = LoadLEI32(offsets_buf.ptr + i * 4);
      idx_t child_idx = DConstants::INVALID_INDEX;
      if (!field.union_type_ids.empty()) {
        for (idx_t k = 0; k < field.union_type_ids.size(); k++) {
          if (field.union_type_ids[k] == tid) {
            child_idx = k;
            break;
          }
        }
      } else if (tid >= 0 && static_cast<idx_t>(tid) < child_vecs.size()) {
        child_idx = static_cast<idx_t>(tid);
      }
      if (child_idx == DConstants::INVALID_INDEX ||
          child_idx >= child_vecs.size() || coff < 0 ||
          static_cast<idx_t>(coff) >= child_lens[child_idx]) {
        if (!union_mask.IsMaskSet()) {
          union_mask.Initialize(alloc_len);
        }
        union_mask.SetInvalid(i);
        continue;
      }
      auto val = child_vecs[child_idx]->GetValue(static_cast<idx_t>(coff));
      if (val.IsNull()) {
        if (!union_mask.IsMaskSet()) {
          union_mask.Initialize(alloc_len);
        }
        union_mask.SetInvalid(i);
      } else {
        auto s = val.ToString();
        out_str[i] = StringVector::AddString(*vec, s);
      }
    }
    if (append_null_sentinel) {
      if (!union_mask.IsMaskSet()) {
        union_mask.Initialize(alloc_len);
      }
      union_mask.SetInvalid(length);
    }
    return vec;
  }

  // Standard flat types begin with a validity bitmap buffer.
  if (buf_idx >= buffers.size()) {
    throw IOException("Arrow RecordBatch missing validity buffer for \"%s\"",
                      field.name);
  }
  auto val_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                 buffers[buf_idx].second, compressed, codec);
  buf_idx++;
  ApplyArrowValidityToVector(*vec, val_buf.ptr, val_buf.size, null_count,
                             length, alloc_len, append_null_sentinel);

  switch (field.type_kind) {
  case ArrowTypeKind::INT: {
    if (buf_idx >= buffers.size()) {
      throw IOException("Arrow Int missing data buffer");
    }
    auto data_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                    buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    idx_t elem_size = GetTypeIdSize(field.duckdb_type.InternalType());
    if (length > data_buf.size / elem_size) {
      throw IOException("Arrow Int buffer shorter than length * elem_size");
    }
    if (length > 0) {
      std::memcpy(FlatVector::GetDataMutableUnsafe(*vec), data_buf.ptr,
                  length * elem_size);
    }
    return vec;
  }
  case ArrowTypeKind::FLOATING_POINT: {
    if (buf_idx >= buffers.size()) {
      throw IOException("Arrow FloatingPoint missing data buffer");
    }
    auto data_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                    buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    idx_t elem_size = (field.fp_precision == 1) ? 4 : 8;
    if (length > data_buf.size / elem_size) {
      throw IOException("Arrow FloatingPoint buffer too short");
    }
    if (length > 0) {
      std::memcpy(FlatVector::GetDataMutableUnsafe(*vec), data_buf.ptr,
                  length * elem_size);
    }
    return vec;
  }
  case ArrowTypeKind::DECIMAL: {
    if (buf_idx >= buffers.size()) {
      throw IOException("Arrow Decimal missing data buffer");
    }
    auto data_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                    buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    if (length > data_buf.size / 16) {
      throw IOException("Arrow Decimal128 buffer too short");
    }
    auto phys = field.duckdb_type.InternalType();
    if (phys == PhysicalType::INT128) {
      if (length > 0) {
        std::memcpy(FlatVector::GetDataMutableUnsafe(*vec), data_buf.ptr,
                    length * 16);
      }
    } else if (phys == PhysicalType::INT64) {
      auto *dst = FlatVector::GetDataMutable<int64_t>(*vec);
      for (idx_t i = 0; i < length; i++) {
        dst[i] = LoadLEI64(data_buf.ptr + i * 16);
      }
    } else if (phys == PhysicalType::INT32) {
      auto *dst = FlatVector::GetDataMutable<int32_t>(*vec);
      for (idx_t i = 0; i < length; i++) {
        dst[i] = LoadLEI32(data_buf.ptr + i * 16);
      }
    } else if (phys == PhysicalType::INT16) {
      auto *dst = FlatVector::GetDataMutable<int16_t>(*vec);
      for (idx_t i = 0; i < length; i++) {
        dst[i] = static_cast<int16_t>(LoadLE16(data_buf.ptr + i * 16));
      }
    } else {
      throw NotImplementedException("Arrow unsupported Decimal physical type");
    }
    return vec;
  }
  case ArrowTypeKind::DATE: {
    if (buf_idx >= buffers.size()) {
      throw IOException("Arrow Date missing data buffer");
    }
    auto data_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                    buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    if (field.date_unit == 0) {
      if (length > data_buf.size / 4) {
        throw IOException("Arrow Date32 buffer too short");
      }
      if (length > 0) {
        std::memcpy(FlatVector::GetDataMutableUnsafe(*vec), data_buf.ptr,
                    length * 4);
      }
    } else {
      if (length > data_buf.size / 8) {
        throw IOException("Arrow Date64 buffer too short");
      }
      auto *dst = FlatVector::GetDataMutable<timestamp_t>(*vec);
      auto *src = reinterpret_cast<const int64_t *>(data_buf.ptr);
      for (idx_t i = 0; i < length; i++) {
        dst[i] = timestamp_t(ScaleTimeToMicros(src[i], 1));
      }
    }
    return vec;
  }
  case ArrowTypeKind::TIME: {
    if (buf_idx >= buffers.size()) {
      throw IOException("Arrow Time missing data buffer");
    }
    auto data_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                    buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    auto *dst = FlatVector::GetDataMutable<dtime_t>(*vec);
    if (field.bit_width == 32) {
      if (length > data_buf.size / 4) {
        throw IOException("Arrow Time32 buffer too short");
      }
      auto *src = reinterpret_cast<const int32_t *>(data_buf.ptr);
      for (idx_t i = 0; i < length; i++) {
        dst[i] = dtime_t(ScaleTimeToMicros(src[i], field.time_unit));
      }
    } else {
      if (length > data_buf.size / 8) {
        throw IOException("Arrow Time64 buffer too short");
      }
      auto *src = reinterpret_cast<const int64_t *>(data_buf.ptr);
      for (idx_t i = 0; i < length; i++) {
        dst[i] = dtime_t(ScaleTimeToMicros(src[i], field.time_unit));
      }
    }
    return vec;
  }
  case ArrowTypeKind::TIMESTAMP: {
    if (buf_idx >= buffers.size()) {
      throw IOException("Arrow Timestamp missing data buffer");
    }
    auto data_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                    buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    if (length > data_buf.size / 8) {
      throw IOException("Arrow Timestamp buffer too short");
    }
    auto *dst = FlatVector::GetDataMutable<int64_t>(*vec);
    auto *src = reinterpret_cast<const int64_t *>(data_buf.ptr);
    if (field.timestamp_unit == 2) {
      if (length > 0) {
        std::memcpy(dst, src, length * 8);
      }
    } else {
      for (idx_t i = 0; i < length; i++) {
        dst[i] = ScaleTimeToMicros(src[i], field.timestamp_unit);
      }
    }
    return vec;
  }
  case ArrowTypeKind::BOOL: {
    if (buf_idx >= buffers.size()) {
      throw IOException("Arrow Bool missing data buffer");
    }
    auto data_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                    buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    auto *dst = FlatVector::GetDataMutable<bool>(*vec);
    if (length > 0 && data_buf.size < ((length + 7u) >> 3)) {
      throw IOException("Arrow Bool buffer too short");
    }
    for (idx_t i = 0; i < length; i++) {
      dst[i] = BitIsSet(data_buf.ptr, i);
    }
    return vec;
  }
  case ArrowTypeKind::UTF8:
  case ArrowTypeKind::BINARY: {
    if (buf_idx + 2 > buffers.size()) {
      throw IOException("Arrow Utf8/Binary missing offsets/data buffers");
    }
    auto off_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                   buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    auto data_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                    buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    if (length > 0 && (length + 1) > off_buf.size / 4) {
      throw IOException("Arrow Utf8 offsets buffer too short");
    }
    auto *offsets = reinterpret_cast<const int32_t *>(off_buf.ptr);
    auto *dst = FlatVector::GetDataMutable<string_t>(*vec);
    const char *raw_chars = reinterpret_cast<const char *>(data_buf.ptr);
    bool attached_owner = false;
    for (idx_t i = 0; i < length; i++) {
      int32_t s_off = offsets[i];
      int32_t e_off = offsets[i + 1];
      if (s_off < 0 || e_off < s_off ||
          static_cast<idx_t>(e_off) > data_buf.size) {
        throw IOException("Arrow Utf8 offset out of range");
      }
      uint32_t slen = static_cast<uint32_t>(e_off - s_off);
      if (slen == 0) {
        dst[i] = string_t(uint32_t(0));
      } else if (slen <= string_t::INLINE_LENGTH) {
        dst[i] = string_t(raw_chars + s_off, slen);
      } else {
        dst[i] = string_t(raw_chars + s_off, slen);
        attached_owner = true;
      }
    }
    if (attached_owner && data_buf.data) {
      vec->AddAuxiliaryData(make_uniq<OwnedArrowBufferHolder>(data_buf.data));
    }
    return vec;
  }
  case ArrowTypeKind::LARGE_UTF8:
  case ArrowTypeKind::LARGE_BINARY: {
    if (buf_idx + 2 > buffers.size()) {
      throw IOException("Arrow LargeUtf8/Binary missing offsets/data buffers");
    }
    auto off_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                   buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    auto data_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                    buffers[buf_idx].second, compressed, codec);
    buf_idx++;
    if (length > 0 && (length + 1) > off_buf.size / 8) {
      throw IOException("Arrow LargeUtf8 offsets buffer too short");
    }
    auto *offsets = reinterpret_cast<const int64_t *>(off_buf.ptr);
    auto *dst = FlatVector::GetDataMutable<string_t>(*vec);
    const char *raw_chars = reinterpret_cast<const char *>(data_buf.ptr);
    bool attached_owner = false;
    for (idx_t i = 0; i < length; i++) {
      int64_t s_off = offsets[i];
      int64_t e_off = offsets[i + 1];
      if (s_off < 0 || e_off < s_off ||
          static_cast<idx_t>(e_off) > data_buf.size) {
        throw IOException("Arrow LargeUtf8 offset out of range");
      }
      uint32_t slen = static_cast<uint32_t>(e_off - s_off);
      dst[i] =
          slen == 0 ? string_t(uint32_t(0)) : string_t(raw_chars + s_off, slen);
      if (slen > string_t::INLINE_LENGTH) {
        attached_owner = true;
      }
    }
    if (attached_owner && data_buf.data) {
      vec->AddAuxiliaryData(make_uniq<OwnedArrowBufferHolder>(data_buf.data));
    }
    return vec;
  }
  default:
    throw NotImplementedException("Arrow unsupported flat type");
  }
}

void ArrowIpcStreamDecoder::HandleDictionaryBatchMessage(const uint8_t *meta,
                                                         idx_t meta_size,
                                                         const uint8_t *body,
                                                         idx_t body_size) {
  if (skip_stream) {
    return;
  }
  auto msg = FbTable::Root(meta, meta_size);
  auto db = msg.GetTable(2);
  if (!db.Valid()) {
    throw IOException("Arrow DictionaryBatch missing header");
  }
  int64_t dict_id = db.GetI64(0, 0);
  auto rb = db.GetTable(1);
  bool is_delta = db.GetBool(2, false);
  if (!rb.Valid()) {
    throw IOException("Arrow DictionaryBatch missing RecordBatch data");
  }

  // Locate a schema field using this dictionary_id to know its decoded value
  // type.
  const ArrowField *dict_field = nullptr;
  for (const auto &f : fields) {
    if (f.has_dictionary && f.dictionary_id == dict_id) {
      dict_field = &f;
      break;
    }
  }
  if (!dict_field) {
    return; // Unused dictionary
  }

  auto nodes_vec = rb.GetVector(1, 16);
  std::vector<std::pair<int64_t, int64_t>> nodes;
  nodes.reserve(nodes_vec.count);
  for (idx_t i = 0; i < nodes_vec.count; i++) {
    idx_t off = nodes_vec.data_pos + i * 16;
    nodes.emplace_back(rb.view.I64(off), rb.view.I64(off + 8));
  }
  auto bufs_vec = rb.GetVector(2, 16);
  std::vector<std::pair<int64_t, int64_t>> buffers;
  buffers.reserve(bufs_vec.count);
  for (idx_t i = 0; i < bufs_vec.count; i++) {
    idx_t off = bufs_vec.data_pos + i * 16;
    buffers.emplace_back(rb.view.I64(off), rb.view.I64(off + 8));
  }
  auto comp_tbl = rb.GetTable(3);
  bool compressed = comp_tbl.Valid();
  uint8_t codec = compressed ? comp_tbl.GetU8(0, 0) : 0;

  idx_t node_idx = 0;
  idx_t buf_idx = 0;
  idx_t new_count = 0;
  auto new_vec = DecodeFlatArrayToVector(*dict_field, body, body_size,
                                         compressed, codec, node_idx, buf_idx,
                                         nodes, buffers, new_count, true);

  if (is_delta) {
    auto it = dictionaries.find(dict_id);
    if (it != dictionaries.end() && it->second.entry && it->second.count > 0) {
      idx_t old_count = it->second.count;
      if (new_count > kMaxArrowBodySize - old_count) {
        throw IOException("Arrow delta dictionary size overflow");
      }
      idx_t total = old_count + new_count;
      Vector merged(dict_field->duckdb_type, total + 1);
      FlatVector::SetSize(merged, count_t(total + 1));
      FlatVector::ValidityMutable(merged).Initialize(total + 1);
      VectorOperations::Copy(it->second.entry->data, merged, old_count, 0, 0);
      VectorOperations::Copy(*new_vec, merged, new_count, 0, old_count);
      FlatVector::ValidityMutable(merged).SetInvalid(total);
      if (dict_field->duckdb_type.InternalType() == PhysicalType::VARCHAR) {
        FlatVector::GetDataMutable<string_t>(merged)[total] =
            string_t(uint32_t(0));
      }
      auto entry = make_buffer<DictionaryEntry>(std::move(merged));
      entry->id = "pbi_arrow_dict_" + std::to_string(dict_id) + "_" +
                  std::to_string(next_dict_generation++);
      it->second.entry = std::move(entry);
      it->second.count = total;
      return;
    }
  }
  auto entry = make_buffer<DictionaryEntry>(std::move(*new_vec));
  entry->id = "pbi_arrow_dict_" + std::to_string(dict_id) + "_" +
              std::to_string(next_dict_generation++);
  dictionaries[dict_id] =
      CachedDictionary{std::move(entry), new_count, dict_field->duckdb_type};
}

void ArrowIpcStreamDecoder::HandleRecordBatchMessage(const uint8_t *meta,
                                                     idx_t meta_size,
                                                     const uint8_t *body,
                                                     idx_t body_size) {
  if (skip_stream) {
    return;
  }
  if (!schema_emitted) {
    throw IOException("Arrow RecordBatch arrived before Schema");
  }
  auto msg = FbTable::Root(meta, meta_size);
  auto rb = msg.GetTable(2);
  if (!rb.Valid()) {
    throw IOException("Arrow RecordBatch missing header");
  }
  int64_t batch_rows_i64 = rb.GetI64(0, 0);
  if (batch_rows_i64 < 0 ||
      static_cast<idx_t>(batch_rows_i64) > kMaxArrowBodySize) {
    throw IOException("Arrow RecordBatch invalid row count %lld",
                      static_cast<long long>(batch_rows_i64));
  }
  if (batch_rows_i64 == 0) {
    return;
  }
  idx_t batch_rows = static_cast<idx_t>(batch_rows_i64);

  auto nodes_vec = rb.GetVector(1, 16);
  std::vector<std::pair<int64_t, int64_t>> nodes;
  nodes.reserve(nodes_vec.count);
  for (idx_t i = 0; i < nodes_vec.count; i++) {
    idx_t off = nodes_vec.data_pos + i * 16;
    nodes.emplace_back(rb.view.I64(off), rb.view.I64(off + 8));
  }
  auto bufs_vec = rb.GetVector(2, 16);
  std::vector<std::pair<int64_t, int64_t>> buffers;
  buffers.reserve(bufs_vec.count);
  for (idx_t i = 0; i < bufs_vec.count; i++) {
    idx_t off = bufs_vec.data_pos + i * 16;
    buffers.emplace_back(rb.view.I64(off), rb.view.I64(off + 8));
  }
  auto comp_tbl = rb.GetTable(3);
  bool compressed = comp_tbl.Valid();
  uint8_t codec = compressed ? comp_tbl.GetU8(0, 0) : 0;

  // Pre-decode each column of this RecordBatch once.
  struct DecodedCol {
    bool is_dict = false;
    bool dict_all_null = false;
    std::shared_ptr<Vector> flat_vec;
    // Dictionary column state:
    CachedDictionary dict;
    DecompressedBuffer val_buf;
    DecompressedBuffer idx_buf;
    int64_t null_count = 0;
    int32_t idx_bits = 32;
    bool idx_signed = true;
  };
  std::vector<DecodedCol> cols(fields.size());
  idx_t node_idx = 0;
  idx_t buf_idx = 0;

  for (idx_t c = 0; c < fields.size(); c++) {
    const auto &f = fields[c];
    if (f.has_dictionary) {
      if (node_idx >= nodes.size() || buf_idx + 2 > buffers.size()) {
        throw IOException("Arrow dictionary column \"%s\" missing node/buffers",
                          f.name);
      }
      int64_t dlen = nodes[node_idx].first;
      int64_t dnulls = nodes[node_idx].second;
      if (dlen != batch_rows_i64) {
        throw IOException("Arrow dictionary column \"%s\" length %lld != "
                          "batch rows %lld",
                          f.name.c_str(), static_cast<long long>(dlen),
                          static_cast<long long>(batch_rows_i64));
      }
      if (dnulls < -1 || dnulls > dlen) {
        throw IOException("Arrow dictionary column \"%s\" invalid null_count "
                          "%lld",
                          f.name.c_str(), static_cast<long long>(dnulls));
      }
      auto &dc = cols[c];
      dc.is_dict = true;
      dc.null_count = dnulls;
      node_idx++;
      dc.val_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                   buffers[buf_idx].second, compressed, codec);
      buf_idx++;
      dc.idx_buf = ReadBufferSlice(body, body_size, buffers[buf_idx].first,
                                   buffers[buf_idx].second, compressed, codec);
      buf_idx++;
      dc.idx_bits = f.dict_index_bit_width;
      dc.idx_signed = f.dict_index_signed;
      if (dc.null_count != 0) {
        idx_t req_val_bytes = (batch_rows + 7u) >> 3;
        if (!dc.val_buf.ptr || dc.val_buf.size == 0) {
          if (dc.null_count == batch_rows_i64) {
            dc.dict_all_null = true;
          } else {
            throw IOException("Arrow dictionary column \"%s\" missing validity "
                              "bitmap",
                              f.name);
          }
        } else if (dc.val_buf.size < req_val_bytes) {
          throw IOException("Arrow dictionary column \"%s\" validity bitmap "
                            "truncated",
                            f.name);
        }
      }
      idx_t idx_elem_size = static_cast<idx_t>(dc.idx_bits / 8);
      if (!dc.dict_all_null) {
        if ((!dc.idx_buf.ptr || dc.idx_buf.size == 0) &&
            dc.null_count == batch_rows_i64) {
          dc.dict_all_null = true;
        } else if (!dc.idx_buf.ptr ||
                   batch_rows > dc.idx_buf.size / idx_elem_size) {
          throw IOException("Arrow dictionary column \"%s\" index buffer too "
                            "short",
                            f.name);
        }
      }
      auto dit = dictionaries.find(f.dictionary_id);
      if (dit != dictionaries.end()) {
        dc.dict = dit->second;
      } else {
        // All-null dictionary column without a preceding DictionaryBatch.
        Vector empty_dict(f.duckdb_type, 1);
        FlatVector::SetSize(empty_dict, count_t(1));
        FlatVector::ValidityMutable(empty_dict).Initialize(1);
        FlatVector::ValidityMutable(empty_dict).SetInvalid(0);
        if (f.duckdb_type.InternalType() == PhysicalType::VARCHAR) {
          FlatVector::GetDataMutable<string_t>(empty_dict)[0] =
              string_t(uint32_t(0));
        }
        auto entry = make_buffer<DictionaryEntry>(std::move(empty_dict));
        dc.dict = CachedDictionary{std::move(entry), 0, f.duckdb_type};
      }
    } else {
      idx_t clen = 0;
      cols[c].is_dict = false;
      cols[c].flat_vec = DecodeFlatArrayToVector(f, body, body_size, compressed,
                                                 codec, node_idx, buf_idx,
                                                 nodes, buffers, clen, false);
      if (clen != batch_rows) {
        throw IOException("Arrow RecordBatch column \"%s\" length %llu != "
                          "batch rows %llu",
                          f.name.c_str(), static_cast<unsigned long long>(clen),
                          static_cast<unsigned long long>(batch_rows));
      }
    }
  }

  // Emit STANDARD_VECTOR_SIZE (2048) row slices as zero-copy DuckDB DataChunks!
  for (idx_t offset = 0; offset < batch_rows; offset += STANDARD_VECTOR_SIZE) {
    if (should_stop && should_stop()) {
      stopped_early = true;
      return;
    }
    idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, batch_rows - offset);
    auto chunk = make_uniq<DataChunk>();
    chunk->InitializeEmpty(column_types);

    for (idx_t c = 0; c < fields.size(); c++) {
      auto &out_vec = chunk->data[c];
      auto &dc = cols[c];
      if (dc.is_dict) {
        SelectionVector sel(count);
        sel_t null_slot = static_cast<sel_t>(dc.dict.count);
        bool has_val_bitmap =
            dc.val_buf.ptr && dc.val_buf.size > 0 && dc.null_count != 0;
        const uint8_t *vptr = dc.val_buf.ptr;

        auto assign_idx = [&](idx_t i, int64_t raw_idx) {
          if (has_val_bitmap && !BitIsSet(vptr, offset + i)) {
            sel.set_index(i, null_slot);
          } else if (raw_idx < 0 ||
                     static_cast<idx_t>(raw_idx) >= dc.dict.count) {
            sel.set_index(i, null_slot);
          } else {
            sel.set_index(i, static_cast<sel_t>(raw_idx));
          }
        };
        auto assign_uidx = [&](idx_t i, uint64_t raw_idx) {
          if (has_val_bitmap && !BitIsSet(vptr, offset + i)) {
            sel.set_index(i, null_slot);
          } else if (raw_idx >= dc.dict.count) {
            sel.set_index(i, null_slot);
          } else {
            sel.set_index(i, static_cast<sel_t>(raw_idx));
          }
        };

        if (dc.dict_all_null || !dc.idx_buf.ptr || dc.idx_buf.size == 0) {
          for (idx_t i = 0; i < count; i++) {
            sel.set_index(i, null_slot);
          }
        } else if (dc.idx_bits == 8) {
          if (dc.idx_signed) {
            auto *p = reinterpret_cast<const int8_t *>(dc.idx_buf.ptr) + offset;
            if (!has_val_bitmap) {
              for (idx_t i = 0; i < count; i++) {
                int8_t v = p[i];
                sel.set_index(i,
                              (v >= 0 && static_cast<idx_t>(v) < dc.dict.count)
                                  ? static_cast<sel_t>(v)
                                  : null_slot);
              }
            } else {
              for (idx_t i = 0; i < count; i++) {
                assign_idx(i, p[i]);
              }
            }
          } else {
            auto *p = dc.idx_buf.ptr + offset;
            for (idx_t i = 0; i < count; i++) {
              assign_uidx(i, p[i]);
            }
          }
        } else if (dc.idx_bits == 16) {
          if (dc.idx_signed) {
            auto *p =
                reinterpret_cast<const int16_t *>(dc.idx_buf.ptr) + offset;
            if (!has_val_bitmap) {
              for (idx_t i = 0; i < count; i++) {
                int16_t v = p[i];
                sel.set_index(i,
                              (v >= 0 && static_cast<idx_t>(v) < dc.dict.count)
                                  ? static_cast<sel_t>(v)
                                  : null_slot);
              }
            } else {
              for (idx_t i = 0; i < count; i++) {
                assign_idx(i, p[i]);
              }
            }
          } else {
            auto *p =
                reinterpret_cast<const uint16_t *>(dc.idx_buf.ptr) + offset;
            for (idx_t i = 0; i < count; i++) {
              assign_uidx(i, p[i]);
            }
          }
        } else if (dc.idx_bits == 32) {
          if (dc.idx_signed) {
            auto *p =
                reinterpret_cast<const int32_t *>(dc.idx_buf.ptr) + offset;
            if (!has_val_bitmap) {
              for (idx_t i = 0; i < count; i++) {
                int32_t v = p[i];
                sel.set_index(i,
                              (v >= 0 && static_cast<idx_t>(v) < dc.dict.count)
                                  ? static_cast<sel_t>(v)
                                  : null_slot);
              }
            } else {
              for (idx_t i = 0; i < count; i++) {
                assign_idx(i, p[i]);
              }
            }
          } else {
            auto *p =
                reinterpret_cast<const uint32_t *>(dc.idx_buf.ptr) + offset;
            for (idx_t i = 0; i < count; i++) {
              assign_uidx(i, p[i]);
            }
          }
        } else if (dc.idx_bits == 64) {
          if (dc.idx_signed) {
            auto *p =
                reinterpret_cast<const int64_t *>(dc.idx_buf.ptr) + offset;
            for (idx_t i = 0; i < count; i++) {
              assign_idx(i, p[i]);
            }
          } else {
            auto *p =
                reinterpret_cast<const uint64_t *>(dc.idx_buf.ptr) + offset;
            for (idx_t i = 0; i < count; i++) {
              assign_uidx(i, p[i]);
            }
          }
        } else {
          throw NotImplementedException(
              "Arrow dictionary unsupported index bitWidth %d", dc.idx_bits);
        }
        out_vec.Dictionary(dc.dict.entry, sel, count);
      } else {
        out_vec.Slice(*dc.flat_vec, offset, offset + count);
      }
    }

    chunk->SetChildCardinality(count);
    produced_rows += count;
    published_chunks++;
    if (on_chunk && !on_chunk(std::move(chunk))) {
      stopped_early = true;
      return;
    }
  }
}

void ArrowIpcStreamDecoder::ProcessMessage() {
  auto msg = FbTable::Root(current_meta.data(), current_meta.size());
  uint8_t header_type = msg.GetU8(1, 0);
  const uint8_t *body_ptr =
      expected_body_size > 0 ? (stream_buf.data() + stream_pos) : nullptr;
  idx_t body_len = expected_body_size;

  switch (header_type) {
  case 1: // Schema
    HandleSchemaMessage(current_meta.data(), current_meta.size());
    break;
  case 2: // DictionaryBatch
    HandleDictionaryBatchMessage(current_meta.data(), current_meta.size(),
                                 body_ptr, body_len);
    break;
  case 3: // RecordBatch
    HandleRecordBatchMessage(current_meta.data(), current_meta.size(), body_ptr,
                             body_len);
    break;
  default:
    break;
  }
}

bool ArrowIpcStreamDecoder::Feed(const_data_ptr_t data, idx_t size) {
  if (stopped_early || size == 0) {
    return !stopped_early;
  }
  if (stream_pos == stream_buf.size()) {
    stream_buf.clear();
    stream_pos = 0;
  }
  idx_t old_size = stream_buf.size();
  idx_t need = old_size + size;
  if (need > stream_buf.capacity()) {
    stream_buf.reserve(MaxValue<idx_t>(need, stream_buf.capacity() * 2));
  }
  stream_buf.resize(need);
  std::memcpy(stream_buf.data() + old_size, data, size);

  while (!stopped_early) {
    idx_t avail = stream_buf.size() - stream_pos;
    if (state == State::READ_PREFIX) {
      if (avail < 4) {
        break;
      }
      uint32_t first = LoadLE32(stream_buf.data() + stream_pos);
      if (first == kArrowIpcContinuation) {
        if (avail < 8) {
          break;
        }
        int32_t mlen = LoadLEI32(stream_buf.data() + stream_pos + 4);
        stream_pos += 8;
        if (mlen == 0) {
          // EOS marker between concatenated streams
          continue;
        }
        if (mlen < 0 || static_cast<idx_t>(mlen) > kMaxArrowMetadataSize) {
          throw IOException("Arrow IPC invalid metadata length %d", mlen);
        }
        expected_meta_size = static_cast<idx_t>(mlen);
        state = State::READ_METADATA;
      } else if (first == 0) {
        stream_pos += 4;
        continue;
      } else {
        // Legacy pre-0.15 framing without continuation marker
        if (first > kMaxArrowMetadataSize) {
          throw IOException("Arrow IPC invalid message header 0x%08x", first);
        }
        stream_pos += 4;
        expected_meta_size = first;
        state = State::READ_METADATA;
      }
    } else if (state == State::READ_METADATA) {
      if (avail < expected_meta_size) {
        break;
      }
      current_meta.assign(stream_buf.data() + stream_pos,
                          stream_buf.data() + stream_pos + expected_meta_size);
      stream_pos += expected_meta_size;
      auto msg = FbTable::Root(current_meta.data(), current_meta.size());
      int64_t blen = msg.GetI64(3, 0);
      if (blen < 0 || static_cast<idx_t>(blen) > kMaxArrowBodySize) {
        throw IOException("Arrow IPC invalid bodyLength %lld",
                          static_cast<long long>(blen));
      }
      expected_body_size = static_cast<idx_t>(blen);
      if (expected_body_size == 0) {
        ProcessMessage();
        state = State::READ_PREFIX;
      } else {
        state = State::READ_BODY;
      }
    } else if (state == State::READ_BODY) {
      if (avail < expected_body_size) {
        break;
      }
      ProcessMessage();
      stream_pos += expected_body_size;
      state = State::READ_PREFIX;
    }
  }

  if (stream_pos == stream_buf.size()) {
    stream_buf.clear();
    stream_pos = 0;
  } else if (stream_pos >= 65536 || stream_pos * 2 >= stream_buf.size()) {
    idx_t rem = stream_buf.size() - stream_pos;
    std::memmove(stream_buf.data(), stream_buf.data() + stream_pos, rem);
    stream_buf.resize(rem);
    stream_pos = 0;
  }
  return !stopped_early;
}

void ArrowIpcStreamDecoder::Finish() {
  if (!stopped_early && state != State::READ_PREFIX) {
    throw IOException("Arrow IPC stream ended unexpectedly mid-message");
  }
  if (!stopped_early) {
    while (stream_pos < stream_buf.size()) {
      idx_t rem = stream_buf.size() - stream_pos;
      if (rem >= 8 &&
          LoadLE32(stream_buf.data() + stream_pos) == kArrowIpcContinuation &&
          LoadLE32(stream_buf.data() + stream_pos + 4) == 0) {
        stream_pos += 8;
        continue;
      }
      if (rem >= 4 && LoadLE32(stream_buf.data() + stream_pos) == 0) {
        stream_pos += 4;
        continue;
      }
      throw IOException("Arrow IPC stream has %llu unexpected trailing bytes",
                        static_cast<unsigned long long>(rem));
    }
  }
  if (is_error_stream) {
    if (!fault_code.empty()) {
      throw IOException("Power BI Arrow DAX error %s: %s", fault_code.c_str(),
                        fault_string.c_str());
    }
    throw IOException("Power BI Arrow DAX error: %s",
                      fault_string.empty() ? "unknown error"
                                           : fault_string.c_str());
  }
}

} // namespace duckdb
