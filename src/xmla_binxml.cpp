#include "xmla_binxml.hpp"

#include "pbi_scanner_util.hpp"
#include "vector_writer.hpp"
#include "xmla_util.hpp"
#include "xmla_value.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/operator/double_cast_operator.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"

#include <charconv>
#include <cmath>
#include <cstdio>
#include <cstring>

#if defined(__SSE2__)
#include <emmintrin.h>
#endif

namespace duckdb {

namespace {

static constexpr int64_t kMicrosPerDay = 24LL * 60LL * 60LL * 1000000LL;
static constexpr uint32_t kMaxStringCodeUnits = 8U * 1024U * 1024U; // 16 MiB
static constexpr uint32_t kMaxBlobBytes = 16U * 1024U * 1024U;

// MS-BINXML structural tokens (>= 0xE9)
static constexpr uint8_t TOK_FLUSH = 0xE9;
static constexpr uint8_t TOK_EXTN = 0xEA;
static constexpr uint8_t TOK_ENDNEST = 0xEB;
static constexpr uint8_t TOK_NEST = 0xEC;
static constexpr uint8_t TOK_XMLTEXT = 0xED;
static constexpr uint8_t TOK_QNAMEDEF = 0xEF;
static constexpr uint8_t TOK_NAMEDEF = 0xF0;
static constexpr uint8_t TOK_CDATAEND = 0xF1;
static constexpr uint8_t TOK_CDATA = 0xF2;
static constexpr uint8_t TOK_COMMENT = 0xF3;
static constexpr uint8_t TOK_PI = 0xF4;
static constexpr uint8_t TOK_ENDATTRS = 0xF5;
static constexpr uint8_t TOK_ATTR = 0xF6;
static constexpr uint8_t TOK_ENDELEM = 0xF7;
static constexpr uint8_t TOK_ELEM = 0xF8;
static constexpr uint8_t TOK_SUBSET = 0xF9;
static constexpr uint8_t TOK_PUBLIC = 0xFA;
static constexpr uint8_t TOK_SYSTEM = 0xFB;
static constexpr uint8_t TOK_DOCTYPE = 0xFC;
static constexpr uint8_t TOK_ENCODING = 0xFD;
static constexpr uint8_t TOK_XMLDECL = 0xFE;

// MS-BINXML atomic value tokens (< 0xE9)
static constexpr uint8_t TOK_SQL_SMALLINT = 0x01;
static constexpr uint8_t TOK_SQL_INT = 0x02;
static constexpr uint8_t TOK_SQL_REAL = 0x03;
static constexpr uint8_t TOK_SQL_FLOAT = 0x04;
static constexpr uint8_t TOK_SQL_MONEY = 0x05;
static constexpr uint8_t TOK_SQL_BIT = 0x06;
static constexpr uint8_t TOK_SQL_TINYINT = 0x07;
static constexpr uint8_t TOK_SQL_BIGINT = 0x08;
static constexpr uint8_t TOK_SQL_UUID = 0x09;
static constexpr uint8_t TOK_SQL_DECIMAL = 0x0A;
static constexpr uint8_t TOK_SQL_NUMERIC = 0x0B;
static constexpr uint8_t TOK_SQL_BINARY = 0x0C;
static constexpr uint8_t TOK_SQL_CHAR = 0x0D;
static constexpr uint8_t TOK_SQL_NCHAR = 0x0E;
static constexpr uint8_t TOK_SQL_VARBINARY = 0x0F;
static constexpr uint8_t TOK_SQL_VARCHAR = 0x10;
static constexpr uint8_t TOK_SQL_NVARCHAR = 0x11;
static constexpr uint8_t TOK_SQL_DATETIME = 0x12;
static constexpr uint8_t TOK_SQL_SMALLDATETIME = 0x13;
static constexpr uint8_t TOK_SQL_SMALLMONEY = 0x14;
static constexpr uint8_t TOK_SQL_TEXT = 0x16;
static constexpr uint8_t TOK_SQL_IMAGE = 0x17;
static constexpr uint8_t TOK_SQL_NTEXT = 0x18;
static constexpr uint8_t TOK_SQL_UDT = 0x1B;
static constexpr uint8_t TOK_XSD_TIMEOFFSET = 0x7A;
static constexpr uint8_t TOK_XSD_DATETIMEOFFSET = 0x7B;
static constexpr uint8_t TOK_XSD_DATEOFFSET = 0x7C;
static constexpr uint8_t TOK_XSD_TIME2 = 0x7D;
static constexpr uint8_t TOK_XSD_DATETIME2 = 0x7E;
static constexpr uint8_t TOK_XSD_DATE2 = 0x7F;
static constexpr uint8_t TOK_XSD_TIME = 0x81;
static constexpr uint8_t TOK_XSD_DATETIME = 0x82;
static constexpr uint8_t TOK_XSD_DATE = 0x83;
static constexpr uint8_t TOK_XSD_BINHEX = 0x84;
static constexpr uint8_t TOK_XSD_BASE64 = 0x85;
static constexpr uint8_t TOK_XSD_BOOLEAN = 0x86;
static constexpr uint8_t TOK_XSD_DECIMAL = 0x87;
static constexpr uint8_t TOK_XSD_BYTE = 0x88;
static constexpr uint8_t TOK_XSD_USHORT = 0x89;
static constexpr uint8_t TOK_XSD_UINT = 0x8A;
static constexpr uint8_t TOK_XSD_ULONG = 0x8B;
static constexpr uint8_t TOK_XSD_QNAME = 0x8C;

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

static inline uint64_t LoadLE64(const uint8_t *p) {
  uint64_t v;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

static inline bool TryReadMb32(const uint8_t *buf, idx_t len, idx_t &pos,
                               uint32_t &out) {
  if (pos >= len) {
    return false;
  }
  uint8_t b0 = buf[pos];
  if ((b0 & 0x80u) == 0) {
    out = b0;
    pos++;
    return true;
  }
  uint32_t result = b0 & 0x7Fu;
  idx_t p = pos + 1;
  for (uint32_t shift = 7; shift <= 28; shift += 7) {
    if (p >= len) {
      return false;
    }
    uint8_t b = buf[p++];
    if (shift == 28 && (b & 0xF8u) != 0) {
      throw IOException("SSAS binary XML mb32 overflow");
    }
    result |= static_cast<uint32_t>(b & 0x7Fu) << shift;
    if ((b & 0x80u) == 0) {
      out = result;
      pos = p;
      return true;
    }
  }
  throw IOException("SSAS binary XML mb32 exceeded 5 bytes");
}

static inline bool TryReadTextDataSpan(const uint8_t *buf, idx_t len,
                                       idx_t &pos, const uint8_t *&utf16_out,
                                       idx_t &units_out) {
  uint32_t units = 0;
  if (!TryReadMb32(buf, len, pos, units)) {
    return false;
  }
  if (units > kMaxStringCodeUnits) {
    throw IOException("SSAS binary XML string exceeded maximum length");
  }
  idx_t byte_len = static_cast<idx_t>(units) * 2;
  if (len - pos < byte_len) {
    return false;
  }
  utf16_out = buf + pos;
  units_out = units;
  pos += byte_len;
  return true;
}

static inline bool TryReadBlobSpan(const uint8_t *buf, idx_t len, idx_t &pos,
                                   const uint8_t *&bytes_out, idx_t &size_out) {
  uint32_t byte_len = 0;
  if (!TryReadMb32(buf, len, pos, byte_len)) {
    return false;
  }
  if (byte_len > kMaxBlobBytes) {
    throw IOException("SSAS binary XML blob exceeded maximum length");
  }
  if (len - pos < byte_len) {
    return false;
  }
  bytes_out = buf + pos;
  size_out = byte_len;
  pos += byte_len;
  return true;
}

static inline bool IsAllAsciiUtf16(const uint8_t *src, idx_t units) {
  idx_t i = 0;
#if defined(__SSE2__)
  const __m128i mask = _mm_set1_epi16(static_cast<short>(0xFF80u));
  for (; i + 8 <= units; i += 8) {
    __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i *>(src + i * 2));
    if (_mm_movemask_epi8(_mm_cmpeq_epi16(_mm_and_si128(v, mask),
                                          _mm_setzero_si128())) != 0xFFFF) {
      return false;
    }
  }
#endif
  for (; i + 4 <= units; i += 4) {
    uint64_t w = LoadLE64(src + i * 2);
    if ((w & 0xFF80FF80FF80FF80ULL) != 0) {
      return false;
    }
  }
  for (; i < units; i++) {
    uint16_t u = LoadLE16(src + i * 2);
    if ((u & 0xFF80u) != 0) {
      return false;
    }
  }
  return true;
}

static inline void PackAsciiUtf16(const uint8_t *src, idx_t units, char *dst) {
  idx_t i = 0;
#if defined(__SSE2__)
  for (; i + 8 <= units; i += 8) {
    __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i *>(src + i * 2));
    __m128i packed = _mm_packus_epi16(v, v);
    _mm_storel_epi64(reinterpret_cast<__m128i *>(dst + i), packed);
  }
#endif
  for (; i < units; i++) {
    dst[i] = static_cast<char>(src[i * 2]);
  }
}

static idx_t ComputeUtf8Length(const uint8_t *src, idx_t units) {
  idx_t total = 0;
  for (idx_t i = 0; i < units; i++) {
    uint16_t u = LoadLE16(src + i * 2);
    if (u <= 0x7Fu) {
      total += 1;
    } else if (u <= 0x7FFu) {
      total += 2;
    } else if (u >= 0xD800u && u <= 0xDBFFu && i + 1 < units) {
      uint16_t next = LoadLE16(src + (i + 1) * 2);
      if (next >= 0xDC00u && next <= 0xDFFFu) {
        total += 4;
        i++;
        continue;
      }
      total += 3;
    } else {
      total += 3;
    }
  }
  return total;
}

static void EncodeUtf16ToUtf8(const uint8_t *src, idx_t units, char *dst) {
  idx_t out = 0;
  for (idx_t i = 0; i < units; i++) {
    uint32_t cp = LoadLE16(src + i * 2);
    if (cp <= 0x7Fu) {
      dst[out++] = static_cast<char>(cp);
    } else if (cp <= 0x7FFu) {
      dst[out++] = static_cast<char>(0xC0u | (cp >> 6));
      dst[out++] = static_cast<char>(0x80u | (cp & 0x3Fu));
    } else if (cp >= 0xD800u && cp <= 0xDBFFu && i + 1 < units) {
      uint32_t next = LoadLE16(src + (i + 1) * 2);
      if (next >= 0xDC00u && next <= 0xDFFFu) {
        cp = 0x10000u + (((cp - 0xD800u) << 10) | (next - 0xDC00u));
        dst[out++] = static_cast<char>(0xF0u | (cp >> 18));
        dst[out++] = static_cast<char>(0x80u | ((cp >> 12) & 0x3Fu));
        dst[out++] = static_cast<char>(0x80u | ((cp >> 6) & 0x3Fu));
        dst[out++] = static_cast<char>(0x80u | (cp & 0x3Fu));
        i++;
        continue;
      }
      dst[out++] = static_cast<char>(0xE0u | (cp >> 12));
      dst[out++] = static_cast<char>(0x80u | ((cp >> 6) & 0x3Fu));
      dst[out++] = static_cast<char>(0x80u | (cp & 0x3Fu));
    } else {
      dst[out++] = static_cast<char>(0xE0u | (cp >> 12));
      dst[out++] = static_cast<char>(0x80u | ((cp >> 6) & 0x3Fu));
      dst[out++] = static_cast<char>(0x80u | (cp & 0x3Fu));
    }
  }
}

static std::string DecodeUtf16ToStdString(const uint8_t *src, idx_t units) {
  if (units == 0) {
    return std::string();
  }
  if (IsAllAsciiUtf16(src, units)) {
    std::string out(units, '\0');
    PackAsciiUtf16(src, units, &out[0]);
    return out;
  }
  auto utf8_len = ComputeUtf8Length(src, units);
  std::string out(utf8_len, '\0');
  EncodeUtf16ToUtf8(src, units, &out[0]);
  return out;
}

static bool IsCompactXmlaCellAlias(const std::string &name) {
  if (name.size() < 2 || (name[0] != 'C' && name[0] != 'c')) {
    return false;
  }
  for (idx_t i = 1; i < name.size(); i++) {
    if (name[i] < '0' || name[i] > '9') {
      return false;
    }
  }
  return true;
}

static idx_t CompactXmlaCellOrdinal(const std::string &name) {
  if (!IsCompactXmlaCellAlias(name) || name.size() > 10) {
    return DConstants::INVALID_INDEX;
  }
  idx_t ordinal = 0;
  for (idx_t i = 1; i < name.size(); i++) {
    ordinal = ordinal * 10 + static_cast<idx_t>(name[i] - '0');
  }
  return ordinal;
}

static bool IsUntypedXmlSourceType(const std::string &source_type) {
  auto normalized = StringUtil::Lower(Trimmed(source_type));
  return normalized.empty() || normalized == "xsd:anytype" ||
         normalized == "anytype" || normalized == "xsd:anysimpletype" ||
         normalized == "anysimpletype";
}

static inline void MarkValid(validity_t *validity, idx_t row) {
  validity[row >> 6] |= (validity_t(1) << (row & 63));
}

static bool TryDecodeOleSerialDirect(double serial_value, int32_t ole_base_days,
                                     date_t &out_date, dtime_t &out_time) {
  if (!std::isfinite(serial_value)) {
    return false;
  }
  auto total_micros =
      static_cast<int64_t>(serial_value * static_cast<double>(kMicrosPerDay) +
                           (serial_value >= 0 ? 0.5 : -0.5));
  auto day_delta = total_micros / kMicrosPerDay;
  auto micros_in_day = total_micros % kMicrosPerDay;
  if (micros_in_day < 0) {
    micros_in_day += kMicrosPerDay;
    day_delta--;
  }
  auto date_days = static_cast<int64_t>(ole_base_days) + day_delta;
  if (date_days < NumericLimits<int32_t>::Minimum() ||
      date_days > NumericLimits<int32_t>::Maximum()) {
    return false;
  }
  out_date = Date::EpochDaysToDate(static_cast<int32_t>(date_days));
  out_time = dtime_t(micros_in_day);
  return true;
}

static idx_t FormatScaledMoney(int64_t raw_value, char *buf) {
  idx_t pos = 0;
  bool neg = raw_value < 0;
  uint64_t abs_val = neg ? (static_cast<uint64_t>(-(raw_value + 1)) + 1ULL)
                         : static_cast<uint64_t>(raw_value);
  if (neg) {
    buf[pos++] = '-';
  }
  uint64_t int_part = abs_val / 10000ULL;
  uint64_t frac_part = abs_val % 10000ULL;
  auto res = std::to_chars(buf + pos, buf + 32, int_part);
  pos = static_cast<idx_t>(res.ptr - buf);
  if (frac_part != 0) {
    buf[pos++] = '.';
    char f[4];
    f[0] = static_cast<char>('0' + (frac_part / 1000ULL) % 10ULL);
    f[1] = static_cast<char>('0' + (frac_part / 100ULL) % 10ULL);
    f[2] = static_cast<char>('0' + (frac_part / 10ULL) % 10ULL);
    f[3] = static_cast<char>('0' + frac_part % 10ULL);
    idx_t flen = 4;
    while (flen > 0 && f[flen - 1] == '0') {
      flen--;
    }
    std::memcpy(buf + pos, f, flen);
    pos += flen;
  }
  return pos;
}

static std::string FormatGuid(const uint8_t *b) {
  uint32_t d1 = LoadLE32(b);
  uint16_t d2 = LoadLE16(b + 4);
  uint16_t d3 = LoadLE16(b + 6);
  char out[40];
  std::snprintf(out, sizeof(out),
                "%08x-%04x-%04x-%02x%02x-%02x%02x%02x%02x%02x%02x", d1, d2, d3,
                b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]);
  return std::string(out);
}

static std::string FormatBinXmlDecimal(const uint8_t *b, idx_t len,
                                       double *double_out = nullptr) {
  if (len < 4) {
    if (double_out) {
      *double_out = 0.0;
    }
    return "0";
  }
  uint8_t scale = b[1];
  uint8_t sign = b[2];
  idx_t mag_len = len - 3;
  // Convert up to 128-bit little-endian unsigned magnitude into decimal string.
  uint64_t lo = 0;
  uint64_t hi = 0;
  for (idx_t i = 0; i < mag_len && i < 8; i++) {
    lo |= static_cast<uint64_t>(b[3 + i]) << (i * 8);
  }
  for (idx_t i = 8; i < mag_len && i < 16; i++) {
    hi |= static_cast<uint64_t>(b[3 + i]) << ((i - 8) * 8);
  }
  // Divide (hi, lo) repeatedly by 10 to extract decimal digits.
  char digits[48];
  idx_t ndigits = 0;
  uint64_t cur_hi = hi;
  uint64_t cur_lo = lo;
  if (cur_hi == 0 && cur_lo == 0) {
    digits[ndigits++] = '0';
  } else {
    while (cur_hi != 0 || cur_lo != 0) {
      // 128-bit / 10 using 32-bit chunks
      uint32_t w[4] = {
          static_cast<uint32_t>(cur_hi >> 32),
          static_cast<uint32_t>(cur_hi & 0xFFFFFFFFu),
          static_cast<uint32_t>(cur_lo >> 32),
          static_cast<uint32_t>(cur_lo & 0xFFFFFFFFu),
      };
      uint64_t rem = 0;
      for (int i = 0; i < 4; i++) {
        uint64_t cur = (rem << 32) | w[i];
        w[i] = static_cast<uint32_t>(cur / 10);
        rem = cur % 10;
      }
      digits[ndigits++] = static_cast<char>('0' + rem);
      cur_hi = (static_cast<uint64_t>(w[0]) << 32) | w[1];
      cur_lo = (static_cast<uint64_t>(w[2]) << 32) | w[3];
    }
  }
  std::string s;
  if (sign == 0 && !(hi == 0 && lo == 0)) {
    s.push_back('-');
  }
  if (scale == 0) {
    for (idx_t i = ndigits; i > 0; i--) {
      s.push_back(digits[i - 1]);
    }
  } else if (ndigits <= scale) {
    s += "0.";
    for (idx_t i = 0; i < scale - ndigits; i++) {
      s.push_back('0');
    }
    for (idx_t i = ndigits; i > 0; i--) {
      s.push_back(digits[i - 1]);
    }
  } else {
    for (idx_t i = ndigits; i > scale; i--) {
      s.push_back(digits[i - 1]);
    }
    s.push_back('.');
    for (idx_t i = scale; i > 0; i--) {
      s.push_back(digits[i - 1]);
    }
  }
  if (double_out) {
    double d = 0.0;
    TryDoubleCast(s.data(), s.size(), d, true);
    *double_out = d;
  }
  return s;
}

static std::string EncodeHexUpper(const uint8_t *b, idx_t len) {
  static constexpr const char *kHex = "0123456789ABCDEF";
  std::string out;
  out.resize(len * 2);
  for (idx_t i = 0; i < len; i++) {
    out[i * 2] = kHex[b[i] >> 4];
    out[i * 2 + 1] = kHex[b[i] & 0x0Fu];
  }
  return out;
}

static std::string EncodeBase64(const uint8_t *b, idx_t len) {
  static constexpr const char *kB64 =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  out.reserve(((len + 2) / 3) * 4);
  for (idx_t i = 0; i < len; i += 3) {
    uint32_t v = static_cast<uint32_t>(b[i]) << 16;
    if (i + 1 < len) {
      v |= static_cast<uint32_t>(b[i + 1]) << 8;
    }
    if (i + 2 < len) {
      v |= static_cast<uint32_t>(b[i + 2]);
    }
    out.push_back(kB64[(v >> 18) & 0x3Fu]);
    out.push_back(kB64[(v >> 12) & 0x3Fu]);
    out.push_back(i + 1 < len ? kB64[(v >> 6) & 0x3Fu] : '=');
    out.push_back(i + 2 < len ? kB64[v & 0x3Fu] : '=');
  }
  return out;
}

static bool TrySkipSqlTime(const uint8_t *buf, idx_t len, idx_t &pos,
                           uint8_t &prec_out, uint64_t &val_out) {
  if (pos >= len) {
    return false;
  }
  uint8_t prec = buf[pos];
  idx_t nbytes = (prec <= 2) ? 3 : (prec <= 4 ? 4 : 5);
  if (prec > 7) {
    throw IOException("SSAS binary XML invalid SqlTime precision %u", prec);
  }
  if (len - pos < 1 + nbytes) {
    return false;
  }
  uint64_t v = 0;
  for (idx_t i = 0; i < nbytes; i++) {
    v |= static_cast<uint64_t>(buf[pos + 1 + i]) << (i * 8);
  }
  prec_out = prec;
  val_out = v;
  pos += 1 + nbytes;
  return true;
}

static int64_t SqlTimeToMicros(uint8_t prec, uint64_t val) {
  static constexpr int64_t kScaleToMicros[8] = {
      1000000LL, 100000LL, 10000LL, 1000LL, 100LL, 10LL, 1LL, 0LL};
  if (prec <= 6) {
    return static_cast<int64_t>(val) * kScaleToMicros[prec];
  }
  return static_cast<int64_t>((val + 5ULL) / 10ULL);
}

static bool TrySkipAtomicPayload(uint8_t token, const uint8_t *buf, idx_t len,
                                 idx_t &pos) {
  switch (token) {
  case TOK_SQL_BIT:
  case TOK_SQL_TINYINT:
  case TOK_XSD_BOOLEAN:
  case TOK_XSD_BYTE:
    if (len - pos < 1) {
      return false;
    }
    pos += 1;
    return true;
  case TOK_SQL_SMALLINT:
  case TOK_XSD_USHORT:
    if (len - pos < 2) {
      return false;
    }
    pos += 2;
    return true;
  case TOK_XSD_DATE2:
    if (len - pos < 3) {
      return false;
    }
    pos += 3;
    return true;
  case TOK_SQL_INT:
  case TOK_SQL_REAL:
  case TOK_SQL_SMALLDATETIME:
  case TOK_SQL_SMALLMONEY:
  case TOK_XSD_UINT:
    if (len - pos < 4) {
      return false;
    }
    pos += 4;
    return true;
  case TOK_SQL_FLOAT:
  case TOK_SQL_MONEY:
  case TOK_SQL_BIGINT:
  case TOK_SQL_DATETIME:
  case TOK_XSD_TIME:
  case TOK_XSD_DATETIME:
  case TOK_XSD_DATE:
  case TOK_XSD_ULONG:
    if (len - pos < 8) {
      return false;
    }
    pos += 8;
    return true;
  case TOK_SQL_UUID:
    if (len - pos < 16) {
      return false;
    }
    pos += 16;
    return true;
  case TOK_SQL_NCHAR:
  case TOK_SQL_NVARCHAR:
  case TOK_SQL_NTEXT: {
    const uint8_t *p = nullptr;
    idx_t u = 0;
    return TryReadTextDataSpan(buf, len, pos, p, u);
  }
  case TOK_SQL_DECIMAL:
  case TOK_SQL_NUMERIC:
  case TOK_XSD_DECIMAL:
  case TOK_SQL_BINARY:
  case TOK_SQL_VARBINARY:
  case TOK_SQL_IMAGE:
  case TOK_SQL_UDT:
  case TOK_XSD_BINHEX:
  case TOK_XSD_BASE64:
  case TOK_SQL_CHAR:
  case TOK_SQL_VARCHAR:
  case TOK_SQL_TEXT: {
    const uint8_t *p = nullptr;
    idx_t n = 0;
    return TryReadBlobSpan(buf, len, pos, p, n);
  }
  case TOK_XSD_QNAME: {
    uint32_t qid = 0;
    return TryReadMb32(buf, len, pos, qid);
  }
  case TOK_XSD_TIME2:
  case TOK_XSD_DATETIME2: {
    uint8_t prec = 0;
    uint64_t val = 0;
    if (!TrySkipSqlTime(buf, len, pos, prec, val)) {
      return false;
    }
    if (len - pos < 3) {
      return false;
    }
    pos += 3;
    return true;
  }
  case TOK_XSD_TIMEOFFSET:
  case TOK_XSD_DATETIMEOFFSET:
  case TOK_XSD_DATEOFFSET: {
    uint8_t prec = 0;
    uint64_t val = 0;
    if (!TrySkipSqlTime(buf, len, pos, prec, val)) {
      return false;
    }
    if (len - pos < 5) {
      return false;
    }
    pos += 5;
    return true;
  }
  default:
    throw IOException("SSAS binary XML unsupported token 0x%02x",
                      static_cast<unsigned int>(token));
  }
}

static bool TryReadAtomicAsUtf8(uint8_t token, const uint8_t *buf, idx_t len,
                                idx_t &pos, std::string &out) {
  switch (token) {
  case TOK_SQL_NCHAR:
  case TOK_SQL_NVARCHAR:
  case TOK_SQL_NTEXT: {
    const uint8_t *utf16 = nullptr;
    idx_t units = 0;
    if (!TryReadTextDataSpan(buf, len, pos, utf16, units)) {
      return false;
    }
    out = DecodeUtf16ToStdString(utf16, units);
    return true;
  }
  case TOK_SQL_CHAR:
  case TOK_SQL_VARCHAR:
  case TOK_SQL_TEXT: {
    const uint8_t *raw = nullptr;
    idx_t sz = 0;
    if (!TryReadBlobSpan(buf, len, pos, raw, sz)) {
      return false;
    }
    if (sz >= 4) {
      uint32_t cp = LoadLE32(raw);
      if (cp == 1200 && ((sz - 4) % 2) == 0) {
        out = DecodeUtf16ToStdString(raw + 4, (sz - 4) / 2);
      } else {
        out.assign(reinterpret_cast<const char *>(raw + 4), sz - 4);
      }
    } else {
      out.clear();
    }
    return true;
  }
  case TOK_SQL_BIT:
  case TOK_XSD_BOOLEAN: {
    if (len - pos < 1) {
      return false;
    }
    out = buf[pos++] ? "true" : "false";
    return true;
  }
  case TOK_SQL_SMALLINT: {
    if (len - pos < 2) {
      return false;
    }
    out = std::to_string(static_cast<int16_t>(LoadLE16(buf + pos)));
    pos += 2;
    return true;
  }
  case TOK_SQL_INT: {
    if (len - pos < 4) {
      return false;
    }
    out = std::to_string(static_cast<int32_t>(LoadLE32(buf + pos)));
    pos += 4;
    return true;
  }
  case TOK_SQL_BIGINT: {
    if (len - pos < 8) {
      return false;
    }
    out = std::to_string(static_cast<int64_t>(LoadLE64(buf + pos)));
    pos += 8;
    return true;
  }
  default: {
    // Fallback: skip payload and leave empty string for exotic attribute tokens
    idx_t start = pos;
    if (!TrySkipAtomicPayload(token, buf, len, pos)) {
      pos = start;
      return false;
    }
    out.clear();
    return true;
  }
  }
}

static bool DecodeXsdDateTimeGrid(uint64_t packed, date_t &out_date,
                                  dtime_t &out_time) {
  uint64_t v = packed >> 2;
  int64_t ms = static_cast<int64_t>(v % 1000ULL);
  v /= 1000ULL;
  int64_t sec = static_cast<int64_t>(v % 60ULL);
  v /= 60ULL;
  int64_t min = static_cast<int64_t>(v % 60ULL);
  v /= 60ULL;
  int64_t hour = static_cast<int64_t>(v % 24ULL);
  v /= 24ULL;
  int32_t day = static_cast<int32_t>(v % 31ULL) + 1;
  v /= 31ULL;
  int32_t month = static_cast<int32_t>(v % 12ULL) + 1;
  v /= 12ULL;
  int32_t year = static_cast<int32_t>(v) - 9999;
  out_date = Date::FromDate(year, month, day);
  out_time = dtime_t(((hour * 60 + min) * 60 + sec) * 1000000LL + ms * 1000LL);
  return true;
}

static bool DecodeXsdDateGrid(uint64_t packed, date_t &out_date) {
  uint64_t v = packed >> 2;
  // 60 * 29 = 1740 timezone slots; DayMonthYear = v / 1740
  uint64_t dmy = v / 1740ULL;
  int32_t day = static_cast<int32_t>(dmy % 31ULL) + 1;
  dmy /= 31ULL;
  int32_t month = static_cast<int32_t>(dmy % 12ULL) + 1;
  dmy /= 12ULL;
  int32_t year = static_cast<int32_t>(dmy) - 9999;
  out_date = Date::FromDate(year, month, day);
  return true;
}

} // namespace

MsBinXmlDirectParser::MsBinXmlDirectParser(
    const std::vector<XmlaColumn> *known_columns, OnSchemaFn on_schema_p,
    OnChunkFn on_chunk_p, ShouldStopFn should_stop_p, bool stop_after_schema_p)
    : on_schema(std::move(on_schema_p)), on_chunk(std::move(on_chunk_p)),
      should_stop(std::move(should_stop_p)),
      stop_after_schema(stop_after_schema_p) {
  ole_base_epoch_days = Date::EpochDays(Date::FromDate(1899, 12, 30));
  sql_datetime_base_epoch_days = Date::EpochDays(Date::FromDate(1900, 1, 1));
  year0001_base_epoch_days = Date::EpochDays(Date::FromDate(1, 1, 1));

  names.emplace_back(); // 1-based; index 0 is empty string
  qnames.emplace_back();
  qname_col.push_back(-1);
  elem_stack.reserve(32);

  if (known_columns && !known_columns->empty()) {
    InitializeKnownSchema(*known_columns);
  }
}

std::string MsBinXmlDirectParser::GetFaultMessage() const {
  if (!fault_code.empty()) {
    return fault_code + ": " + fault_message;
  }
  return fault_message;
}

void MsBinXmlDirectParser::InitializeKnownSchema(
    const std::vector<XmlaColumn> &known_columns) {
  columns = known_columns;
  column_types.clear();
  column_types.reserve(columns.size());
  column_indexes.clear();
  for (idx_t i = 0; i < columns.size(); i++) {
    if (columns[i].duckdb_type.id() == LogicalTypeId::SQLNULL) {
      columns[i].duckdb_type = LogicalType::VARCHAR;
      columns[i].coercion_kind = XmlaCoercionKind::VARCHAR;
    }
    column_types.push_back(columns[i].duckdb_type);
    column_indexes[columns[i].name] = i;
  }
  schema_emitted = true;
  known_schema_locked = true;
  explicit_schema = true;
  direct_chunk_active = static_cast<bool>(on_chunk);
}

void MsBinXmlDirectParser::RegisterColumnAlias(const std::string &alias,
                                               idx_t index) {
  if (alias.empty() || index >= columns.size()) {
    return;
  }
  if (schema_emitted) {
    column_indexes[alias] = index;
    return;
  }
  schema_aliases.emplace_back(alias, index);
}

int32_t
MsBinXmlDirectParser::ResolveColumnIndex(const std::string &local_name) const {
  if (columns.empty()) {
    return -1;
  }
  auto decoded = DecodeXMLName(local_name);
  auto it = column_indexes.find(decoded);
  if (it != column_indexes.end()) {
    return static_cast<int32_t>(it->second);
  }
  auto it_raw = column_indexes.find(local_name);
  if (it_raw != column_indexes.end()) {
    return static_cast<int32_t>(it_raw->second);
  }
  auto ordinal = CompactXmlaCellOrdinal(decoded);
  if (ordinal != DConstants::INVALID_INDEX && ordinal < columns.size()) {
    return static_cast<int32_t>(ordinal);
  }
  return -1;
}

void MsBinXmlDirectParser::RebindAllQNames() {
  for (idx_t i = 1; i < qnames.size(); i++) {
    auto col = ResolveColumnIndex(qnames[i].local_name);
    qnames[i].col_idx = col;
    qname_col[i] = col;
  }
}

bool MsBinXmlDirectParser::NeedsExplicitSchemaRefinement() const {
  for (auto v : untyped_explicit_columns) {
    if (v) {
      return true;
    }
  }
  for (auto v : datetime_explicit_columns) {
    if (v) {
      return true;
    }
  }
  return false;
}

void MsBinXmlDirectParser::AcquireChunk() {
  current_chunk = make_uniq<DataChunk>();
  current_chunk->Initialize(Allocator::DefaultAllocator(), column_types,
                            STANDARD_VECTOR_SIZE);
  col_targets.resize(columns.size());
  for (idx_t i = 0; i < columns.size(); i++) {
    auto &vec = current_chunk->data[i];
    auto &mask = FlatVector::ValidityMutable(vec);
    mask.SetAllInvalid(STANDARD_VECTOR_SIZE);
    ColumnTarget t;
    t.data = FlatVector::GetDataMutableUnsafe(vec);
    t.validity = mask.GetData();
    t.vector = &vec;
    t.heap = nullptr;
    t.type_id = column_types[i].id();
    t.coercion = columns[i].coercion_kind;
    col_targets[i] = t;
  }
  row_idx = 0;
}

bool MsBinXmlDirectParser::FlushCurrentChunk() {
  if (!current_chunk || row_idx == 0) {
    return true;
  }
  current_chunk->SetChildCardinality(row_idx);
  auto chunk_to_send = std::move(current_chunk);
  row_idx = 0;
  col_targets.clear();
  published_chunks++;
  if (on_chunk && !on_chunk(std::move(chunk_to_send))) {
    stopped_early = true;
    return false;
  }
  return true;
}

void MsBinXmlDirectParser::EmitSchemaAndInitChunks() {
  if (schema_emitted || columns.empty()) {
    return;
  }
  column_types.clear();
  column_types.reserve(columns.size());
  column_indexes.clear();
  for (idx_t i = 0; i < columns.size(); i++) {
    if (columns[i].duckdb_type.id() == LogicalTypeId::SQLNULL) {
      columns[i].duckdb_type = LogicalType::VARCHAR;
      columns[i].coercion_kind = XmlaCoercionKind::VARCHAR;
    }
    column_types.push_back(columns[i].duckdb_type);
    column_indexes[columns[i].name] = i;
  }
  for (const auto &alias : schema_aliases) {
    if (!alias.first.empty() && alias.second < columns.size()) {
      column_indexes[alias.first] = alias.second;
    }
  }
  RebindAllQNames();
  schema_emitted = true;
  if (on_schema) {
    on_schema(columns);
  }
  if (stop_after_schema) {
    stopped_early = true;
    return;
  }
  direct_chunk_active = static_cast<bool>(on_chunk);
  ReplayBufferedRows();
}

void MsBinXmlDirectParser::ReplayBufferedRows() {
  if (buffered_rows.empty()) {
    return;
  }
  if (!direct_chunk_active) {
    buffered_rows.clear();
    return;
  }
  for (auto &buffered : buffered_rows) {
    if (!current_chunk) {
      AcquireChunk();
    }
    for (auto &entry : buffered) {
      auto col_idx = ResolveColumnIndex(entry.first);
      if (col_idx < 0 || static_cast<idx_t>(col_idx) >= col_targets.size()) {
        continue;
      }
      auto &val = entry.second;
      if (val.IsNull()) {
        continue;
      }
      WriteValueToTarget(col_targets[col_idx], val);
    }
    row_idx++;
    produced_rows++;
    if (row_idx >= STANDARD_VECTOR_SIZE) {
      if (!FlushCurrentChunk()) {
        buffered_rows.clear();
        return;
      }
    }
  }
  buffered_rows.clear();
}

void MsBinXmlDirectParser::WriteDirectUtf8(ColumnTarget &t, const char *str,
                                           idx_t len) {
  if (t.type_id != LogicalTypeId::VARCHAR) {
    auto val = CoerceXmlValue(std::string(str, len), t.coercion);
    if (!val.IsNull()) {
      WriteValueToTarget(t, val);
    }
    if (!elem_stack.empty()) {
      elem_stack.back().has_value = true;
    }
    return;
  }
  if (!elem_stack.empty() && elem_stack.back().has_value &&
      !FlatVector::IsNull(*t.vector, row_idx)) {
    auto existing = reinterpret_cast<string_t *>(t.data)[row_idx];
    std::string combined;
    combined.reserve(existing.GetSize() + len);
    combined.append(existing.GetData(), existing.GetSize());
    combined.append(str, len);
    string_t s;
    if (combined.size() <= string_t::INLINE_LENGTH) {
      s = string_t(combined.data(),
                   UnsafeNumericCast<uint32_t>(combined.size()));
    } else {
      if (!t.heap) {
        t.heap = &StringVector::GetStringHeap(*t.vector);
      }
      s = t.heap->AddBlobToHeap(combined.data(), combined.size());
    }
    reinterpret_cast<string_t *>(t.data)[row_idx] = s;
    MarkValid(t.validity, row_idx);
    return;
  }
  string_t s;
  if (len <= string_t::INLINE_LENGTH) {
    s = string_t(str, UnsafeNumericCast<uint32_t>(len));
  } else {
    if (!t.heap) {
      t.heap = &StringVector::GetStringHeap(*t.vector);
    }
    s = t.heap->AddBlobToHeap(str, len);
  }
  reinterpret_cast<string_t *>(t.data)[row_idx] = s;
  MarkValid(t.validity, row_idx);
  if (!elem_stack.empty()) {
    elem_stack.back().has_value = true;
  }
}

void MsBinXmlDirectParser::WriteDirectInt64(ColumnTarget &t, int64_t v) {
  switch (t.type_id) {
  case LogicalTypeId::BIGINT:
    reinterpret_cast<int64_t *>(t.data)[row_idx] = v;
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::DOUBLE:
    reinterpret_cast<double *>(t.data)[row_idx] = static_cast<double>(v);
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::UBIGINT:
    if (v >= 0) {
      reinterpret_cast<uint64_t *>(t.data)[row_idx] = static_cast<uint64_t>(v);
      MarkValid(t.validity, row_idx);
      return;
    }
    break;
  case LogicalTypeId::BOOLEAN:
    reinterpret_cast<bool *>(t.data)[row_idx] = (v != 0);
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::HUGEINT:
    reinterpret_cast<hugeint_t *>(t.data)[row_idx] = hugeint_t(v);
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::VARCHAR: {
    char buf[32];
    auto res = std::to_chars(buf, buf + sizeof(buf), v);
    WriteDirectUtf8(t, buf, static_cast<idx_t>(res.ptr - buf));
    return;
  }
  case LogicalTypeId::DATE:
  case LogicalTypeId::TIME:
  case LogicalTypeId::TIMESTAMP:
  case LogicalTypeId::TIMESTAMP_TZ:
    WriteDirectDouble(t, static_cast<double>(v));
    return;
  default:
    break;
  }
  WriteValueToTarget(t, Value::BIGINT(v));
}

void MsBinXmlDirectParser::WriteDirectUInt64(ColumnTarget &t, uint64_t v) {
  switch (t.type_id) {
  case LogicalTypeId::UBIGINT:
    reinterpret_cast<uint64_t *>(t.data)[row_idx] = v;
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::BIGINT:
    if (v <= static_cast<uint64_t>(NumericLimits<int64_t>::Maximum())) {
      reinterpret_cast<int64_t *>(t.data)[row_idx] = static_cast<int64_t>(v);
      MarkValid(t.validity, row_idx);
      return;
    }
    break;
  case LogicalTypeId::DOUBLE:
    reinterpret_cast<double *>(t.data)[row_idx] = static_cast<double>(v);
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::BOOLEAN:
    reinterpret_cast<bool *>(t.data)[row_idx] = (v != 0);
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::VARCHAR: {
    char buf[32];
    auto res = std::to_chars(buf, buf + sizeof(buf), v);
    WriteDirectUtf8(t, buf, static_cast<idx_t>(res.ptr - buf));
    return;
  }
  default:
    break;
  }
  WriteValueToTarget(t, Value::UBIGINT(v));
}

void MsBinXmlDirectParser::WriteDirectDouble(ColumnTarget &t, double v) {
  switch (t.type_id) {
  case LogicalTypeId::DOUBLE:
    reinterpret_cast<double *>(t.data)[row_idx] = v;
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::DATE:
  case LogicalTypeId::TIME:
  case LogicalTypeId::TIMESTAMP:
  case LogicalTypeId::TIMESTAMP_TZ: {
    date_t d;
    dtime_t tm;
    if (TryDecodeOleSerialDirect(v, ole_base_epoch_days, d, tm)) {
      WriteDirectTemporal(t, d, tm);
      return;
    }
    break;
  }
  case LogicalTypeId::BIGINT:
    if (std::isfinite(v)) {
      reinterpret_cast<int64_t *>(t.data)[row_idx] = static_cast<int64_t>(v);
      MarkValid(t.validity, row_idx);
      return;
    }
    break;
  case LogicalTypeId::VARCHAR: {
    char buf[48];
    auto n = std::snprintf(buf, sizeof(buf), "%.17g", v);
    if (n > 0) {
      WriteDirectUtf8(t, buf, static_cast<idx_t>(n));
    }
    return;
  }
  default:
    break;
  }
  WriteValueToTarget(t, Value::DOUBLE(v));
}

void MsBinXmlDirectParser::WriteDirectBool(ColumnTarget &t, bool v) {
  switch (t.type_id) {
  case LogicalTypeId::BOOLEAN:
    reinterpret_cast<bool *>(t.data)[row_idx] = v;
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::BIGINT:
    reinterpret_cast<int64_t *>(t.data)[row_idx] = v ? 1 : 0;
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::DOUBLE:
    reinterpret_cast<double *>(t.data)[row_idx] = v ? 1.0 : 0.0;
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::VARCHAR:
    if (v) {
      WriteDirectUtf8(t, "true", 4);
    } else {
      WriteDirectUtf8(t, "false", 5);
    }
    return;
  default:
    break;
  }
  WriteValueToTarget(t, Value::BOOLEAN(v));
}

void MsBinXmlDirectParser::WriteDirectMoney(ColumnTarget &t,
                                            int64_t raw_scaled_10000) {
  switch (t.type_id) {
  case LogicalTypeId::DOUBLE:
    reinterpret_cast<double *>(t.data)[row_idx] =
        static_cast<double>(raw_scaled_10000) / 10000.0;
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::BIGINT:
    reinterpret_cast<int64_t *>(t.data)[row_idx] = raw_scaled_10000 / 10000;
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::VARCHAR: {
    char buf[32];
    auto n = FormatScaledMoney(raw_scaled_10000, buf);
    WriteDirectUtf8(t, buf, n);
    return;
  }
  case LogicalTypeId::DATE:
  case LogicalTypeId::TIME:
  case LogicalTypeId::TIMESTAMP:
  case LogicalTypeId::TIMESTAMP_TZ:
    WriteDirectDouble(t, static_cast<double>(raw_scaled_10000) / 10000.0);
    return;
  default:
    WriteDirectDouble(t, static_cast<double>(raw_scaled_10000) / 10000.0);
    return;
  }
}

void MsBinXmlDirectParser::WriteDirectTemporal(ColumnTarget &t, date_t d,
                                               dtime_t tm, bool is_tz,
                                               int16_t tz_minutes) {
  switch (t.type_id) {
  case LogicalTypeId::DATE:
    reinterpret_cast<date_t *>(t.data)[row_idx] = d;
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::TIME:
    reinterpret_cast<dtime_t *>(t.data)[row_idx] = tm;
    MarkValid(t.validity, row_idx);
    return;
  case LogicalTypeId::TIMESTAMP: {
    auto ts = Timestamp::FromDatetime(d, tm);
    if (is_tz && tz_minutes != 0) {
      ts = timestamp_t(ts.value -
                       static_cast<int64_t>(tz_minutes) * 60LL * 1000000LL);
    }
    reinterpret_cast<timestamp_t *>(t.data)[row_idx] = ts;
    MarkValid(t.validity, row_idx);
    return;
  }
  case LogicalTypeId::TIMESTAMP_TZ: {
    auto ts = Timestamp::FromDatetime(d, tm);
    if (is_tz && tz_minutes != 0) {
      ts = timestamp_t(ts.value -
                       static_cast<int64_t>(tz_minutes) * 60LL * 1000000LL);
    }
    reinterpret_cast<timestamp_tz_t *>(t.data)[row_idx] = timestamp_tz_t(ts);
    MarkValid(t.validity, row_idx);
    return;
  }
  case LogicalTypeId::VARCHAR: {
    auto s = Timestamp::ToString(Timestamp::FromDatetime(d, tm));
    WriteDirectUtf8(t, s.data(), s.size());
    return;
  }
  default:
    WriteValueToTarget(t, Value::TIMESTAMP(Timestamp::FromDatetime(d, tm)));
    return;
  }
}

void MsBinXmlDirectParser::WriteDirectSqlDateTime(ColumnTarget &t,
                                                  int32_t day_part,
                                                  uint32_t tick_part) {
  int64_t micros =
      (static_cast<int64_t>(tick_part) * 1000000LL + 150LL) / 300LL;
  int64_t day_adjust = micros / kMicrosPerDay;
  micros %= kMicrosPerDay;
  int64_t epoch_days = static_cast<int64_t>(sql_datetime_base_epoch_days) +
                       static_cast<int64_t>(day_part) + day_adjust;
  auto d = Date::EpochDaysToDate(static_cast<int32_t>(epoch_days));
  WriteDirectTemporal(t, d, dtime_t(micros));
}

void MsBinXmlDirectParser::WriteDirectSmallDateTime(ColumnTarget &t,
                                                    int16_t days,
                                                    uint16_t minutes) {
  int64_t epoch_days = static_cast<int64_t>(sql_datetime_base_epoch_days) +
                       static_cast<int64_t>(days);
  auto d = Date::EpochDaysToDate(static_cast<int32_t>(epoch_days));
  auto tm = dtime_t(static_cast<int64_t>(minutes) * 60LL * 1000000LL);
  WriteDirectTemporal(t, d, tm);
}

void MsBinXmlDirectParser::WriteDirectUtf16(ColumnTarget &t,
                                            const uint8_t *utf16, idx_t units) {
  if (t.type_id == LogicalTypeId::VARCHAR) {
    if (!elem_stack.empty() && elem_stack.back().has_value &&
        !FlatVector::IsNull(*t.vector, row_idx)) {
      auto decoded = DecodeUtf16ToStdString(utf16, units);
      WriteDirectUtf8(t, decoded.data(), decoded.size());
      return;
    }
    if (units == 0) {
      reinterpret_cast<string_t *>(t.data)[row_idx] = string_t(uint32_t(0));
      MarkValid(t.validity, row_idx);
      if (!elem_stack.empty()) {
        elem_stack.back().has_value = true;
      }
      return;
    }
    bool ascii = IsAllAsciiUtf16(utf16, units);
    idx_t utf8_len = ascii ? units : ComputeUtf8Length(utf16, units);
    string_t s;
    if (utf8_len <= string_t::INLINE_LENGTH) {
      s = string_t(UnsafeNumericCast<uint32_t>(utf8_len));
      char *dst = s.GetDataWriteable();
      if (ascii) {
        PackAsciiUtf16(utf16, units, dst);
      } else {
        EncodeUtf16ToUtf8(utf16, units, dst);
      }
      s.Finalize();
    } else {
      if (!t.heap) {
        t.heap = &StringVector::GetStringHeap(*t.vector);
      }
      s = t.heap->CreateEmptyStringInHeap(utf8_len);
      char *dst = s.GetDataWriteable();
      if (ascii) {
        PackAsciiUtf16(utf16, units, dst);
      } else {
        EncodeUtf16ToUtf8(utf16, units, dst);
      }
      s.Finalize();
    }
    reinterpret_cast<string_t *>(t.data)[row_idx] = s;
    MarkValid(t.validity, row_idx);
    if (!elem_stack.empty()) {
      elem_stack.back().has_value = true;
    }
    return;
  }

  // Non-VARCHAR target with UTF-16LE text: stack fast path for short ASCII.
  if (units <= 120 && IsAllAsciiUtf16(utf16, units)) {
    char stack_buf[128];
    PackAsciiUtf16(utf16, units, stack_buf);
    idx_t b = 0;
    idx_t e = units;
    while (b < e && StringUtil::CharacterIsSpace(
                        static_cast<unsigned char>(stack_buf[b]))) {
      b++;
    }
    while (e > b && StringUtil::CharacterIsSpace(
                        static_cast<unsigned char>(stack_buf[e - 1]))) {
      e--;
    }
    idx_t trimmed_len = e - b;
    const char *p = stack_buf + b;
    if (trimmed_len == 0) {
      if (t.type_id == LogicalTypeId::BOOLEAN) {
        WriteDirectBool(t, false);
      }
      return;
    }
    bool has_amp = (std::memchr(p, '&', trimmed_len) != nullptr);
    if (!has_amp) {
      if (t.type_id == LogicalTypeId::BIGINT) {
        int64_t val = 0;
        auto res = std::from_chars(p, p + trimmed_len, val);
        if (res.ec == std::errc() && res.ptr == p + trimmed_len) {
          WriteDirectInt64(t, val);
          return;
        }
      } else if (t.type_id == LogicalTypeId::UBIGINT) {
        uint64_t val = 0;
        auto res = std::from_chars(p, p + trimmed_len, val);
        if (res.ec == std::errc() && res.ptr == p + trimmed_len) {
          WriteDirectUInt64(t, val);
          return;
        }
      } else if (t.type_id == LogicalTypeId::DOUBLE) {
        double val = 0;
        if (TryDoubleCast(p, trimmed_len, val, true)) {
          WriteDirectDouble(t, val);
          return;
        }
      } else if (t.type_id == LogicalTypeId::BOOLEAN) {
        if ((trimmed_len == 1 && p[0] == '1') ||
            (trimmed_len == 4 &&
             StringUtil::CIEquals(std::string(p, 4), "true"))) {
          WriteDirectBool(t, true);
          return;
        }
        if ((trimmed_len == 1 && p[0] == '0') ||
            (trimmed_len == 5 &&
             StringUtil::CIEquals(std::string(p, 5), "false"))) {
          WriteDirectBool(t, false);
          return;
        }
      }
    }
  }

  auto decoded = DecodeUtf16ToStdString(utf16, units);
  auto val = CoerceXmlValue(decoded, t.coercion);
  if (!val.IsNull()) {
    WriteValueToTarget(t, val);
  }
}

void MsBinXmlDirectParser::WriteValueToTarget(ColumnTarget &t,
                                              const Value &val) {
  if (val.IsNull()) {
    return;
  }
  const auto &target_type = t.vector->GetType();
  Value coerced = val;
  if (coerced.type().id() == LogicalTypeId::VARCHAR &&
      target_type.id() != LogicalTypeId::VARCHAR) {
    coerced = CoerceXmlValue(StringValue::Get(coerced), t.coercion);
    if (coerced.IsNull()) {
      return;
    }
  }
  if (coerced.type() != target_type) {
    if (!TrySetFlatVectorValue(*t.vector, row_idx, coerced, target_type)) {
      coerced = coerced.DefaultCastAs(target_type);
      if (!TrySetFlatVectorValue(*t.vector, row_idx, coerced, target_type)) {
        t.vector->SetValue(row_idx, coerced);
      }
    }
  } else {
    if (!TrySetFlatVectorValue(*t.vector, row_idx, coerced, target_type)) {
      t.vector->SetValue(row_idx, coerced);
    }
  }
  MarkValid(t.validity, row_idx);
}

void MsBinXmlDirectParser::HandleCellValueFallback(int32_t col_idx,
                                                   const Value &val) {
  if (direct_chunk_active && col_idx >= 0 &&
      static_cast<idx_t>(col_idx) < columns.size()) {
    if (!current_chunk) {
      AcquireChunk();
    }
    if (val.IsNull()) {
      FlatVector::SetNull(*col_targets[col_idx].vector, row_idx, true);
    } else {
      WriteValueToTarget(col_targets[col_idx], val);
    }
    if (!elem_stack.empty()) {
      elem_stack.back().has_value = true;
    }
    return;
  }
  if (!elem_stack.empty()) {
    auto &top = elem_stack.back();
    if (top.has_value && !current_buffered_row.empty()) {
      auto &prev = current_buffered_row.back().second;
      if (!prev.IsNull() && !val.IsNull() &&
          prev.type().id() == LogicalTypeId::VARCHAR &&
          val.type().id() == LogicalTypeId::VARCHAR) {
        prev = Value(StringValue::Get(prev) + StringValue::Get(val));
      } else {
        prev = val;
      }
      return;
    }
    auto qid = top.qname_id;
    std::string cell_name = (qid > 0 && qid < qnames.size())
                                ? DecodeXMLName(qnames[qid].local_name)
                                : std::string();
    current_buffered_row.emplace_back(std::move(cell_name), val);
    top.has_value = true;
  }
}

void MsBinXmlDirectParser::RefineExplicitRow() {
  for (const auto &entry : current_buffered_row) {
    auto col_idx = ResolveColumnIndex(entry.first);
    if (col_idx < 0 || static_cast<idx_t>(col_idx) >= columns.size()) {
      continue;
    }
    auto inferred_type = InferLogicalType(entry.second);
    if (inferred_type.id() == LogicalTypeId::SQLNULL) {
      continue;
    }
    auto &col = columns[col_idx];
    if (static_cast<idx_t>(col_idx) < untyped_explicit_columns.size() &&
        untyped_explicit_columns[col_idx]) {
      col.duckdb_type = MergeLogicalTypes(col.duckdb_type, inferred_type);
      col.coercion_kind = CoercionKindFromLogicalType(col.duckdb_type);
      continue;
    }
    if (static_cast<idx_t>(col_idx) < datetime_explicit_columns.size() &&
        datetime_explicit_columns[col_idx]) {
      auto cur_id = col.duckdb_type.id();
      auto inf_id = inferred_type.id();
      if (inf_id == LogicalTypeId::TIME) {
        if (!datetime_saw_non_time[col_idx] &&
            (cur_id == LogicalTypeId::TIMESTAMP ||
             cur_id == LogicalTypeId::TIMESTAMP_TZ)) {
          col.duckdb_type = LogicalType::TIME;
          col.coercion_kind = XmlaCoercionKind::TIME;
        }
      } else {
        datetime_saw_non_time[col_idx] = true;
        if (cur_id == LogicalTypeId::TIME) {
          col.duckdb_type = MapXmlTypeToLogicalType(col.source_type);
          col.coercion_kind = CoercionKindFromLogicalType(col.duckdb_type);
        }
      }
    }
  }
}

void MsBinXmlDirectParser::UpdateInferredRow() {
  for (const auto &entry : current_buffered_row) {
    auto inferred_type = InferLogicalType(entry.second);
    auto it = column_indexes.find(entry.first);
    if (it == column_indexes.end()) {
      XmlaColumn col;
      col.name = entry.first;
      col.duckdb_type = inferred_type;
      col.coercion_kind = CoercionKindFromLogicalType(inferred_type);
      column_indexes[col.name] = columns.size();
      columns.push_back(std::move(col));
      continue;
    }
    auto &col = columns[it->second];
    col.duckdb_type = MergeLogicalTypes(col.duckdb_type, inferred_type);
    col.coercion_kind = CoercionKindFromLogicalType(col.duckdb_type);
  }
}

void MsBinXmlDirectParser::FinishRow() {
  if (!schema_emitted) {
    if (explicit_schema) {
      RefineExplicitRow();
      if (on_chunk) {
        buffered_rows.push_back(std::move(current_buffered_row));
      }
      current_buffered_row.clear();
      explicit_refinement_rows++;
      if (explicit_refinement_rows >= MAX_EXPLICIT_REFINEMENT_ROWS) {
        EmitSchemaAndInitChunks();
      }
      return;
    }
    UpdateInferredRow();
    if (on_chunk) {
      buffered_rows.push_back(std::move(current_buffered_row));
      if (buffered_rows.size() >= MAX_INFERRED_BUFFER_ROWS) {
        if (!columns.empty()) {
          EmitSchemaAndInitChunks();
        } else {
          buffered_rows.clear();
        }
      }
    }
    current_buffered_row.clear();
    return;
  }
  if (!direct_chunk_active) {
    return;
  }
  if (!current_chunk) {
    AcquireChunk();
  }
  row_idx++;
  produced_rows++;
  if (row_idx >= STANDARD_VECTOR_SIZE) {
    FlushCurrentChunk();
  }
  if (!stopped_early && should_stop && (produced_rows & 63u) == 0 &&
      should_stop()) {
    stopped_early = true;
  }
}

MsBinXmlDirectParser::ParseStatus
MsBinXmlDirectParser::TryParseHeader(const uint8_t *buf, idx_t len, idx_t &pos,
                                     bool is_final) {
  if (len - pos < 5) {
    if (is_final) {
      throw IOException("SSAS binary XML header ended unexpectedly");
    }
    return ParseStatus::NEED_MORE;
  }
  if (buf[pos] != 0xDF || buf[pos + 1] != 0xFF || buf[pos + 2] > 0x02 ||
      buf[pos + 3] != 0xB0 || buf[pos + 4] != 0x04) {
    throw IOException("SSAS binary XML unsupported token 0x%02x at offset 0",
                      static_cast<unsigned int>(buf[pos]));
  }
  doc_version = buf[pos + 2];
  pos += 5;
  header_parsed = true;
  return ParseStatus::OK;
}

MsBinXmlDirectParser::ParseStatus
MsBinXmlDirectParser::TryParseAttribute(const uint8_t *buf, idx_t len,
                                        idx_t &pos, bool is_final) {
  idx_t q = pos;
  uint32_t qid = 0;
  if (!TryReadMb32(buf, len, q, qid)) {
    return ParseStatus::NEED_MORE;
  }
  if (qid == 0 || qid >= qnames.size()) {
    throw IOException("SSAS binary XML attribute qname id %u was not defined",
                      qid);
  }
  auto attr_kind = qnames[qid].attr_kind;
  bool in_elem = !elem_stack.empty();
  auto elem_kind = in_elem ? elem_stack.back().kind : QNameKind::OTHER;
  bool need_text =
      (inside_schema > 0 &&
       (elem_kind == QNameKind::ELEMENT ||
        elem_kind == QNameKind::COMPLEX_TYPE) &&
       attr_kind != AttrKind::NONE) ||
      (elem_kind == QNameKind::SESSION && attr_kind == AttrKind::SESSION_ID) ||
      (in_elem && elem_stack.back().is_cell && attr_kind == AttrKind::NIL);

  std::string captured;
  while (true) {
    if (q >= len) {
      if (is_final) {
        break;
      }
      return ParseStatus::NEED_MORE;
    }
    uint8_t next = buf[q];
    if (next >= TOK_FLUSH) {
      break;
    }
    q++;
    if (need_text) {
      std::string part;
      if (!TryReadAtomicAsUtf8(next, buf, len, q, part)) {
        return ParseStatus::NEED_MORE;
      }
      captured += part;
    } else {
      if (!TrySkipAtomicPayload(next, buf, len, q)) {
        return ParseStatus::NEED_MORE;
      }
    }
  }

  // Commit state mutations only after full attribute parsed.
  pos = q;
  if (need_text) {
    if (elem_kind == QNameKind::SESSION && attr_kind == AttrKind::SESSION_ID &&
        !captured.empty()) {
      session_id = captured;
      pending_attrs.session_id = captured;
    } else if (in_elem && elem_stack.back().is_cell &&
               attr_kind == AttrKind::NIL) {
      if (StringUtil::CIEquals(captured, "true") || captured == "1") {
        elem_stack.back().saw_nil = true;
      }
    } else if (inside_schema > 0) {
      switch (attr_kind) {
      case AttrKind::NAME:
        pending_attrs.name = std::move(captured);
        break;
      case AttrKind::FIELD:
        pending_attrs.field = std::move(captured);
        break;
      case AttrKind::TYPE:
        pending_attrs.type = std::move(captured);
        break;
      case AttrKind::MIN_OCCURS:
        pending_attrs.min_occurs = std::move(captured);
        break;
      case AttrKind::NILLABLE:
        pending_attrs.nillable = std::move(captured);
        break;
      default:
        break;
      }
    }
  }
  return ParseStatus::OK;
}

MsBinXmlDirectParser::ParseStatus
MsBinXmlDirectParser::TryParseAtomicValue(uint8_t token, const uint8_t *buf,
                                          idx_t len, idx_t &pos,
                                          bool /*is_final*/) {
  idx_t q = pos;
  bool in_elem = !elem_stack.empty();
  bool is_fault_text =
      in_elem && (elem_stack.back().kind == QNameKind::FAULT_CODE ||
                  elem_stack.back().kind == QNameKind::FAULT_STRING);
  bool is_cell =
      in_elem && elem_stack.back().is_cell && !elem_stack.back().saw_nil;
  int32_t col_idx = is_cell ? elem_stack.back().col_idx : -1;

  // Fast skip when not inside a data cell or fault text!
  if (!is_cell && !is_fault_text) {
    if (!TrySkipAtomicPayload(token, buf, len, q)) {
      return ParseStatus::NEED_MORE;
    }
    pos = q;
    return ParseStatus::OK;
  }

  if (is_fault_text) {
    std::string part;
    if (!TryReadAtomicAsUtf8(token, buf, len, q, part)) {
      return ParseStatus::NEED_MORE;
    }
    pos = q;
    current_fault_text += part;
    return ParseStatus::OK;
  }

  // Hot path: direct columnar write into current DataChunk!
  bool direct = direct_chunk_active && col_idx >= 0 &&
                static_cast<idx_t>(col_idx) < columns.size();

  switch (token) {
  case TOK_SQL_NCHAR:
  case TOK_SQL_NVARCHAR:
  case TOK_SQL_NTEXT: {
    const uint8_t *utf16 = nullptr;
    idx_t units = 0;
    if (!TryReadTextDataSpan(buf, len, q, utf16, units)) {
      return ParseStatus::NEED_MORE;
    }
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectUtf16(col_targets[col_idx], utf16, units);
    } else {
      auto text = DecodeUtf16ToStdString(utf16, units);
      auto kind =
          (col_idx >= 0 && static_cast<idx_t>(col_idx) < columns.size() &&
           !(col_idx < static_cast<int32_t>(untyped_explicit_columns.size()) &&
             untyped_explicit_columns[col_idx]) &&
           !(col_idx < static_cast<int32_t>(datetime_explicit_columns.size()) &&
             datetime_explicit_columns[col_idx]))
              ? columns[col_idx].coercion_kind
              : XmlaCoercionKind::INFER;
      HandleCellValueFallback(col_idx, CoerceXmlValue(text, kind));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_FLOAT: {
    if (len - q < 8) {
      return ParseStatus::NEED_MORE;
    }
    uint64_t raw = LoadLE64(buf + q);
    q += 8;
    double v;
    std::memcpy(&v, &raw, sizeof(v));
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectDouble(col_targets[col_idx], v);
    } else {
      HandleCellValueFallback(col_idx, Value::DOUBLE(v));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_BIGINT: {
    if (len - q < 8) {
      return ParseStatus::NEED_MORE;
    }
    int64_t v = static_cast<int64_t>(LoadLE64(buf + q));
    q += 8;
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectInt64(col_targets[col_idx], v);
    } else {
      HandleCellValueFallback(col_idx, Value::BIGINT(v));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_INT: {
    if (len - q < 4) {
      return ParseStatus::NEED_MORE;
    }
    int32_t v = static_cast<int32_t>(LoadLE32(buf + q));
    q += 4;
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectInt64(col_targets[col_idx], v);
    } else {
      HandleCellValueFallback(col_idx, Value::BIGINT(v));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_SMALLINT: {
    if (len - q < 2) {
      return ParseStatus::NEED_MORE;
    }
    int16_t v = static_cast<int16_t>(LoadLE16(buf + q));
    q += 2;
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectInt64(col_targets[col_idx], v);
    } else {
      HandleCellValueFallback(col_idx, Value::BIGINT(v));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_TINYINT: {
    if (len - q < 1) {
      return ParseStatus::NEED_MORE;
    }
    uint8_t v = buf[q++];
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectInt64(col_targets[col_idx], v);
    } else {
      HandleCellValueFallback(col_idx, Value::BIGINT(v));
    }
    return ParseStatus::OK;
  }
  case TOK_XSD_BYTE: {
    if (len - q < 1) {
      return ParseStatus::NEED_MORE;
    }
    int8_t v = static_cast<int8_t>(buf[q++]);
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectInt64(col_targets[col_idx], v);
    } else {
      HandleCellValueFallback(col_idx, Value::BIGINT(v));
    }
    return ParseStatus::OK;
  }
  case TOK_XSD_USHORT: {
    if (len - q < 2) {
      return ParseStatus::NEED_MORE;
    }
    uint16_t v = LoadLE16(buf + q);
    q += 2;
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectUInt64(col_targets[col_idx], v);
    } else {
      HandleCellValueFallback(col_idx, Value::UBIGINT(v));
    }
    return ParseStatus::OK;
  }
  case TOK_XSD_UINT: {
    if (len - q < 4) {
      return ParseStatus::NEED_MORE;
    }
    uint32_t v = LoadLE32(buf + q);
    q += 4;
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectUInt64(col_targets[col_idx], v);
    } else {
      HandleCellValueFallback(col_idx, Value::UBIGINT(v));
    }
    return ParseStatus::OK;
  }
  case TOK_XSD_ULONG: {
    if (len - q < 8) {
      return ParseStatus::NEED_MORE;
    }
    uint64_t v = LoadLE64(buf + q);
    q += 8;
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectUInt64(col_targets[col_idx], v);
    } else {
      HandleCellValueFallback(col_idx, Value::UBIGINT(v));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_REAL: {
    if (len - q < 4) {
      return ParseStatus::NEED_MORE;
    }
    uint32_t raw = LoadLE32(buf + q);
    q += 4;
    float f;
    std::memcpy(&f, &raw, sizeof(f));
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectDouble(col_targets[col_idx], static_cast<double>(f));
    } else {
      HandleCellValueFallback(col_idx, Value::DOUBLE(static_cast<double>(f)));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_MONEY: {
    if (len - q < 8) {
      return ParseStatus::NEED_MORE;
    }
    int64_t raw = static_cast<int64_t>(LoadLE64(buf + q));
    q += 8;
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectMoney(col_targets[col_idx], raw);
    } else {
      HandleCellValueFallback(
          col_idx, Value::DOUBLE(static_cast<double>(raw) / 10000.0));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_SMALLMONEY: {
    if (len - q < 4) {
      return ParseStatus::NEED_MORE;
    }
    int32_t raw = static_cast<int32_t>(LoadLE32(buf + q));
    q += 4;
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectMoney(col_targets[col_idx], raw);
    } else {
      HandleCellValueFallback(
          col_idx, Value::DOUBLE(static_cast<double>(raw) / 10000.0));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_BIT:
  case TOK_XSD_BOOLEAN: {
    if (len - q < 1) {
      return ParseStatus::NEED_MORE;
    }
    bool v = (buf[q++] != 0);
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectBool(col_targets[col_idx], v);
    } else {
      HandleCellValueFallback(col_idx, Value::BOOLEAN(v));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_DATETIME: {
    if (len - q < 8) {
      return ParseStatus::NEED_MORE;
    }
    int32_t day_part = static_cast<int32_t>(LoadLE32(buf + q));
    uint32_t tick_part = LoadLE32(buf + q + 4);
    q += 8;
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectSqlDateTime(col_targets[col_idx], day_part, tick_part);
    } else {
      int64_t micros =
          (static_cast<int64_t>(tick_part) * 1000000LL + 150LL) / 300LL;
      int64_t day_adj = micros / kMicrosPerDay;
      micros %= kMicrosPerDay;
      int64_t ed = static_cast<int64_t>(sql_datetime_base_epoch_days) +
                   static_cast<int64_t>(day_part) + day_adj;
      auto d = Date::EpochDaysToDate(static_cast<int32_t>(ed));
      if (ed == ole_base_epoch_days) {
        HandleCellValueFallback(col_idx, Value::TIME(dtime_t(micros)));
      } else {
        HandleCellValueFallback(
            col_idx,
            Value::TIMESTAMP(Timestamp::FromDatetime(d, dtime_t(micros))));
      }
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_SMALLDATETIME: {
    if (len - q < 4) {
      return ParseStatus::NEED_MORE;
    }
    int16_t days = static_cast<int16_t>(LoadLE16(buf + q));
    uint16_t mins = LoadLE16(buf + q + 2);
    q += 4;
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectSmallDateTime(col_targets[col_idx], days, mins);
    } else {
      auto d = Date::EpochDaysToDate(sql_datetime_base_epoch_days + days);
      auto tm = dtime_t(static_cast<int64_t>(mins) * 60LL * 1000000LL);
      HandleCellValueFallback(col_idx,
                              Value::TIMESTAMP(Timestamp::FromDatetime(d, tm)));
    }
    return ParseStatus::OK;
  }
  case TOK_XSD_TIME: {
    if (len - q < 8) {
      return ParseStatus::NEED_MORE;
    }
    uint64_t packed = LoadLE64(buf + q);
    q += 8;
    pos = q;
    int64_t micros = static_cast<int64_t>(packed >> 2) * 1000LL;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectTemporal(col_targets[col_idx],
                          Date::EpochDaysToDate(ole_base_epoch_days),
                          dtime_t(micros));
    } else {
      HandleCellValueFallback(col_idx, Value::TIME(dtime_t(micros)));
    }
    return ParseStatus::OK;
  }
  case TOK_XSD_DATETIME: {
    if (len - q < 8) {
      return ParseStatus::NEED_MORE;
    }
    uint64_t packed = LoadLE64(buf + q);
    q += 8;
    pos = q;
    date_t d;
    dtime_t tm;
    DecodeXsdDateTimeGrid(packed, d, tm);
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectTemporal(col_targets[col_idx], d, tm);
    } else {
      if (Date::EpochDays(d) == ole_base_epoch_days) {
        HandleCellValueFallback(col_idx, Value::TIME(tm));
      } else {
        HandleCellValueFallback(
            col_idx, Value::TIMESTAMP(Timestamp::FromDatetime(d, tm)));
      }
    }
    return ParseStatus::OK;
  }
  case TOK_XSD_DATE: {
    if (len - q < 8) {
      return ParseStatus::NEED_MORE;
    }
    uint64_t packed = LoadLE64(buf + q);
    q += 8;
    pos = q;
    date_t d;
    DecodeXsdDateGrid(packed, d);
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectTemporal(col_targets[col_idx], d, dtime_t(0));
    } else {
      HandleCellValueFallback(col_idx, Value::DATE(d));
    }
    return ParseStatus::OK;
  }
  case TOK_XSD_DATE2: {
    if (len - q < 3) {
      return ParseStatus::NEED_MORE;
    }
    uint32_t days0001 = static_cast<uint32_t>(buf[q]) |
                        (static_cast<uint32_t>(buf[q + 1]) << 8) |
                        (static_cast<uint32_t>(buf[q + 2]) << 16);
    q += 3;
    pos = q;
    auto d = Date::EpochDaysToDate(year0001_base_epoch_days +
                                   static_cast<int32_t>(days0001));
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectTemporal(col_targets[col_idx], d, dtime_t(0));
    } else {
      HandleCellValueFallback(col_idx, Value::DATE(d));
    }
    return ParseStatus::OK;
  }
  case TOK_XSD_TIME2:
  case TOK_XSD_DATETIME2: {
    uint8_t prec = 0;
    uint64_t tval = 0;
    if (!TrySkipSqlTime(buf, len, q, prec, tval) || len - q < 3) {
      return ParseStatus::NEED_MORE;
    }
    uint32_t days0001 = static_cast<uint32_t>(buf[q]) |
                        (static_cast<uint32_t>(buf[q + 1]) << 8) |
                        (static_cast<uint32_t>(buf[q + 2]) << 16);
    q += 3;
    pos = q;
    auto d = Date::EpochDaysToDate(year0001_base_epoch_days +
                                   static_cast<int32_t>(days0001));
    auto tm = dtime_t(SqlTimeToMicros(prec, tval));
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectTemporal(col_targets[col_idx], d, tm);
    } else {
      if (token == TOK_XSD_TIME2 || Date::EpochDays(d) == ole_base_epoch_days) {
        HandleCellValueFallback(col_idx, Value::TIME(tm));
      } else {
        HandleCellValueFallback(
            col_idx, Value::TIMESTAMP(Timestamp::FromDatetime(d, tm)));
      }
    }
    return ParseStatus::OK;
  }
  case TOK_XSD_TIMEOFFSET:
  case TOK_XSD_DATETIMEOFFSET:
  case TOK_XSD_DATEOFFSET: {
    uint8_t prec = 0;
    uint64_t tval = 0;
    if (!TrySkipSqlTime(buf, len, q, prec, tval) || len - q < 5) {
      return ParseStatus::NEED_MORE;
    }
    uint32_t days0001 = static_cast<uint32_t>(buf[q]) |
                        (static_cast<uint32_t>(buf[q + 1]) << 8) |
                        (static_cast<uint32_t>(buf[q + 2]) << 16);
    int16_t tz_min = static_cast<int16_t>(LoadLE16(buf + q + 3));
    q += 5;
    pos = q;
    auto d = (token == TOK_XSD_TIMEOFFSET)
                 ? Date::EpochDaysToDate(ole_base_epoch_days)
                 : Date::EpochDaysToDate(year0001_base_epoch_days +
                                         static_cast<int32_t>(days0001));
    auto tm = (token == TOK_XSD_DATEOFFSET)
                  ? dtime_t(0)
                  : dtime_t(SqlTimeToMicros(prec, tval));
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectTemporal(col_targets[col_idx], d, tm, true, tz_min);
    } else {
      auto ts = Timestamp::FromDatetime(d, tm);
      ts = timestamp_t(ts.value -
                       static_cast<int64_t>(tz_min) * 60LL * 1000000LL);
      HandleCellValueFallback(col_idx, Value::TIMESTAMPTZ(timestamp_tz_t(ts)));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_DECIMAL:
  case TOK_SQL_NUMERIC:
  case TOK_XSD_DECIMAL: {
    const uint8_t *raw = nullptr;
    idx_t sz = 0;
    if (!TryReadBlobSpan(buf, len, q, raw, sz)) {
      return ParseStatus::NEED_MORE;
    }
    pos = q;
    double dval = 0.0;
    auto s = FormatBinXmlDecimal(raw, sz, &dval);
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      auto &t = col_targets[col_idx];
      if (t.type_id == LogicalTypeId::VARCHAR) {
        WriteDirectUtf8(t, s.data(), s.size());
      } else {
        WriteDirectDouble(t, dval);
      }
    } else {
      HandleCellValueFallback(col_idx, Value::DOUBLE(dval));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_UUID: {
    if (len - q < 16) {
      return ParseStatus::NEED_MORE;
    }
    auto s = FormatGuid(buf + q);
    q += 16;
    pos = q;
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectUtf8(col_targets[col_idx], s.data(), s.size());
    } else {
      HandleCellValueFallback(col_idx, Value(s));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_CHAR:
  case TOK_SQL_VARCHAR:
  case TOK_SQL_TEXT: {
    const uint8_t *raw = nullptr;
    idx_t sz = 0;
    if (!TryReadBlobSpan(buf, len, q, raw, sz)) {
      return ParseStatus::NEED_MORE;
    }
    pos = q;
    std::string s;
    if (sz >= 4) {
      uint32_t cp = LoadLE32(raw);
      if (cp == 1200 && ((sz - 4) % 2) == 0) {
        if (direct) {
          if (!current_chunk) {
            AcquireChunk();
          }
          WriteDirectUtf16(col_targets[col_idx], raw + 4, (sz - 4) / 2);
          return ParseStatus::OK;
        }
        s = DecodeUtf16ToStdString(raw + 4, (sz - 4) / 2);
      } else {
        s.assign(reinterpret_cast<const char *>(raw + 4), sz - 4);
      }
    }
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      auto &t = col_targets[col_idx];
      if (t.type_id == LogicalTypeId::VARCHAR) {
        WriteDirectUtf8(t, s.data(), s.size());
      } else {
        WriteValueToTarget(t, CoerceXmlValue(s, t.coercion));
      }
    } else {
      HandleCellValueFallback(col_idx,
                              CoerceXmlValue(s, XmlaCoercionKind::INFER));
    }
    return ParseStatus::OK;
  }
  case TOK_SQL_BINARY:
  case TOK_SQL_VARBINARY:
  case TOK_SQL_IMAGE:
  case TOK_SQL_UDT:
  case TOK_XSD_BINHEX:
  case TOK_XSD_BASE64: {
    const uint8_t *raw = nullptr;
    idx_t sz = 0;
    if (!TryReadBlobSpan(buf, len, q, raw, sz)) {
      return ParseStatus::NEED_MORE;
    }
    pos = q;
    std::string s = (token == TOK_XSD_BINHEX) ? EncodeHexUpper(raw, sz)
                                              : EncodeBase64(raw, sz);
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectUtf8(col_targets[col_idx], s.data(), s.size());
    } else {
      HandleCellValueFallback(col_idx, Value(s));
    }
    return ParseStatus::OK;
  }
  case TOK_XSD_QNAME: {
    uint32_t qid = 0;
    if (!TryReadMb32(buf, len, q, qid)) {
      return ParseStatus::NEED_MORE;
    }
    pos = q;
    const std::string &s =
        (qid > 0 && qid < qnames.size()) ? qnames[qid].local_name : names[0];
    if (direct) {
      if (!current_chunk) {
        AcquireChunk();
      }
      WriteDirectUtf8(col_targets[col_idx], s.data(), s.size());
    } else {
      HandleCellValueFallback(col_idx, Value(s));
    }
    return ParseStatus::OK;
  }
  default:
    throw IOException("SSAS binary XML unsupported token 0x%02x",
                      static_cast<unsigned int>(token));
  }
}

MsBinXmlDirectParser::ParseStatus
MsBinXmlDirectParser::TryParseOne(const uint8_t *buf, idx_t len, idx_t &pos,
                                  bool is_final) {
  if (!header_parsed) {
    return TryParseHeader(buf, len, pos, is_final);
  }
  if (pos >= len) {
    return ParseStatus::NEED_MORE;
  }
  idx_t q = pos;
  uint8_t tok = buf[q++];

  switch (tok) {
  case TOK_XMLDECL: {
    const uint8_t *p = nullptr;
    idx_t u = 0;
    if (!TryReadTextDataSpan(buf, len, q, p, u)) {
      return ParseStatus::NEED_MORE;
    }
    if (q >= len) {
      return ParseStatus::NEED_MORE;
    }
    if (buf[q] == TOK_ENCODING) {
      q++;
      if (!TryReadTextDataSpan(buf, len, q, p, u)) {
        return ParseStatus::NEED_MORE;
      }
      if (q >= len) {
        return ParseStatus::NEED_MORE;
      }
    }
    // 1 raw standalone byte (0x00, 0x01, or 0x02)
    q++;
    pos = q;
    return ParseStatus::OK;
  }
  case TOK_NAMEDEF: {
    const uint8_t *utf16 = nullptr;
    idx_t units = 0;
    if (!TryReadTextDataSpan(buf, len, q, utf16, units)) {
      return ParseStatus::NEED_MORE;
    }
    if (names.size() >= MAX_NAMES) {
      throw IOException("SSAS binary XML name table exceeded limit");
    }
    names.push_back(DecodeUtf16ToStdString(utf16, units));
    pos = q;
    return ParseStatus::OK;
  }
  case TOK_QNAMEDEF: {
    uint32_t uri_id = 0;
    uint32_t prefix_id = 0;
    uint32_t local_id = 0;
    if (!TryReadMb32(buf, len, q, uri_id) ||
        !TryReadMb32(buf, len, q, prefix_id) ||
        !TryReadMb32(buf, len, q, local_id)) {
      return ParseStatus::NEED_MORE;
    }
    if (uri_id >= names.size() || prefix_id >= names.size() ||
        local_id >= names.size()) {
      throw IOException("SSAS binary XML qname referenced undefined name id");
    }
    if (qnames.size() >= MAX_NAMES) {
      throw IOException("SSAS binary XML qname table exceeded limit");
    }
    QNameEntry entry;
    const std::string &raw_local =
        (local_id != 0) ? names[local_id] : names[prefix_id];
    entry.local_name = ExtractLocalName(raw_local);
    if (entry.local_name == "row") {
      entry.kind = QNameKind::ROW;
    } else if (entry.local_name == "schema") {
      entry.kind = QNameKind::SCHEMA;
    } else if (entry.local_name == "complexType") {
      entry.kind = QNameKind::COMPLEX_TYPE;
    } else if (entry.local_name == "element") {
      entry.kind = QNameKind::ELEMENT;
    } else if (StringUtil::CIEquals(entry.local_name, "Session")) {
      entry.kind = QNameKind::SESSION;
    } else if (StringUtil::CIEquals(entry.local_name, "Fault")) {
      entry.kind = QNameKind::FAULT;
    } else if (StringUtil::CIEquals(entry.local_name, "faultcode")) {
      entry.kind = QNameKind::FAULT_CODE;
    } else if (StringUtil::CIEquals(entry.local_name, "faultstring")) {
      entry.kind = QNameKind::FAULT_STRING;
    }

    if (StringUtil::CIEquals(entry.local_name, "name")) {
      entry.attr_kind = AttrKind::NAME;
    } else if (StringUtil::CIEquals(entry.local_name, "field")) {
      entry.attr_kind = AttrKind::FIELD;
    } else if (StringUtil::CIEquals(entry.local_name, "type")) {
      entry.attr_kind = AttrKind::TYPE;
    } else if (StringUtil::CIEquals(entry.local_name, "minOccurs")) {
      entry.attr_kind = AttrKind::MIN_OCCURS;
    } else if (StringUtil::CIEquals(entry.local_name, "nillable")) {
      entry.attr_kind = AttrKind::NILLABLE;
    } else if (StringUtil::CIEquals(entry.local_name, "nil")) {
      entry.attr_kind = AttrKind::NIL;
    } else if (StringUtil::CIEquals(entry.local_name, "SessionId")) {
      entry.attr_kind = AttrKind::SESSION_ID;
    }

    entry.col_idx = (schema_emitted || explicit_schema)
                        ? ResolveColumnIndex(entry.local_name)
                        : -1;
    qname_col.push_back(entry.col_idx);
    qnames.push_back(std::move(entry));
    pos = q;
    return ParseStatus::OK;
  }
  case TOK_ELEM: {
    uint32_t qid = 0;
    if (!TryReadMb32(buf, len, q, qid)) {
      return ParseStatus::NEED_MORE;
    }
    if (qid == 0 || qid >= qnames.size()) {
      throw IOException("SSAS binary XML element qname id %u was not defined",
                        qid);
    }
    if (elem_stack.size() >= MAX_NESTING_DEPTH) {
      throw IOException("SSAS binary XML nesting depth exceeded limit");
    }
    pos = q;
    const auto &qn = qnames[qid];
    bool parent_is_row = !elem_stack.empty() &&
                         elem_stack.back().kind == QNameKind::ROW &&
                         inside_schema == 0;
    ElementFrame frame;
    frame.kind = qn.kind;
    frame.qname_id = qid;
    if (parent_is_row && qn.kind != QNameKind::ROW) {
      frame.is_cell = true;
      frame.col_idx = qname_col[qid];
      frame.is_inferred_cell = !schema_emitted;
    }
    if (qn.kind == QNameKind::SCHEMA) {
      inside_schema++;
    } else if (inside_schema > 0 && (qn.kind == QNameKind::ELEMENT ||
                                     qn.kind == QNameKind::COMPLEX_TYPE)) {
      pending_attrs.Clear();
    } else if (qn.kind == QNameKind::ROW && inside_schema == 0) {
      if (!schema_emitted) {
        current_buffered_row.clear();
      }
    } else if (qn.kind == QNameKind::FAULT_CODE ||
               qn.kind == QNameKind::FAULT_STRING) {
      current_fault_text.clear();
    }
    elem_stack.push_back(frame);
    return ParseStatus::OK;
  }
  case TOK_ATTR: {
    auto st = TryParseAttribute(buf, len, q, is_final);
    if (st == ParseStatus::OK) {
      pos = q;
    }
    return st;
  }
  case TOK_ENDATTRS: {
    pos = q;
    if (!elem_stack.empty()) {
      auto &top = elem_stack.back();
      if (inside_schema > 0 && top.kind == QNameKind::COMPLEX_TYPE &&
          StringUtil::CIEquals(pending_attrs.name, "row")) {
        top.is_row_complex_type = true;
        inside_row_complex_type++;
      }
    }
    return ParseStatus::OK;
  }
  case TOK_ENDELEM: {
    pos = q;
    if (elem_stack.empty()) {
      return ParseStatus::OK;
    }
    auto frame = elem_stack.back();
    elem_stack.pop_back();

    if (frame.kind == QNameKind::ROW && inside_schema == 0) {
      FinishRow();
      return stopped_early ? ParseStatus::STOPPED : ParseStatus::OK;
    }
    if (frame.kind == QNameKind::ELEMENT && inside_schema > 0 &&
        inside_row_complex_type > 0) {
      auto xml_name = DecodeXMLName(pending_attrs.name);
      auto field_name = DecodeXMLName(pending_attrs.field);
      if (known_schema_locked) {
        if (xsd_column_ordinal < columns.size()) {
          RegisterColumnAlias(xml_name, xsd_column_ordinal);
          RegisterColumnAlias(field_name, xsd_column_ordinal);
        }
        xsd_column_ordinal++;
        pending_attrs.Clear();
        return ParseStatus::OK;
      }
      XmlaColumn col;
      col.name = xml_name;
      if (!field_name.empty() &&
          (xml_name.empty() || IsCompactXmlaCellAlias(xml_name))) {
        col.name = field_name;
      }
      col.source_type = pending_attrs.type;
      bool is_untyped = IsUntypedXmlSourceType(col.source_type);
      if (is_untyped) {
        col.duckdb_type = LogicalType::SQLNULL;
        col.coercion_kind = XmlaCoercionKind::INFER;
      } else {
        col.duckdb_type = MapXmlTypeToLogicalType(col.source_type);
        col.coercion_kind = CoercionKindFromXmlType(col.source_type);
      }
      if (col.name.empty()) {
        col.name = "column_" + std::to_string(columns.size());
        col.coercion_kind = CoercionKindFromLogicalType(col.duckdb_type);
      }
      if (StringUtil::CIEquals(pending_attrs.nillable, "true")) {
        col.nullable = true;
        col.nullable_known = true;
      } else if (!pending_attrs.min_occurs.empty()) {
        col.nullable = (pending_attrs.min_occurs == "0");
        col.nullable_known = true;
      }
      bool is_dt =
          !is_untyped && (col.duckdb_type.id() == LogicalTypeId::TIMESTAMP ||
                          col.duckdb_type.id() == LogicalTypeId::TIMESTAMP_TZ);
      auto idx = columns.size();
      columns.push_back(std::move(col));
      untyped_explicit_columns.push_back(is_untyped);
      datetime_explicit_columns.push_back(is_dt);
      datetime_saw_non_time.push_back(false);
      RegisterColumnAlias(xml_name, idx);
      RegisterColumnAlias(field_name, idx);
      explicit_schema = true;
      pending_attrs.Clear();
      return ParseStatus::OK;
    }
    if (frame.is_row_complex_type && inside_row_complex_type > 0) {
      inside_row_complex_type--;
      return ParseStatus::OK;
    }
    if (frame.kind == QNameKind::SCHEMA && inside_schema > 0) {
      inside_schema--;
      if (inside_schema == 0) {
        if (known_schema_locked) {
          RebindAllQNames();
        } else if (explicit_schema && !columns.empty()) {
          for (idx_t i = 0; i < columns.size(); i++) {
            column_indexes[columns[i].name] = i;
          }
          for (const auto &alias : schema_aliases) {
            if (!alias.first.empty() && alias.second < columns.size()) {
              column_indexes[alias.first] = alias.second;
            }
          }
          RebindAllQNames();
          if (!NeedsExplicitSchemaRefinement()) {
            EmitSchemaAndInitChunks();
          }
        }
      }
      return stopped_early ? ParseStatus::STOPPED : ParseStatus::OK;
    }
    if (frame.kind == QNameKind::FAULT_CODE) {
      fault_code = Trimmed(UnescapeXML(current_fault_text));
      current_fault_text.clear();
      return ParseStatus::OK;
    }
    if (frame.kind == QNameKind::FAULT_STRING) {
      fault_message = Trimmed(UnescapeXML(current_fault_text));
      current_fault_text.clear();
      return ParseStatus::OK;
    }
    return ParseStatus::OK;
  }
  case TOK_FLUSH: {
    pos = q;
    names.resize(1);
    qnames.resize(1);
    qname_col.resize(1);
    return ParseStatus::OK;
  }
  case TOK_EXTN: {
    const uint8_t *p = nullptr;
    idx_t sz = 0;
    if (!TryReadBlobSpan(buf, len, q, p, sz)) {
      return ParseStatus::NEED_MORE;
    }
    pos = q;
    return ParseStatus::OK;
  }
  case TOK_NEST: {
    pos = q;
    if (nest_stack.size() >= MAX_NESTING_DEPTH) {
      throw IOException("SSAS binary XML nested document depth exceeded limit");
    }
    NestFrame nf;
    nf.names = std::move(names);
    nf.qnames = std::move(qnames);
    nf.qname_col = std::move(qname_col);
    nf.doc_version = doc_version;
    nest_stack.push_back(std::move(nf));
    names.clear();
    names.emplace_back();
    qnames.clear();
    qnames.emplace_back();
    qname_col.clear();
    qname_col.push_back(-1);
    header_parsed = false;
    return ParseStatus::OK;
  }
  case TOK_ENDNEST: {
    pos = q;
    if (!nest_stack.empty()) {
      auto nf = std::move(nest_stack.back());
      nest_stack.pop_back();
      names = std::move(nf.names);
      qnames = std::move(nf.qnames);
      qname_col = std::move(nf.qname_col);
      doc_version = nf.doc_version;
      header_parsed = true;
    }
    return ParseStatus::OK;
  }
  case TOK_CDATA: {
    const uint8_t *utf16 = nullptr;
    idx_t units = 0;
    if (!TryReadTextDataSpan(buf, len, q, utf16, units)) {
      return ParseStatus::NEED_MORE;
    }
    pos = q;
    if (!elem_stack.empty() && elem_stack.back().is_cell &&
        !elem_stack.back().saw_nil) {
      auto col_idx = elem_stack.back().col_idx;
      if (direct_chunk_active && col_idx >= 0 &&
          static_cast<idx_t>(col_idx) < columns.size()) {
        if (!current_chunk) {
          AcquireChunk();
        }
        WriteDirectUtf16(col_targets[col_idx], utf16, units);
      } else {
        auto text = DecodeUtf16ToStdString(utf16, units);
        auto kind =
            (col_idx >= 0 && static_cast<idx_t>(col_idx) < columns.size() &&
             !(col_idx <
                   static_cast<int32_t>(untyped_explicit_columns.size()) &&
               untyped_explicit_columns[col_idx]) &&
             !(col_idx <
                   static_cast<int32_t>(datetime_explicit_columns.size()) &&
               datetime_explicit_columns[col_idx]))
                ? columns[col_idx].coercion_kind
                : XmlaCoercionKind::INFER;
        HandleCellValueFallback(col_idx, kind == XmlaCoercionKind::VARCHAR
                                             ? Value(text)
                                             : CoerceXmlValue(text, kind));
      }
    }
    return ParseStatus::OK;
  }
  case TOK_CDATAEND:
    pos = q;
    return ParseStatus::OK;
  case TOK_COMMENT:
  case TOK_SUBSET:
  case TOK_PUBLIC:
  case TOK_SYSTEM:
  case TOK_DOCTYPE:
  case TOK_XMLTEXT: {
    const uint8_t *p = nullptr;
    idx_t u = 0;
    if (!TryReadTextDataSpan(buf, len, q, p, u)) {
      return ParseStatus::NEED_MORE;
    }
    pos = q;
    return ParseStatus::OK;
  }
  case TOK_PI: {
    uint32_t name_ref = 0;
    const uint8_t *p = nullptr;
    idx_t u = 0;
    if (!TryReadMb32(buf, len, q, name_ref) ||
        !TryReadTextDataSpan(buf, len, q, p, u)) {
      return ParseStatus::NEED_MORE;
    }
    pos = q;
    return ParseStatus::OK;
  }
  default: {
    if (tok < TOK_FLUSH) {
      auto st = TryParseAtomicValue(tok, buf, len, q, is_final);
      if (st == ParseStatus::OK) {
        pos = q;
      }
      return st;
    }
    throw IOException("SSAS binary XML unsupported token 0x%02x",
                      static_cast<unsigned int>(tok));
  }
  }
}

bool MsBinXmlDirectParser::ParseSlice(const uint8_t *buf, idx_t len,
                                      bool is_final, idx_t &consumed_out) {
  idx_t pos = 0;
  while (pos < len && !stopped_early) {
    auto st = TryParseOne(buf, len, pos, is_final);
    if (st == ParseStatus::NEED_MORE) {
      if (is_final) {
        throw IOException("SSAS binary XML payload ended unexpectedly");
      }
      break;
    }
    if (st == ParseStatus::STOPPED) {
      break;
    }
  }
  consumed_out = pos;
  return !stopped_early;
}

bool MsBinXmlDirectParser::Feed(const_data_ptr_t data, idx_t size) {
  if (stopped_early || size == 0) {
    return !stopped_early;
  }
  auto *in = reinterpret_cast<const uint8_t *>(data);
  if (carry_pos == carry.size()) {
    carry.clear();
    carry_pos = 0;
    idx_t consumed = 0;
    ParseSlice(in, size, false, consumed);
    if (!stopped_early && consumed < size) {
      idx_t rem = size - consumed;
      carry.resize(rem);
      std::memcpy(carry.data(), in + consumed, rem);
      carry_pos = 0;
    }
    return !stopped_early;
  }

  // Carry has a partial record from the previous chunk.
  idx_t old_size = carry.size();
  idx_t need = old_size + size;
  if (need > carry.capacity()) {
    carry.reserve(MaxValue<idx_t>(need, carry.capacity() * 2));
  }
  carry.resize(need);
  std::memcpy(carry.data() + old_size, in, size);
  idx_t consumed = 0;
  ParseSlice(carry.data() + carry_pos, carry.size() - carry_pos, false,
             consumed);
  carry_pos += consumed;
  if (carry_pos == carry.size()) {
    carry.clear();
    carry_pos = 0;
  } else if (carry_pos >= 65536 || carry_pos * 2 >= carry.size()) {
    idx_t rem = carry.size() - carry_pos;
    std::memmove(carry.data(), carry.data() + carry_pos, rem);
    carry.resize(rem);
    carry_pos = 0;
  }
  return !stopped_early;
}

void MsBinXmlDirectParser::Finish() {
  if (!stopped_early && carry_pos < carry.size()) {
    idx_t consumed = 0;
    ParseSlice(carry.data() + carry_pos, carry.size() - carry_pos, true,
               consumed);
    carry_pos += consumed;
  }
  carry.clear();
  carry_pos = 0;

  if (!stopped_early && !schema_emitted && !columns.empty()) {
    EmitSchemaAndInitChunks();
  }
  if (!stopped_early) {
    FlushCurrentChunk();
  }
}

} // namespace duckdb
