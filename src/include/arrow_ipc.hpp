#pragma once

#include "xmla.hpp"

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace duckdb {

//! Self-contained, zero-dependency streaming Apache Arrow IPC stream decoder
//! (FlatBuffers vtable reader + LZ4_FRAME block decompressor + zero-copy
//! DuckDB DataChunk / DictionaryVector emission) tailored for Power BI's
//! executeDaxQueries Arrow REST API.
class ArrowIpcStreamDecoder {
public:
  using OnSchemaFn =
      std::function<void(const std::vector<XmlaColumn> &columns)>;
  using OnChunkFn = std::function<bool(unique_ptr<DataChunk> chunk)>;
  using ShouldStopFn = std::function<bool()>;

  ArrowIpcStreamDecoder(
      OnSchemaFn on_schema, OnChunkFn on_chunk, ShouldStopFn should_stop,
      bool schema_only = false,
      const std::vector<XmlaColumn> *expected_columns = nullptr);

  //! Feeds an arbitrary slice of HTTP response bytes. Returns false if stopped
  //! early (schema_only, should_stop, or on_chunk returned false).
  bool Feed(const_data_ptr_t data, idx_t size);

  //! Validates clean stream termination (no truncated message remaining) and
  //! checks for any deferred error rowset.
  void Finish();

  bool HasSchema() const { return schema_emitted; }
  const std::vector<XmlaColumn> &Columns() const { return columns; }
  bool HasErrorRowset() const { return is_error_stream; }
  const std::string &FaultCode() const { return fault_code; }
  const std::string &FaultString() const { return fault_string; }
  bool StoppedEarly() const { return stopped_early; }
  idx_t ProducedRows() const { return produced_rows; }
  idx_t PublishedChunks() const { return published_chunks; }

private:
  enum class ArrowTypeKind : uint8_t {
    NULL_TYPE,
    INT,
    FLOATING_POINT,
    BINARY,
    UTF8,
    BOOL,
    DECIMAL,
    DATE,
    TIME,
    TIMESTAMP,
    LARGE_BINARY,
    LARGE_UTF8,
    DENSE_UNION,
    UNSUPPORTED
  };

  struct ArrowField {
    std::string name;
    bool nullable = true;
    ArrowTypeKind type_kind = ArrowTypeKind::UNSUPPORTED;
    int32_t bit_width = 0;
    bool is_signed = true;
    int16_t fp_precision = 2; // 0=HALF, 1=SINGLE, 2=DOUBLE
    int32_t decimal_precision = 19;
    int32_t decimal_scale = 4;
    int16_t date_unit = 1;      // 0=DAY, 1=MILLISECOND
    int16_t time_unit = 1;      // 0=SEC, 1=MS, 2=US, 3=NS
    int16_t timestamp_unit = 0; // 0=SEC, 1=MS, 2=US, 3=NS
    std::string timezone;
    bool has_dictionary = false;
    int64_t dictionary_id = 0;
    int32_t dict_index_bit_width = 32;
    bool dict_index_signed = true;
    std::vector<ArrowField> children;
    std::vector<int32_t> union_type_ids;
    LogicalType duckdb_type = LogicalType::VARCHAR;
  };

  struct CachedDictionary {
    buffer_ptr<DictionaryEntry> entry;
    idx_t count = 0;
    LogicalType type = LogicalType::VARCHAR;
  };

  struct DecompressedBuffer {
    std::shared_ptr<std::vector<uint8_t>> data;
    const uint8_t *ptr = nullptr;
    idx_t size = 0;
  };

  enum class State : uint8_t { READ_PREFIX, READ_METADATA, READ_BODY };

  void ProcessMessage();
  void HandleSchemaMessage(const uint8_t *meta, idx_t meta_size);
  void HandleDictionaryBatchMessage(const uint8_t *meta, idx_t meta_size,
                                    const uint8_t *body, idx_t body_size);
  void HandleRecordBatchMessage(const uint8_t *meta, idx_t meta_size,
                                const uint8_t *body, idx_t body_size);

  std::shared_ptr<Vector> DecodeFlatArrayToVector(
      const ArrowField &field, const uint8_t *body, idx_t body_size,
      bool compressed, uint8_t codec, idx_t &node_idx, idx_t &buf_idx,
      const std::vector<std::pair<int64_t, int64_t>> &nodes,
      const std::vector<std::pair<int64_t, int64_t>> &buffers, idx_t &out_len,
      bool append_null_sentinel);

  static DecompressedBuffer ReadBufferSlice(const uint8_t *body,
                                            idx_t body_size, int64_t offset,
                                            int64_t length, bool compressed,
                                            uint8_t codec);

  OnSchemaFn on_schema;
  OnChunkFn on_chunk;
  ShouldStopFn should_stop;
  bool schema_only = false;
  std::vector<XmlaColumn> expected_columns;
  bool has_expected_columns = false;

  State state = State::READ_PREFIX;
  std::vector<uint8_t> stream_buf;
  idx_t stream_pos = 0;
  idx_t expected_meta_size = 0;
  idx_t expected_body_size = 0;
  std::vector<uint8_t> current_meta;

  std::vector<ArrowField> fields;
  std::vector<XmlaColumn> columns;
  vector<LogicalType> column_types;
  std::unordered_map<int64_t, CachedDictionary> dictionaries;
  uint64_t next_dict_generation = 1;

  bool schema_emitted = false;
  bool is_error_stream = false;
  bool is_metrics_stream = false;
  bool skip_stream = false;
  bool stopped_early = false;
  std::string fault_code;
  std::string fault_string;
  idx_t produced_rows = 0;
  idx_t published_chunks = 0;
};

//! Decompresses a single Arrow per-buffer LZ4_FRAME payload (after the 8-byte
//! uncompressed length prefix) into a vector of exact length
//! `uncompressed_len`.
std::vector<uint8_t> DecompressLz4FrameForTesting(const std::string &frame,
                                                  idx_t uncompressed_len);

} // namespace duckdb
