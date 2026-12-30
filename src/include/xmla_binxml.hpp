#pragma once

#include "xmla.hpp"

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/string_heap.hpp"
#include "duckdb/common/types/vector.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace duckdb {

//! Spec-exact, transactional, streaming MS-BINXML (v1/v2) decoder that parses
//! `<xsd:schema>`, `<Session>`, `<Fault>`, and `<row>` elements directly into
//! DuckDB DataChunks/FlatVectors without intermediate Value boxing or text
//! round-trips.
class MsBinXmlDirectParser {
public:
  using OnSchemaFn =
      std::function<void(const std::vector<XmlaColumn> &columns)>;
  using OnChunkFn = std::function<bool(unique_ptr<DataChunk> chunk)>;
  using ShouldStopFn = std::function<bool()>;

  MsBinXmlDirectParser(const std::vector<XmlaColumn> *known_columns,
                       OnSchemaFn on_schema, OnChunkFn on_chunk,
                       ShouldStopFn should_stop,
                       bool stop_after_schema = false);

  //! Feeds an arbitrary slice of decompressed MS-BINXML bytes. Returns false if
  //! stopped early (either stop_after_schema, should_stop, or on_chunk returned
  //! false).
  bool Feed(const_data_ptr_t data, idx_t size);

  //! Finalizes the stream, validating that no partial record remains, emitting
  //! inferred/deferred schema if needed, and flushing any remaining DataChunk.
  void Finish();

  bool HasSchema() const { return schema_emitted; }
  const std::vector<XmlaColumn> &Columns() const { return columns; }
  bool HasFault() const {
    return !fault_message.empty() || !fault_code.empty();
  }
  std::string GetFaultMessage() const;
  const std::string &SessionId() const { return session_id; }
  bool StoppedEarly() const { return stopped_early; }
  idx_t ProducedRows() const { return produced_rows; }
  idx_t PublishedChunks() const { return published_chunks; }

private:
  enum class QNameKind : uint8_t {
    OTHER,
    SCHEMA,
    COMPLEX_TYPE,
    ELEMENT,
    ROW,
    SESSION,
    FAULT,
    FAULT_CODE,
    FAULT_STRING
  };

  enum class AttrKind : uint8_t {
    NONE,
    NAME,
    FIELD,
    TYPE,
    MIN_OCCURS,
    NILLABLE,
    NIL,
    SESSION_ID
  };

  struct QNameEntry {
    std::string local_name;
    QNameKind kind = QNameKind::OTHER;
    AttrKind attr_kind = AttrKind::NONE;
    int32_t col_idx = -1;
  };

  struct NestFrame {
    std::vector<std::string> names;
    std::vector<QNameEntry> qnames;
    std::vector<int32_t> qname_col;
    uint8_t doc_version = 1;
  };

  struct ElementFrame {
    QNameKind kind = QNameKind::OTHER;
    int32_t col_idx = -1;
    uint32_t qname_id = 0;
    bool is_row_complex_type = false;
    bool saw_nil = false;
    bool is_cell = false;
    bool is_inferred_cell = false;
    bool has_value = false;
  };

  struct ColumnTarget {
    data_ptr_t data = nullptr;
    validity_t *validity = nullptr;
    Vector *vector = nullptr;
    StringHeap *heap = nullptr;
    LogicalTypeId type_id = LogicalTypeId::VARCHAR;
    XmlaCoercionKind coercion = XmlaCoercionKind::VARCHAR;
  };

  struct PendingSchemaAttrs {
    std::string name;
    std::string field;
    std::string type;
    std::string min_occurs;
    std::string nillable;
    std::string session_id;

    void Clear() {
      name.clear();
      field.clear();
      type.clear();
      min_occurs.clear();
      nillable.clear();
      session_id.clear();
    }
  };

  enum class ParseStatus : uint8_t { OK, NEED_MORE, STOPPED };

  static constexpr idx_t MAX_EXPLICIT_REFINEMENT_ROWS = 8;
  static constexpr idx_t MAX_INFERRED_BUFFER_ROWS = 2048;
  static constexpr idx_t MAX_NAMES = 131072;
  static constexpr idx_t MAX_NESTING_DEPTH = 128;

  bool ParseSlice(const uint8_t *buf, idx_t len, bool is_final,
                  idx_t &consumed_out);
  ParseStatus TryParseOne(const uint8_t *buf, idx_t len, idx_t &pos,
                          bool is_final);
  ParseStatus TryParseHeader(const uint8_t *buf, idx_t len, idx_t &pos,
                             bool is_final);
  ParseStatus TryParseAttribute(const uint8_t *buf, idx_t len, idx_t &pos,
                                bool is_final);
  ParseStatus TryParseAtomicValue(uint8_t token, const uint8_t *buf, idx_t len,
                                  idx_t &pos, bool is_final);

  void InitializeKnownSchema(const std::vector<XmlaColumn> &known_columns);
  void RegisterColumnAlias(const std::string &alias, idx_t index);
  int32_t ResolveColumnIndex(const std::string &local_name) const;
  void RebindAllQNames();
  bool NeedsExplicitSchemaRefinement() const;
  void EmitSchemaAndInitChunks();
  void AcquireChunk();
  bool FlushCurrentChunk();

  void WriteDirectInt64(ColumnTarget &t, int64_t v);
  void WriteDirectUInt64(ColumnTarget &t, uint64_t v);
  void WriteDirectDouble(ColumnTarget &t, double v);
  void WriteDirectBool(ColumnTarget &t, bool v);
  void WriteDirectMoney(ColumnTarget &t, int64_t raw_scaled_10000);
  void WriteDirectSqlDateTime(ColumnTarget &t, int32_t day_part,
                              uint32_t tick_part);
  void WriteDirectSmallDateTime(ColumnTarget &t, int16_t days,
                                uint16_t minutes);
  void WriteDirectTemporal(ColumnTarget &t, date_t d, dtime_t tm,
                           bool is_tz = false, int16_t tz_minutes = 0);
  void WriteDirectUtf16(ColumnTarget &t, const uint8_t *utf16, idx_t units);
  void WriteDirectUtf8(ColumnTarget &t, const char *str, idx_t len);
  void WriteValueToTarget(ColumnTarget &t, const Value &val);
  void HandleCellValueFallback(int32_t col_idx, const Value &val);
  void FinishRow();
  void RefineExplicitRow();
  void UpdateInferredRow();
  void ReplayBufferedRows();

  OnSchemaFn on_schema;
  OnChunkFn on_chunk;
  ShouldStopFn should_stop;
  bool stop_after_schema = false;

  std::vector<uint8_t> carry;
  idx_t carry_pos = 0;

  bool header_parsed = false;
  uint8_t doc_version = 1;
  std::vector<std::string> names;
  std::vector<QNameEntry> qnames;
  std::vector<int32_t> qname_col;
  std::vector<NestFrame> nest_stack;
  std::vector<ElementFrame> elem_stack;

  idx_t inside_schema = 0;
  idx_t inside_row_complex_type = 0;
  idx_t xsd_column_ordinal = 0;
  PendingSchemaAttrs pending_attrs;

  std::vector<XmlaColumn> columns;
  vector<LogicalType> column_types;
  std::vector<bool> untyped_explicit_columns;
  std::vector<bool> datetime_explicit_columns;
  std::vector<bool> datetime_saw_non_time;
  case_insensitive_map_t<idx_t> column_indexes;
  std::vector<std::pair<std::string, idx_t>> schema_aliases;

  bool explicit_schema = false;
  bool known_schema_locked = false;
  bool schema_emitted = false;
  bool direct_chunk_active = false;
  bool stopped_early = false;
  idx_t explicit_refinement_rows = 0;

  // Used only for <=8 refinement rows or schema-less inferred rowsets.
  std::vector<std::pair<std::string, Value>> current_buffered_row;
  std::vector<std::vector<std::pair<std::string, Value>>> buffered_rows;

  unique_ptr<DataChunk> current_chunk;
  std::vector<ColumnTarget> col_targets;
  idx_t row_idx = 0;
  idx_t produced_rows = 0;
  idx_t published_chunks = 0;

  std::string fault_code;
  std::string fault_message;
  std::string session_id;
  std::string current_fault_text;

  int32_t ole_base_epoch_days = 0;
  int32_t sql_datetime_base_epoch_days = 0;
  int32_t year0001_base_epoch_days = 0;
};

} // namespace duckdb
