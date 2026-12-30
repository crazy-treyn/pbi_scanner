#include "xmla.hpp"
#include "pbi_platform.hpp"
#include "pbi_scanner_util.hpp"
#include "vector_writer.hpp"
#include "xmla_binxml.hpp"
#include "xmla_transport.hpp"
#include "xmla_util.hpp"
#include "xmla_value.hpp"
#include "xpress.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <deque>
#include <iomanip>
#include <memory>
#include <mutex>
#include <sstream>
#include <thread>
#include <unordered_map>

namespace duckdb {

namespace {

static void AppendProtocolCapabilities(std::string &envelope,
                                       XmlaTransportMode mode) {
  if (!XmlaTransportNeedsProtocolCapabilities(mode)) {
    return;
  }
  envelope += "<ProtocolCapabilities "
              "xmlns=\"http://schemas.microsoft.com/analysisservices/2003/"
              "engine\">";
  if (XmlaTransportIsSx(mode)) {
    envelope += "<Capability>sx</Capability>";
  }
  if (mode == XmlaTransportMode::XPRESS ||
      mode == XmlaTransportMode::SX_XPRESS) {
    envelope += "<Capability>xpress</Capability>";
  }
  envelope += "</ProtocolCapabilities>";
}

static bool TagStartsWith(const std::string &tag, const char *prefix,
                          size_t prefix_len) {
  return tag.size() >= prefix_len &&
         std::memcmp(tag.data(), prefix, prefix_len) == 0;
}

struct XmlTag {
  std::string name;
  case_insensitive_map_t<std::string> attributes;
  bool is_closing = false;
  bool is_self_closing = false;
};

struct XmlFrame {
  std::string name;
  case_insensitive_map_t<std::string> attributes;
  std::string text;
};

static idx_t FindTagEnd(const std::string &text, idx_t start) {
  if (text.compare(start, 4, "<!--") == 0) {
    auto end = text.find("-->", start + 4);
    return end == std::string::npos ? DConstants::INVALID_INDEX : end + 2;
  }
  if (text.compare(start, 9, "<![CDATA[") == 0) {
    auto end = text.find("]]>", start + 9);
    return end == std::string::npos ? DConstants::INVALID_INDEX : end + 2;
  }
  if (text.compare(start, 2, "<?") == 0) {
    auto end = text.find("?>", start + 2);
    return end == std::string::npos ? DConstants::INVALID_INDEX : end + 1;
  }

  char quote = '\0';
  for (idx_t i = start + 1; i < text.size(); i++) {
    auto ch = text[i];
    if (quote) {
      if (ch == quote) {
        quote = '\0';
      }
      continue;
    }
    if (ch == '\'' || ch == '"') {
      quote = ch;
      continue;
    }
    if (ch == '>') {
      return i;
    }
  }
  return DConstants::INVALID_INDEX;
}

static XmlTag ParseTag(const std::string &tag_text) {
  XmlTag tag;
  if (tag_text.size() < 2) {
    return tag;
  }
  auto inner = tag_text.substr(1, tag_text.size() - 2);
  TrimString(inner);
  if (!inner.empty() && inner.front() == '/') {
    tag.is_closing = true;
    inner.erase(0, 1);
    TrimString(inner);
    tag.name = ExtractLocalName(inner);
    return tag;
  }
  if (!inner.empty() && inner.back() == '/') {
    tag.is_self_closing = true;
    inner.pop_back();
    TrimString(inner);
  }

  idx_t pos = 0;
  while (pos < inner.size() && !StringUtil::CharacterIsSpace(
                                   static_cast<unsigned char>(inner[pos]))) {
    tag.name.push_back(inner[pos++]);
  }
  tag.name = ExtractLocalName(tag.name);

  while (pos < inner.size()) {
    while (pos < inner.size() && StringUtil::CharacterIsSpace(
                                     static_cast<unsigned char>(inner[pos]))) {
      pos++;
    }
    if (pos >= inner.size()) {
      break;
    }
    idx_t key_start = pos;
    while (
        pos < inner.size() && inner[pos] != '=' &&
        !StringUtil::CharacterIsSpace(static_cast<unsigned char>(inner[pos]))) {
      pos++;
    }
    auto key = inner.substr(key_start, pos - key_start);
    while (pos < inner.size() && StringUtil::CharacterIsSpace(
                                     static_cast<unsigned char>(inner[pos]))) {
      pos++;
    }
    if (pos >= inner.size() || inner[pos] != '=') {
      break;
    }
    pos++;
    while (pos < inner.size() && StringUtil::CharacterIsSpace(
                                     static_cast<unsigned char>(inner[pos]))) {
      pos++;
    }
    if (pos >= inner.size() || (inner[pos] != '\'' && inner[pos] != '"')) {
      break;
    }
    auto quote = inner[pos++];
    idx_t val_start = pos;
    while (pos < inner.size() && inner[pos] != quote) {
      pos++;
    }
    auto value = inner.substr(val_start, pos - val_start);
    if (pos < inner.size()) {
      pos++;
    }
    if (value.find('&') != std::string::npos) {
      tag.attributes[ExtractLocalName(key)] = UnescapeXML(std::string(value));
    } else {
      tag.attributes[ExtractLocalName(key)] = std::string(value);
    }
  }
  return tag;
}

// XMLA omits blank cells. Compact names (C0, C00, C11) are positional aliases
// for the schema column at that ordinal, not "the next cell that appeared".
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

class XmlaStreamParser {
public:
  static constexpr idx_t MAX_EXPLICIT_REFINEMENT_ROWS = 8;
  XmlaStreamParser(
      bool stop_after_schema_p,
      std::function<void(const std::vector<XmlaColumn> &columns)> on_schema_p,
      std::function<bool(const std::vector<Value> &row)> on_row_p,
      const std::vector<XmlaColumn> *known_columns_p = nullptr)
      : stop_after_schema(stop_after_schema_p),
        on_schema(std::move(on_schema_p)), on_row(std::move(on_row_p)) {
    if (!known_columns_p || known_columns_p->empty()) {
      return;
    }
    columns = *known_columns_p;
    for (idx_t i = 0; i < columns.size(); i++) {
      if (columns[i].duckdb_type.id() == LogicalTypeId::SQLNULL) {
        columns[i].duckdb_type = LogicalType::VARCHAR;
      }
      column_indexes[columns[i].name] = i;
      known_column_types[columns[i].name] = columns[i].duckdb_type;
      known_column_types_by_index.push_back(columns[i].duckdb_type);
    }
    schema_emitted = true;
    known_schema_locked = true;
    explicit_schema = true;
  }

  bool StartElement(std::string name,
                    case_insensitive_map_t<std::string> attributes) {
    if (stopped_early) {
      return false;
    }
    XmlTag tag;
    tag.name = ExtractLocalName(name);
    tag.attributes = std::move(attributes);
    HandleStartTag(tag);
    return !stopped_early;
  }

  bool EmptyElement(std::string name,
                    case_insensitive_map_t<std::string> attributes) {
    if (stopped_early) {
      return false;
    }
    auto local_name = ExtractLocalName(name);
    if (StringUtil::CIEquals(local_name, "Session")) {
      auto sid = GetAttribute(attributes, "SessionId");
      if (!sid.empty()) {
        session_id = sid;
      }
    }
    if (local_name == "row" && inside_schema == 0) {
      current_row.clear();
      if (schema_emitted && !columns.empty()) {
        current_row_dense.assign(columns.size(), Value(nullptr));
      } else {
        current_row_dense.clear();
      }
    }
    XmlFrame frame{std::move(local_name), std::move(attributes), std::string()};
    ProcessCompletedElement(frame,
                            stack.empty() ? std::string() : stack.back().name);
    return !stopped_early;
  }

  bool Text(const std::string &text) {
    if (stopped_early) {
      return false;
    }
    if (!stack.empty()) {
      stack.back().text.append(text);
    }
    return !stopped_early;
  }

  bool EndElement() {
    if (stopped_early) {
      return false;
    }
    if (stack.empty()) {
      return !stopped_early;
    }
    auto frame = std::move(stack.back());
    stack.pop_back();
    ProcessCompletedElement(frame,
                            stack.empty() ? std::string() : stack.back().name);
    if (frame.name == "complexType" && inside_schema_row_complex_type > 0 &&
        StringUtil::CIEquals(GetAttribute(frame.attributes, "name"), "row")) {
      inside_schema_row_complex_type--;
    }
    if (frame.name == "schema" && inside_schema > 0) {
      inside_schema--;
    }
    return !stopped_early;
  }

  bool Feed(const_data_ptr_t data, idx_t data_length) {
    if (stopped_early) {
      return false;
    }
    AppendExcerpt(data, data_length);
    const auto append_len = static_cast<idx_t>(data_length);
    pending.reserve(pending.size() + append_len);
    pending.append(reinterpret_cast<const char *>(data), data_length);

    idx_t pos = pending_offset;
    while (pos < pending.size()) {
      auto next_tag = pending.find('<', pos);
      if (next_tag == std::string::npos) {
        Text(pending.substr(pos, pending.size() - pos));
        pos = pending.size();
        break;
      }
      if (next_tag > pos && !stack.empty()) {
        Text(pending.substr(pos, next_tag - pos));
      }

      auto tag_end = FindTagEnd(pending, next_tag);
      if (tag_end == DConstants::INVALID_INDEX) {
        pos = next_tag;
        break;
      }
      std::string tag_text = pending.substr(next_tag, tag_end - next_tag + 1);
      if (TagStartsWith(tag_text, "<![CDATA[", 9)) {
        if (!stack.empty() && tag_text.size() >= 12) {
          Text(tag_text.substr(9, tag_text.size() - 12));
        }
      } else if (TagStartsWith(tag_text, "<!--", 4) ||
                 TagStartsWith(tag_text, "<?", 2)) {
        // ignored
      } else {
        HandleTag(ParseTag(tag_text));
        if (stopped_early) {
          pos = tag_end + 1;
          pending_offset = pos;
          if (pending_offset > 0) {
            pending.erase(0, pending_offset);
            pending_offset = 0;
          }
          return false;
        }
      }
      pos = tag_end + 1;
    }
    pending_offset = pos;
    CompactPending();
    return !stopped_early;
  }

  void Finish() {
    if (!schema_emitted && !columns.empty()) {
      EmitSchemaIfNeeded();
    }
    pending.clear();
    pending_offset = 0;
  }

  bool HasSchema() const { return schema_emitted; }

  const std::vector<XmlaColumn> &Columns() const { return columns; }

  bool StoppedEarly() const { return stopped_early; }

  bool HasFault() const {
    return !fault_message.empty() || !fault_code.empty();
  }

  std::string GetFaultMessage() const {
    if (!fault_code.empty()) {
      return fault_code + ": " + fault_message;
    }
    return fault_message;
  }

  const std::string &Excerpt() const { return excerpt; }

  const std::string &SessionId() const { return session_id; }

private:
  void CompactPending() {
    constexpr idx_t COMPACT_THRESHOLD = 1024 * 1024;
    if (pending_offset == 0) {
      return;
    }
    if (pending_offset >= COMPACT_THRESHOLD ||
        pending_offset * 2 > pending.size()) {
      pending.erase(0, pending_offset);
      pending_offset = 0;
    }
  }

  void AppendExcerpt(const_data_ptr_t data, idx_t data_length) {
    constexpr idx_t MAX_EXCERPT_SIZE = 16384;
    if (excerpt.size() >= MAX_EXCERPT_SIZE) {
      return;
    }
    auto remaining = MAX_EXCERPT_SIZE - excerpt.size();
    auto append_count = MinValue<idx_t>(remaining, data_length);
    excerpt.append(reinterpret_cast<const char *>(data), append_count);
  }

  void PopulateSchemaIndexes() {
    column_indexes.clear();
    for (idx_t i = 0; i < columns.size(); i++) {
      column_indexes[columns[i].name] = i;
    }
    ApplyColumnAliases();
    schema_indexes_ready = true;
  }

  bool NeedsExplicitSchemaRefinement() const {
    for (auto is_untyped : untyped_explicit_columns) {
      if (is_untyped) {
        return true;
      }
    }
    for (auto is_datetime : datetime_explicit_columns) {
      if (is_datetime) {
        return true;
      }
    }
    return false;
  }

  void EmitSchemaIfNeeded() {
    if (schema_emitted || columns.empty()) {
      return;
    }
    for (idx_t i = 0; i < columns.size(); i++) {
      if (columns[i].duckdb_type.id() == LogicalTypeId::SQLNULL) {
        columns[i].duckdb_type = LogicalType::VARCHAR;
        columns[i].coercion_kind = XmlaCoercionKind::VARCHAR;
      }
    }
    PopulateSchemaIndexes();
    schema_emitted = true;
    if (on_schema) {
      on_schema(columns);
    }
    ReplayBufferedRows();
    if (stop_after_schema) {
      stopped_early = true;
    }
  }

  void NoteColumnAlias(const std::string &alias, idx_t index) {
    if (alias.empty() || index == DConstants::INVALID_INDEX) {
      return;
    }
    if (schema_emitted) {
      column_indexes[alias] = index;
      return;
    }
    schema_aliases.emplace_back(alias, index);
  }

  void ApplyColumnAliases() {
    for (auto &alias : schema_aliases) {
      if (!alias.first.empty() && alias.second < columns.size()) {
        column_indexes[alias.first] = alias.second;
      }
    }
  }

  idx_t FindColumnIndex(const std::string &cell_name) const {
    auto entry = column_indexes.find(cell_name);
    if (entry != column_indexes.end()) {
      return entry->second;
    }
    auto ordinal = CompactXmlaCellOrdinal(cell_name);
    if (ordinal != DConstants::INVALID_INDEX && ordinal < columns.size()) {
      return ordinal;
    }
    return DConstants::INVALID_INDEX;
  }

  void ReplayBufferedRows() {
    for (auto &buffered : buffered_rows) {
      std::vector<Value> row(columns.size(), Value(nullptr));
      for (auto &entry : buffered) {
        auto index = FindColumnIndex(entry.first);
        if (index == DConstants::INVALID_INDEX) {
          continue;
        }
        auto value = std::move(entry.second);
        if (!value.IsNull() && value.type() != columns[index].duckdb_type) {
          value = value.DefaultCastAs(columns[index].duckdb_type);
        }
        row[index] = std::move(value);
      }
      if (on_row && !on_row(row)) {
        stopped_early = true;
        break;
      }
    }
    buffered_rows.clear();
  }

  void BufferInferredRow() {
    if (on_row) {
      buffered_rows.push_back(std::move(current_row));
    }
    current_row.clear();
    current_row_dense.clear();
  }

  std::string
  GetAttribute(const case_insensitive_map_t<std::string> &attributes,
               const std::string &name) const {
    auto entry = attributes.find(name);
    if (entry == attributes.end()) {
      return std::string();
    }
    return entry->second;
  }

  void UpdateInferredColumns() {
    for (const auto &entry : current_row) {
      auto inferred_type = InferLogicalType(entry.second);
      auto column_index = column_indexes.find(entry.first);
      if (column_index == column_indexes.end()) {
        XmlaColumn column;
        column.name = entry.first;
        column.duckdb_type = inferred_type;
        column.coercion_kind = CoercionKindFromLogicalType(inferred_type);
        column_indexes[column.name] = columns.size();
        columns.push_back(std::move(column));
        continue;
      }
      auto &column = columns[column_index->second];
      column.duckdb_type = MergeLogicalTypes(column.duckdb_type, inferred_type);
      column.coercion_kind = CoercionKindFromLogicalType(column.duckdb_type);
    }
  }

  void RefineExplicitColumnsFromCurrentRow() {
    for (const auto &entry : current_row) {
      auto column_index = FindColumnIndex(entry.first);
      if (column_index == DConstants::INVALID_INDEX ||
          column_index >= columns.size()) {
        continue;
      }
      auto inferred_type = InferLogicalType(entry.second);
      if (inferred_type.id() == LogicalTypeId::SQLNULL) {
        continue;
      }

      auto &column = columns[column_index];
      if (column_index < untyped_explicit_columns.size() &&
          untyped_explicit_columns[column_index]) {
        column.duckdb_type =
            MergeLogicalTypes(column.duckdb_type, inferred_type);
        column.coercion_kind = CoercionKindFromLogicalType(column.duckdb_type);
        continue;
      }

      if (column_index < datetime_explicit_columns.size() &&
          datetime_explicit_columns[column_index]) {
        auto current_type = column.duckdb_type.id();
        auto inferred_type_id = inferred_type.id();
        if (inferred_type_id == LogicalTypeId::TIME) {
          if (!datetime_saw_non_time[column_index] &&
              (current_type == LogicalTypeId::TIMESTAMP ||
               current_type == LogicalTypeId::TIMESTAMP_TZ)) {
            column.duckdb_type = LogicalType::TIME;
            column.coercion_kind = XmlaCoercionKind::TIME;
          }
        } else {
          datetime_saw_non_time[column_index] = true;
          if (current_type == LogicalTypeId::TIME) {
            column.duckdb_type = MapXmlTypeToLogicalType(column.source_type);
            column.coercion_kind =
                CoercionKindFromLogicalType(column.duckdb_type);
          }
        }
      }
    }
  }

  void ProcessCompletedElement(const XmlFrame &frame,
                               const std::string &parent_name) {
    if (parent_name == "row" && inside_schema == 0 && frame.name != "row") {
      auto cell_name = DecodeXMLName(frame.name);
      idx_t column_index = DConstants::INVALID_INDEX;
      if (schema_emitted || schema_indexes_ready) {
        column_index = FindColumnIndex(cell_name);
      }

      Value value;
      auto nil_value = GetAttribute(frame.attributes, "nil");
      if (StringUtil::CIEquals(nil_value, "true")) {
        value = Value(nullptr);
      } else {
        auto coercion_kind = XmlaCoercionKind::INFER;
        if (column_index != DConstants::INVALID_INDEX) {
          bool refining_column =
              !schema_emitted && explicit_schema &&
              ((column_index < untyped_explicit_columns.size() &&
                untyped_explicit_columns[column_index]) ||
               (column_index < datetime_explicit_columns.size() &&
                datetime_explicit_columns[column_index]));
          if (schema_emitted || (explicit_schema && !refining_column)) {
            coercion_kind = columns[column_index].coercion_kind;
          }
        }
        value = CoerceXmlValue(frame.text, coercion_kind);
      }

      if (schema_emitted && column_index != DConstants::INVALID_INDEX &&
          !current_row_dense.empty()) {
        current_row_dense[column_index] = std::move(value);
      } else {
        current_row.emplace_back(cell_name, std::move(value));
      }
      return;
    }

    if (frame.name == "element" && inside_schema > 0 &&
        inside_schema_row_complex_type > 0) {
      auto xml_name = DecodeXMLName(GetAttribute(frame.attributes, "name"));
      auto field_name = DecodeXMLName(GetAttribute(frame.attributes, "field"));
      // A bound schema is already fixed. Rowset elements only add aliases so
      // <C0> still lands on the probed column when the display name differs.
      if (known_schema_locked) {
        if (xsd_column_ordinal < columns.size()) {
          NoteColumnAlias(xml_name, xsd_column_ordinal);
          NoteColumnAlias(field_name, xsd_column_ordinal);
        }
        xsd_column_ordinal++;
        return;
      }
      XmlaColumn column;
      column.name = xml_name;
      // sql:field is the unencoded column name. Compact Cxx names are not.
      if (!field_name.empty() &&
          (xml_name.empty() || IsCompactXmlaCellAlias(xml_name))) {
        column.name = field_name;
      }
      column.source_type = GetAttribute(frame.attributes, "type");
      bool is_untyped = IsUntypedXmlSourceType(column.source_type);
      if (is_untyped) {
        column.duckdb_type = LogicalType::SQLNULL;
        column.coercion_kind = XmlaCoercionKind::INFER;
      } else {
        column.duckdb_type = MapXmlTypeToLogicalType(column.source_type);
        column.coercion_kind = CoercionKindFromXmlType(column.source_type);
      }
      auto known_position = columns.size();
      if (known_position < known_column_types_by_index.size()) {
        column.duckdb_type = known_column_types_by_index[known_position];
        column.coercion_kind = CoercionKindFromLogicalType(column.duckdb_type);
        is_untyped = false;
      } else {
        auto known_column = known_column_types.find(column.name);
        if (known_column != known_column_types.end()) {
          column.duckdb_type = known_column->second;
          column.coercion_kind =
              CoercionKindFromLogicalType(column.duckdb_type);
          is_untyped = false;
        }
      }
      if (column.name.empty()) {
        column.name = "column_" + std::to_string(columns.size());
        column.coercion_kind = CoercionKindFromLogicalType(column.duckdb_type);
      }
      auto nillable = GetAttribute(frame.attributes, "nillable");
      auto min_occurs = GetAttribute(frame.attributes, "minOccurs");
      if (StringUtil::CIEquals(nillable, "true")) {
        column.nullable = true;
        column.nullable_known = true;
      } else if (!min_occurs.empty()) {
        column.nullable = min_occurs == "0";
        column.nullable_known = true;
      }
      auto is_datetime =
          !is_untyped &&
          (column.duckdb_type.id() == LogicalTypeId::TIMESTAMP ||
           column.duckdb_type.id() == LogicalTypeId::TIMESTAMP_TZ);
      auto index = columns.size();
      columns.push_back(std::move(column));
      untyped_explicit_columns.push_back(is_untyped);
      datetime_explicit_columns.push_back(is_datetime);
      datetime_saw_non_time.push_back(false);
      NoteColumnAlias(xml_name, index);
      NoteColumnAlias(field_name, index);
      explicit_schema = true;
      return;
    }

    if (frame.name == "schema") {
      if (explicit_schema && !columns.empty()) {
        PopulateSchemaIndexes();
        if (!NeedsExplicitSchemaRefinement()) {
          EmitSchemaIfNeeded();
        }
      }
      return;
    }

    if (frame.name == "row" && inside_schema == 0) {
      if (!schema_emitted) {
        if (explicit_schema) {
          RefineExplicitColumnsFromCurrentRow();
          BufferInferredRow();
          explicit_refinement_rows++;
          if (explicit_refinement_rows >= MAX_EXPLICIT_REFINEMENT_ROWS) {
            EmitSchemaIfNeeded();
          }
          return;
        }
        // Inferred columns are not complete until every row is seen. A column
        // that is blank in row 1 is omitted from that row's elements.
        UpdateInferredColumns();
        BufferInferredRow();
        return;
      }
      if (stopped_early) {
        current_row.clear();
        current_row_dense.clear();
        return;
      }

      if (schema_emitted && !current_row_dense.empty()) {
        if (on_row && !on_row(current_row_dense)) {
          stopped_early = true;
        }
        current_row.clear();
        return;
      }

      std::vector<Value> row(columns.size(), Value(nullptr));
      for (auto &entry : current_row) {
        auto index = FindColumnIndex(entry.first);
        if (index == DConstants::INVALID_INDEX) {
          continue;
        }
        row[index] = std::move(entry.second);
      }
      current_row.clear();
      if (on_row && !on_row(row)) {
        stopped_early = true;
      }
      return;
    }

    if (frame.name == "faultcode") {
      fault_code = Trimmed(UnescapeXML(frame.text));
      return;
    }
    if (frame.name == "faultstring") {
      fault_message = Trimmed(UnescapeXML(frame.text));
      return;
    }
  }

  void HandleStartTag(const XmlTag &tag) {
    static constexpr idx_t MAX_XML_NESTING_DEPTH = 256;
    if (stack.size() >= MAX_XML_NESTING_DEPTH) {
      throw IOException("XMLA XML nesting depth exceeded limit");
    }
    if (StringUtil::CIEquals(tag.name, "Session")) {
      auto sid = GetAttribute(tag.attributes, "SessionId");
      if (!sid.empty()) {
        session_id = sid;
      }
    }
    if (tag.name == "schema") {
      inside_schema++;
    }
    if (tag.name == "complexType" && inside_schema > 0 &&
        StringUtil::CIEquals(GetAttribute(tag.attributes, "name"), "row")) {
      inside_schema_row_complex_type++;
    }
    if (tag.name == "row" && inside_schema == 0) {
      current_row.clear();
      if (schema_emitted && !columns.empty()) {
        current_row_dense.assign(columns.size(), Value(nullptr));
      } else {
        current_row_dense.clear();
      }
    }
    stack.push_back(XmlFrame{tag.name, tag.attributes, std::string()});
  }

  void HandleTag(const XmlTag &tag) {
    if (tag.is_closing) {
      EndElement();
      return;
    }

    if (tag.is_self_closing) {
      EmptyElement(tag.name, tag.attributes);
      return;
    }

    HandleStartTag(tag);
  }

  bool stop_after_schema;
  bool schema_emitted = false;
  bool schema_indexes_ready = false;
  bool stopped_early = false;
  bool explicit_schema = false;
  bool known_schema_locked = false;
  idx_t xsd_column_ordinal = 0;
  idx_t explicit_refinement_rows = 0;
  idx_t inside_schema = 0;
  idx_t inside_schema_row_complex_type = 0;
  std::string pending;
  idx_t pending_offset = 0;
  std::string excerpt;
  std::string fault_code;
  std::string fault_message;
  std::string session_id;
  std::vector<XmlFrame> stack;
  std::vector<XmlaColumn> columns;
  std::vector<bool> untyped_explicit_columns;
  std::vector<bool> datetime_explicit_columns;
  std::vector<bool> datetime_saw_non_time;
  case_insensitive_map_t<idx_t> column_indexes;
  case_insensitive_map_t<LogicalType> known_column_types;
  std::vector<LogicalType> known_column_types_by_index;
  std::vector<std::pair<std::string, Value>> current_row;
  std::vector<Value> current_row_dense;
  std::vector<std::pair<std::string, idx_t>> schema_aliases;
  std::vector<std::vector<std::pair<std::string, Value>>> buffered_rows;
  std::function<void(const std::vector<XmlaColumn> &columns)> on_schema;
  std::function<bool(const std::vector<Value> &row)> on_row;
};

struct BinXmlSubstitution {
  uint8_t type = 0;
  bool is_null = false;
  std::string text;
  std::string binxml;
};

class BinXmlParser {
public:
  BinXmlParser(const_data_ptr_t data_p, idx_t size_p, XmlaStreamParser &sink_p,
               const std::vector<BinXmlSubstitution> *substitutions_p = nullptr,
               bool template_definition_p = false)
      : data(data_p), size(size_p), sink(sink_p),
        substitutions(substitutions_p),
        template_definition(template_definition_p) {}

  void ParseDocument() {
    while (offset < size) {
      auto token = ReadByte();
      if (token == EOF_TOKEN) {
        return;
      }
      ParseToken(token);
      if (sink.StoppedEarly()) {
        return;
      }
    }
  }

private:
  static constexpr uint8_t EOF_TOKEN = 0x00;
  static constexpr uint8_t OPEN_START_ELEMENT_TOKEN = 0x01;
  static constexpr uint8_t CLOSE_START_ELEMENT_TOKEN = 0x02;
  static constexpr uint8_t CLOSE_EMPTY_ELEMENT_TOKEN = 0x03;
  static constexpr uint8_t END_ELEMENT_TOKEN = 0x04;
  static constexpr uint8_t VALUE_TEXT_TOKEN = 0x05;
  static constexpr uint8_t ATTRIBUTE_TOKEN = 0x06;
  static constexpr uint8_t CHAR_REF_TOKEN = 0x08;
  static constexpr uint8_t ENTITY_REF_TOKEN = 0x09;
  static constexpr uint8_t TEMPLATE_INSTANCE_TOKEN = 0x0C;
  static constexpr uint8_t NORMAL_SUBSTITUTION_TOKEN = 0x0D;
  static constexpr uint8_t OPTIONAL_SUBSTITUTION_TOKEN = 0x0E;
  static constexpr uint8_t FRAGMENT_HEADER_TOKEN = 0x0F;
  static constexpr uint8_t MORE_BIT = 0x40;
  static constexpr uint8_t TOKEN_MASK = 0x1F;

  static constexpr uint8_t NULL_TYPE = 0x00;
  static constexpr uint8_t STRING_TYPE = 0x01;
  static constexpr uint8_t ANSI_STRING_TYPE = 0x02;
  static constexpr uint8_t INT8_TYPE = 0x03;
  static constexpr uint8_t UINT8_TYPE = 0x04;
  static constexpr uint8_t INT16_TYPE = 0x05;
  static constexpr uint8_t UINT16_TYPE = 0x06;
  static constexpr uint8_t INT32_TYPE = 0x07;
  static constexpr uint8_t UINT32_TYPE = 0x08;
  static constexpr uint8_t INT64_TYPE = 0x09;
  static constexpr uint8_t UINT64_TYPE = 0x0A;
  static constexpr uint8_t REAL32_TYPE = 0x0B;
  static constexpr uint8_t REAL64_TYPE = 0x0C;
  static constexpr uint8_t BOOL_TYPE = 0x0D;
  static constexpr uint8_t BINXML_TYPE = 0x21;

  static bool IsSsasRecordFamilyToken(uint8_t token) {
    switch (token) {
    case 0xF0:
    case 0xFD:
    case 0xFE:
    case 0xEF:
    case 0xF8:
    case 0xF6:
    case 0xF5:
    case 0xF7:
      return true;
    default:
      return false;
    }
  }

  static uint8_t BaseToken(uint8_t token) { return token & TOKEN_MASK; }
  static bool HasMore(uint8_t token) { return (token & MORE_BIT) != 0; }
  static idx_t SkipNestedDfPreamble(const std::string &payload) {
    if (payload.empty() || static_cast<uint8_t>(payload[0]) != 0xDF) {
      return 0;
    }
    idx_t nested_offset = 1;
    for (uint32_t shift = 0; shift <= 28; shift += 7) {
      if (nested_offset >= payload.size()) {
        return 1;
      }
      auto byte = static_cast<uint8_t>(payload[nested_offset++]);
      if ((byte & 0x80) == 0) {
        return nested_offset;
      }
    }
    return 1;
  }

  [[noreturn]] void Fail(const char *message) const {
    throw IOException("BINXML %s at offset %llu", message,
                      static_cast<unsigned long long>(offset));
  }

  [[noreturn]] void FailUnsupported(uint8_t token, idx_t token_offset) const {
    throw IOException("BINXML unsupported token 0x%02x at offset %llu", token,
                      static_cast<unsigned long long>(token_offset));
  }

  void Ensure(idx_t bytes) const {
    if (offset + bytes > size) {
      Fail("payload ended unexpectedly");
    }
  }

  uint8_t ReadByte() {
    Ensure(1);
    return data[offset++];
  }

  uint16_t ReadUInt16() {
    Ensure(2);
    auto value = static_cast<uint16_t>(data[offset]) |
                 static_cast<uint16_t>(data[offset + 1] << 8);
    offset += 2;
    return value;
  }

  uint32_t ReadUInt32() {
    Ensure(4);
    auto value = static_cast<uint32_t>(data[offset]) |
                 (static_cast<uint32_t>(data[offset + 1]) << 8) |
                 (static_cast<uint32_t>(data[offset + 2]) << 16) |
                 (static_cast<uint32_t>(data[offset + 3]) << 24);
    offset += 4;
    return value;
  }

  uint64_t ReadUInt64() {
    auto lo = static_cast<uint64_t>(ReadUInt32());
    auto hi = static_cast<uint64_t>(ReadUInt32());
    return lo | (hi << 32);
  }

  std::string ReadBytesAsString(idx_t byte_length) {
    Ensure(byte_length);
    std::string result(reinterpret_cast<const char *>(data + offset),
                       byte_length);
    offset += byte_length;
    return result;
  }

  static void AppendUtf8(std::string &result, uint32_t codepoint) {
    if (codepoint <= 0x7F) {
      result.push_back(static_cast<char>(codepoint));
    } else if (codepoint <= 0x7FF) {
      result.push_back(static_cast<char>(0xC0 | (codepoint >> 6)));
      result.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
    } else if (codepoint <= 0xFFFF) {
      result.push_back(static_cast<char>(0xE0 | (codepoint >> 12)));
      result.push_back(static_cast<char>(0x80 | ((codepoint >> 6) & 0x3F)));
      result.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
    } else {
      result.push_back(static_cast<char>(0xF0 | (codepoint >> 18)));
      result.push_back(static_cast<char>(0x80 | ((codepoint >> 12) & 0x3F)));
      result.push_back(static_cast<char>(0x80 | ((codepoint >> 6) & 0x3F)));
      result.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
    }
  }

  static std::string DecodeUtf16Le(const_data_ptr_t input, idx_t code_units) {
    std::string result;
    result.reserve(code_units);
    for (idx_t i = 0; i < code_units; i++) {
      auto unit = static_cast<uint16_t>(input[i * 2]) |
                  static_cast<uint16_t>(input[i * 2 + 1] << 8);
      if (unit == 0 && i + 1 == code_units) {
        break;
      }
      if (unit >= 0xD800 && unit <= 0xDBFF && i + 1 < code_units) {
        auto next = static_cast<uint16_t>(input[(i + 1) * 2]) |
                    static_cast<uint16_t>(input[(i + 1) * 2 + 1] << 8);
        if (next >= 0xDC00 && next <= 0xDFFF) {
          auto codepoint =
              0x10000 + (((unit - 0xD800) << 10) | (next - 0xDC00));
          AppendUtf8(result, codepoint);
          i++;
          continue;
        }
      }
      AppendUtf8(result, unit);
    }
    return result;
  }

  std::string ReadUtf16CodeUnits(idx_t code_units) {
    Ensure(code_units * 2);
    auto result = DecodeUtf16Le(data + offset, code_units);
    offset += code_units * 2;
    return result;
  }

  std::string ReadLengthPrefixedUnicodeString() {
    auto code_units = ReadUInt16();
    return ReadUtf16CodeUnits(code_units);
  }

  std::string ReadName() {
    ReadUInt16(); // NameHash
    auto code_units = ReadUInt16();
    auto name = ReadUtf16CodeUnits(code_units);
    auto terminator = ReadUInt16();
    if (terminator != 0) {
      Fail("name was not null terminated");
    }
    return ExtractLocalName(name);
  }

  std::string FormatDouble(double value) const {
    std::ostringstream stream;
    stream << std::setprecision(17) << value;
    return stream.str();
  }

  std::string ReadSqlDateTimeValueText() {
    static constexpr int64_t MICROS_PER_DAY = 24LL * 60LL * 60LL * 1000000LL;
    static const int32_t SQL_DATETIME_BASE_EPOCH_DAYS =
        Date::EpochDays(Date::FromDate(1900, 1, 1));
    auto day_part = static_cast<int32_t>(ReadUInt32());
    auto tick_part = ReadUInt32();
    auto total_micros = static_cast<int64_t>(tick_part) * 1000000LL;
    auto micros = (total_micros + 150) / 300;
    auto day_adjust = micros / MICROS_PER_DAY;
    micros %= MICROS_PER_DAY;
    auto epoch_days = static_cast<int64_t>(SQL_DATETIME_BASE_EPOCH_DAYS) +
                      static_cast<int64_t>(day_part) + day_adjust;
    auto date_value = Date::EpochDaysToDate(static_cast<int32_t>(epoch_days));
    auto timestamp = Timestamp::FromDatetime(date_value, dtime_t(micros));
    return Timestamp::ToString(timestamp);
  }

  std::string ReadScalarValue(uint8_t type, idx_t byte_length, bool &is_null) {
    is_null = false;
    auto value_start = offset;
    switch (type) {
    case NULL_TYPE:
      is_null = true;
      return std::string();
    case STRING_TYPE: {
      if (byte_length % 2 != 0) {
        Fail("string value length was not UTF-16 aligned");
      }
      return ReadUtf16CodeUnits(byte_length / 2);
    }
    case ANSI_STRING_TYPE:
      return ReadBytesAsString(byte_length);
    case INT8_TYPE:
      return std::to_string(static_cast<int8_t>(ReadByte()));
    case UINT8_TYPE:
      return std::to_string(ReadByte());
    case INT16_TYPE:
      return std::to_string(static_cast<int16_t>(ReadUInt16()));
    case UINT16_TYPE:
      return std::to_string(ReadUInt16());
    case INT32_TYPE:
      return std::to_string(static_cast<int32_t>(ReadUInt32()));
    case UINT32_TYPE:
      return std::to_string(ReadUInt32());
    case INT64_TYPE:
      return std::to_string(static_cast<int64_t>(ReadUInt64()));
    case UINT64_TYPE:
      return std::to_string(ReadUInt64());
    case REAL32_TYPE: {
      auto raw = ReadUInt32();
      float value;
      std::memcpy(&value, &raw, sizeof(value));
      return FormatDouble(value);
    }
    case REAL64_TYPE: {
      auto raw = ReadUInt64();
      double value;
      std::memcpy(&value, &raw, sizeof(value));
      return FormatDouble(value);
    }
    case BOOL_TYPE:
      return ReadByte() ? "true" : "false";
    case BINXML_TYPE:
      return ReadBytesAsString(byte_length);
    default:
      throw IOException("BINXML unsupported value type 0x%02x at offset %llu",
                        type, static_cast<unsigned long long>(value_start));
    }
  }

  std::string ReadInlineValueText(uint8_t token) {
    auto string_type = ReadByte();
    if (string_type != STRING_TYPE) {
      throw IOException(
          "BINXML unsupported ValueText type 0x%02x at offset %llu",
          string_type, static_cast<unsigned long long>(offset - 1));
    }
    return ReadLengthPrefixedUnicodeString();
  }

  bool ReadSubstitutionValue(uint8_t token, std::string &text,
                             bool allow_binxml) {
    auto substitution_offset = offset - 1;
    auto index = ReadUInt16();
    ReadByte(); // ValueType from the template definition.
    if (!substitutions || index >= substitutions->size()) {
      throw IOException(
          "BINXML substitution %llu was not available at offset %llu",
          static_cast<unsigned long long>(index),
          static_cast<unsigned long long>(substitution_offset));
    }
    auto &value = (*substitutions)[index];
    if (value.is_null) {
      return BaseToken(token) != OPTIONAL_SUBSTITUTION_TOKEN;
    }
    if (value.type == BINXML_TYPE) {
      if (!allow_binxml) {
        throw IOException("BINXML nested binary XML substitution is not valid "
                          "here at offset %llu",
                          static_cast<unsigned long long>(substitution_offset));
      }
      auto nested_offset = SkipNestedDfPreamble(value.binxml);
      if (nested_offset >= value.binxml.size()) {
        throw IOException("BINXML nested substitution payload was empty at "
                          "offset %llu",
                          static_cast<unsigned long long>(substitution_offset));
      }
      BinXmlParser nested(
          const_data_ptr_cast(value.binxml.data() + nested_offset),
          value.binxml.size() - nested_offset, sink);
      nested.ParseDocument();
      return true;
    }
    text += value.text;
    return true;
  }

  bool ReadCharDataStartingWith(uint8_t token, std::string &text,
                                bool allow_binxml) {
    bool include = true;
    while (true) {
      auto base = BaseToken(token);
      if (base == VALUE_TEXT_TOKEN) {
        text += ReadInlineValueText(token);
      } else if (base == NORMAL_SUBSTITUTION_TOKEN ||
                 base == OPTIONAL_SUBSTITUTION_TOKEN) {
        include = ReadSubstitutionValue(token, text, allow_binxml) && include;
      } else if (base == CHAR_REF_TOKEN) {
        auto codepoint = ReadUInt16();
        AppendUtf8(text, codepoint);
      } else if (base == ENTITY_REF_TOKEN) {
        text += "&";
        text += ReadName();
        text += ";";
      } else {
        FailUnsupported(token, offset - 1);
      }
      if (!HasMore(token)) {
        return include;
      }
      token = ReadByte();
    }
  }

  case_insensitive_map_t<std::string> ReadAttributes() {
    auto attr_list_start = offset;
    auto attr_list_length = ReadUInt32();
    auto attr_list_end = offset + attr_list_length;
    if (attr_list_end > size) {
      Fail("attribute list exceeded payload size");
    }
    case_insensitive_map_t<std::string> attributes;
    while (offset < attr_list_end) {
      auto token_offset = offset;
      auto token = ReadByte();
      if (BaseToken(token) != ATTRIBUTE_TOKEN) {
        FailUnsupported(token, token_offset);
      }
      auto name = ReadName();
      std::string value;
      bool include = true;
      if (offset < attr_list_end) {
        auto value_token = ReadByte();
        include = ReadCharDataStartingWith(value_token, value, false);
      }
      if (include) {
        attributes[ExtractLocalName(name)] = value;
      }
      if (!HasMore(token)) {
        break;
      }
    }
    if (offset != attr_list_end) {
      offset = attr_list_end;
    }
    (void)attr_list_start;
    return attributes;
  }

  void ParseStartElement(uint8_t token) {
    static constexpr idx_t MAX_BINXML_NESTING_DEPTH = 128;
    if (nesting_depth >= MAX_BINXML_NESTING_DEPTH) {
      Fail("element nesting depth exceeded limit");
    }
    struct DepthGuard {
      idx_t &depth;
      explicit DepthGuard(idx_t &d) : depth(d) { depth++; }
      ~DepthGuard() { depth--; }
    } depth_guard(nesting_depth);
    auto has_attributes = HasMore(token);
    idx_t dependency_id = 0xFFFF;
    if (template_definition) {
      dependency_id = ReadUInt16();
    }
    auto element_length = ReadUInt32();
    auto element_start = offset;
    if (template_definition && dependency_id != 0xFFFF && substitutions &&
        dependency_id < substitutions->size() &&
        (*substitutions)[dependency_id].is_null) {
      offset = element_start + element_length;
      if (offset > size) {
        Fail("dependent element exceeded payload size");
      }
      return;
    }

    auto name = ReadName();
    case_insensitive_map_t<std::string> attributes;
    if (has_attributes) {
      attributes = ReadAttributes();
    }
    auto close_token = ReadByte();
    if (close_token == CLOSE_EMPTY_ELEMENT_TOKEN) {
      sink.EmptyElement(name, std::move(attributes));
      return;
    }
    if (close_token != CLOSE_START_ELEMENT_TOKEN) {
      FailUnsupported(close_token, offset - 1);
    }
    sink.StartElement(name, std::move(attributes));
    while (offset < size && !sink.StoppedEarly()) {
      auto child_offset = offset;
      auto child_token = ReadByte();
      auto base = BaseToken(child_token);
      if (base == END_ELEMENT_TOKEN) {
        sink.EndElement();
        return;
      }
      if (base == OPEN_START_ELEMENT_TOKEN) {
        ParseStartElement(child_token);
        continue;
      }
      if (base == VALUE_TEXT_TOKEN || base == NORMAL_SUBSTITUTION_TOKEN ||
          base == OPTIONAL_SUBSTITUTION_TOKEN || base == CHAR_REF_TOKEN ||
          base == ENTITY_REF_TOKEN) {
        std::string text;
        auto include = ReadCharDataStartingWith(child_token, text, true);
        if (include) {
          sink.Text(text);
        }
        continue;
      }
      if (base == TEMPLATE_INSTANCE_TOKEN) {
        ParseTemplateInstance();
        continue;
      }
      FailUnsupported(child_token, child_offset);
    }
  }

  void ParseTemplateInstance() {
    auto marker = ReadByte();
    if (marker != 0xB0) {
      throw IOException(
          "BINXML expected template definition marker at offset %llu",
          static_cast<unsigned long long>(offset - 1));
    }
    Ensure(16);
    offset += 16; // TemplateId GUID
    auto template_length = ReadUInt32();
    auto template_start = offset;
    auto template_end = template_start + template_length;
    if (template_end > size) {
      Fail("template definition exceeded payload size");
    }
    offset = template_end;

    auto value_count = ReadUInt32();
    if (value_count > (size - offset) / 4) {
      Fail("template value count exceeded payload size");
    }
    struct ValueSpecEntry {
      uint16_t byte_length;
      uint8_t type;
    };
    std::vector<ValueSpecEntry> specs;
    specs.reserve(value_count);
    for (uint32_t i = 0; i < value_count; i++) {
      ValueSpecEntry entry;
      entry.byte_length = ReadUInt16();
      entry.type = ReadByte();
      auto terminator = ReadByte();
      if (terminator != 0) {
        Fail("template value spec was not null terminated");
      }
      specs.push_back(entry);
    }

    std::vector<BinXmlSubstitution> values;
    values.reserve(value_count);
    for (auto &spec : specs) {
      BinXmlSubstitution value;
      value.type = spec.type;
      bool is_null = false;
      if (spec.type == BINXML_TYPE) {
        value.binxml = ReadBytesAsString(spec.byte_length);
      } else {
        value.text = ReadScalarValue(spec.type, spec.byte_length, is_null);
        value.is_null = is_null;
      }
      values.push_back(std::move(value));
    }

    BinXmlParser template_parser(data + template_start, template_length, sink,
                                 &values, true);
    template_parser.ParseDocument();
  }

  void ParseFragmentHeader() {
    auto major = ReadByte();
    auto minor = ReadByte();
    auto flags = ReadByte();
    if (major != 1 || minor != 1 || flags != 0) {
      throw IOException("BINXML unsupported fragment header %u.%u flags 0x%02x "
                        "at offset %llu",
                        major, minor, flags,
                        static_cast<unsigned long long>(offset - 3));
    }
  }

  void ParseToken(uint8_t token) {
    auto token_offset = offset - 1;
    if (IsSsasRecordFamilyToken(token)) {
      throw IOException(
          "BINXML encountered SSAS record token 0x%02x at offset %llu", token,
          static_cast<unsigned long long>(token_offset));
    }
    auto base = BaseToken(token);
    if (base == FRAGMENT_HEADER_TOKEN) {
      ParseFragmentHeader();
      return;
    }
    if (base == OPEN_START_ELEMENT_TOKEN) {
      ParseStartElement(token);
      return;
    }
    if (base == TEMPLATE_INSTANCE_TOKEN) {
      ParseTemplateInstance();
      return;
    }
    FailUnsupported(token, token_offset);
  }

  const_data_ptr_t data;
  idx_t size;
  idx_t offset = 0;
  idx_t nesting_depth = 0;
  XmlaStreamParser &sink;
  const std::vector<BinXmlSubstitution> *substitutions;
  bool template_definition;
};

class SsasBinaryXmlParser {
public:
  SsasBinaryXmlParser(const_data_ptr_t data_p, idx_t size_p,
                      XmlaStreamParser &sink_p)
      : data(data_p), size(size_p), sink(sink_p) {
    auto *value = std::getenv("PBI_SCANNER_DEBUG_SSAS_MEASURES");
    debug_measures_enabled = value && *value;
  }

  void ParseDocument() {
    if (PeekByte() == 0xDF) {
      ReadByte();
      ReadVarUInt();
    }
    if (PeekByte() == 0xB0) {
      ReadByte();
      ReadByte();
    }
    while (offset < size && !sink.StoppedEarly()) {
      ParseRecord();
    }
    FlushPendingStart();
  }

private:
  static constexpr uint8_t SQL_SMALLINT_TOKEN = 0x01;
  static constexpr uint8_t SQL_INT_TOKEN = 0x02;
  static constexpr uint8_t SQL_REAL_TOKEN = 0x03;
  static constexpr uint8_t SQL_FLOAT_TOKEN = 0x04;
  static constexpr uint8_t SQL_MONEY_TOKEN = 0x05;
  static constexpr uint8_t SQL_BIT_TOKEN = 0x06;
  static constexpr uint8_t SQL_TINYINT_TOKEN = 0x07;
  static constexpr uint8_t SQL_BIGINT_TOKEN = 0x08;
  static constexpr uint8_t SQL_NCHAR_TOKEN = 0x0E;
  static constexpr uint8_t SQL_NVARCHAR_TOKEN = 0x11;
  static constexpr uint8_t EMPTY_TEXT_TOKEN = 0x86;
  static constexpr idx_t MEASURE_TRACE_LIMIT = 200;

  struct ExpandedName {
    std::string prefix;
    std::string local_name;
    std::string uri;
  };

  bool DebugSsasMeasuresEnabled() const { return debug_measures_enabled; }

  [[noreturn]] void Fail(const char *message) const {
    throw IOException("SSAS binary XML %s at offset %llu", message,
                      static_cast<unsigned long long>(offset));
  }

  [[noreturn]] void FailUnsupported(uint8_t token, idx_t token_offset) const {
    throw IOException("SSAS binary XML unsupported token 0x%02x at offset %llu",
                      token, static_cast<unsigned long long>(token_offset));
  }

  void Ensure(idx_t bytes) const {
    if (offset + bytes > size) {
      Fail("payload ended unexpectedly");
    }
  }

  uint8_t PeekByte() const {
    if (offset >= size) {
      return 0;
    }
    return data[offset];
  }

  uint8_t ReadByte() {
    Ensure(1);
    return data[offset++];
  }

  uint32_t ReadVarUInt() {
    uint32_t result = 0;
    for (uint32_t shift = 0; shift <= 28; shift += 7) {
      auto byte = ReadByte();
      result |= static_cast<uint32_t>(byte & 0x7F) << shift;
      if ((byte & 0x80) == 0) {
        return result;
      }
    }
    Fail("variable integer was too large");
  }

  static bool TryReadVarUIntAt(const_data_ptr_t input, idx_t input_size,
                               idx_t start, uint32_t &value_out,
                               idx_t &next_offset_out) {
    if (start >= input_size) {
      return false;
    }
    uint32_t value = 0;
    idx_t pos = start;
    for (uint32_t shift = 0; shift <= 28; shift += 7) {
      if (pos >= input_size) {
        return false;
      }
      auto byte = static_cast<uint8_t>(input[pos++]);
      value |= static_cast<uint32_t>(byte & 0x7F) << shift;
      if ((byte & 0x80) == 0) {
        value_out = value;
        next_offset_out = pos;
        return true;
      }
    }
    return false;
  }

  uint64_t ReadUInt64() {
    Ensure(8);
    uint64_t result = 0;
    for (idx_t i = 0; i < 8; i++) {
      result |= static_cast<uint64_t>(data[offset + i]) << (i * 8);
    }
    offset += 8;
    return result;
  }

  uint32_t ReadUInt32() {
    Ensure(4);
    auto result = static_cast<uint32_t>(data[offset]) |
                  (static_cast<uint32_t>(data[offset + 1]) << 8) |
                  (static_cast<uint32_t>(data[offset + 2]) << 16) |
                  (static_cast<uint32_t>(data[offset + 3]) << 24);
    offset += 4;
    return result;
  }

  int32_t ReadInt32() { return static_cast<int32_t>(ReadUInt32()); }

  double ReadDouble() {
    auto raw = ReadUInt64();
    double value;
    std::memcpy(&value, &raw, sizeof(value));
    return value;
  }

  float ReadFloat() {
    auto raw = ReadUInt32();
    float value;
    std::memcpy(&value, &raw, sizeof(value));
    return value;
  }

  static void AppendUtf8(std::string &result, uint32_t codepoint) {
    if (codepoint <= 0x7F) {
      result.push_back(static_cast<char>(codepoint));
    } else if (codepoint <= 0x7FF) {
      result.push_back(static_cast<char>(0xC0 | (codepoint >> 6)));
      result.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
    } else if (codepoint <= 0xFFFF) {
      result.push_back(static_cast<char>(0xE0 | (codepoint >> 12)));
      result.push_back(static_cast<char>(0x80 | ((codepoint >> 6) & 0x3F)));
      result.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
    } else {
      result.push_back(static_cast<char>(0xF0 | (codepoint >> 18)));
      result.push_back(static_cast<char>(0x80 | ((codepoint >> 12) & 0x3F)));
      result.push_back(static_cast<char>(0x80 | ((codepoint >> 6) & 0x3F)));
      result.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
    }
  }

  std::string FormatDouble(double value) const {
    std::ostringstream stream;
    stream << std::setprecision(17) << value;
    return stream.str();
  }

  std::string FormatScaledInteger(int64_t raw_value, int32_t scale) const {
    bool negative = raw_value < 0;
    uint64_t abs_value;
    if (negative) {
      abs_value = static_cast<uint64_t>(-(raw_value + 1)) + 1;
    } else {
      abs_value = static_cast<uint64_t>(raw_value);
    }
    auto integer_part = abs_value / static_cast<uint64_t>(scale);
    auto fractional_part = abs_value % static_cast<uint64_t>(scale);
    std::ostringstream stream;
    if (negative) {
      stream << "-";
    }
    stream << integer_part;
    if (fractional_part != 0) {
      std::string fraction = std::to_string(fractional_part);
      while (fraction.size() < 4) {
        fraction.insert(fraction.begin(), '0');
      }
      while (!fraction.empty() && fraction.back() == '0') {
        fraction.pop_back();
      }
      stream << "." << fraction;
    }
    return stream.str();
  }

  std::string ReadSqlDateTimeValueText() {
    static constexpr int64_t MICROS_PER_DAY = 24LL * 60LL * 60LL * 1000000LL;
    static const int32_t SQL_DATETIME_BASE_EPOCH_DAYS =
        Date::EpochDays(Date::FromDate(1900, 1, 1));
    auto day_part = static_cast<int32_t>(ReadUInt32());
    auto tick_part = ReadUInt32();
    auto total_micros = static_cast<int64_t>(tick_part) * 1000000LL;
    auto micros = (total_micros + 150) / 300;
    auto day_adjust = micros / MICROS_PER_DAY;
    micros %= MICROS_PER_DAY;
    auto epoch_days = static_cast<int64_t>(SQL_DATETIME_BASE_EPOCH_DAYS) +
                      static_cast<int64_t>(day_part) + day_adjust;
    auto date_value = Date::EpochDaysToDate(static_cast<int32_t>(epoch_days));
    auto timestamp = Timestamp::FromDatetime(date_value, dtime_t(micros));
    return Timestamp::ToString(timestamp);
  }

  std::string ReadUtf16String(idx_t code_units, bool consume_null) {
    Ensure(code_units * 2);
    std::string result;
    result.reserve(code_units);
    for (idx_t i = 0; i < code_units; i++) {
      auto unit = static_cast<uint16_t>(data[offset + i * 2]) |
                  static_cast<uint16_t>(data[offset + i * 2 + 1] << 8);
      if (unit >= 0xD800 && unit <= 0xDBFF && i + 1 < code_units) {
        auto next = static_cast<uint16_t>(data[offset + (i + 1) * 2]) |
                    static_cast<uint16_t>(data[offset + (i + 1) * 2 + 1] << 8);
        if (next >= 0xDC00 && next <= 0xDFFF) {
          auto codepoint =
              0x10000 + (((unit - 0xD800) << 10) | (next - 0xDC00));
          AppendUtf8(result, codepoint);
          i++;
          continue;
        }
      }
      AppendUtf8(result, unit);
    }
    offset += code_units * 2;
    if (consume_null && offset + 1 < size && data[offset] == 0 &&
        data[offset + 1] == 0) {
      offset += 2;
    } else if (consume_null && offset < size && data[offset] == 0) {
      offset++;
    }
    return result;
  }

  std::string InternString(uint8_t token) {
    auto length = ReadVarUInt();
    auto value = ReadUtf16String(length, token == 0xFD);
    if (token == 0xF0) {
      strings.push_back(value);
    }
    return value;
  }

  const std::string &LookupString(uint32_t id) const {
    if (id == 0 || id > strings.size()) {
      throw IOException("SSAS binary XML string id %llu was not defined",
                        static_cast<unsigned long long>(id));
    }
    return strings[id - 1];
  }

  const ExpandedName &LookupName(uint32_t id) const {
    auto mapped = names_by_id.find(id);
    if (mapped != names_by_id.end()) {
      return mapped->second;
    }
    if (id == 0 || id > names.size()) {
      throw IOException("SSAS binary XML name id %llu was not defined",
                        static_cast<unsigned long long>(id));
    }
    return names[id - 1];
  }

  void DefineName() {
    ExpandedName name;
    auto first = ReadVarUInt();
    uint32_t name_id = static_cast<uint32_t>(names.size() + 1);
    uint32_t uri_id;
    uint32_t prefix_id;
    uint32_t local_id;
    if (first > strings.size() + 1) {
      // Some SSAS streams emit an explicit sparse NameId before
      // URI/Prefix/Local.
      name_id = first;
      uri_id = ReadVarUInt();
      prefix_id = ReadVarUInt();
      local_id = ReadVarUInt();
    } else {
      uri_id = first;
      prefix_id = ReadVarUInt();
      local_id = ReadVarUInt();
    }
    if (prefix_id != 0) {
      name.prefix = LookupString(prefix_id);
    }
    if (local_id != 0) {
      name.local_name = LookupString(local_id);
    } else if (prefix_id != 0) {
      name.local_name = LookupString(prefix_id);
    }
    if (uri_id != 0) {
      name.uri = LookupString(uri_id);
    }
    names.push_back(name);
    names_by_id[name_id] = std::move(name);
  }

  std::string NameText(uint32_t name_id) const {
    const auto &name = LookupName(name_id);
    return ExtractLocalName(name.local_name);
  }

  void FlushPendingStart() {
    if (!pending_start) {
      return;
    }
    std::string pushed_local = pending_name;
    sink.StartElement(std::move(pending_name), std::move(pending_attributes));
    element_stack.push_back(std::move(pushed_local));
    pending_attributes.clear();
    pending_name.clear();
    pending_start = false;
  }

  std::string ReadInlineUtf16Value() {
    auto length = ReadVarUInt();
    return ReadUtf16String(length, false);
  }

  bool IsLikelyRecordToken(uint8_t token) const {
    switch (token) {
    case 0x00:
    case 0x01:
    case 0x04:
    case 0x08:
    case 0x0E:
    case 0x10:
    case 0x11:
    case 0x12:
    case 0x13:
    case 0x14:
    case 0x15:
    case 0x16:
    case 0x17:
    case 0x18:
    case 0x19:
    case 0x1A:
    case 0x1B:
    case 0xAE:
    case 0xAF:
    case 0xB0:
    case 0xB1:
    case 0xEF:
    case 0xF0:
    case 0xF8:
    case 0xF9:
    case 0xFA:
    case 0xFB:
    case 0xFD:
    case 0xFE:
    case 0xFF:
      return true;
    default:
      return false;
    }
  }

  bool IsLikelyUtf16FramedTokenValue() const {
    static constexpr uint32_t MAX_INLINE_UTF16_CODE_UNITS = 4096;
    uint32_t maybe_length = 0;
    idx_t next_offset = offset;
    if (!TryReadVarUIntAt(data, size, offset, maybe_length, next_offset)) {
      return false;
    }
    if (maybe_length > MAX_INLINE_UTF16_CODE_UNITS) {
      return false;
    }
    auto payload_end = next_offset + static_cast<idx_t>(maybe_length) * 2;
    if (payload_end > size) {
      return false;
    }
    if (payload_end == size) {
      return true;
    }
    return IsLikelyRecordToken(static_cast<uint8_t>(data[payload_end]));
  }

  std::string ReadTextValue(uint8_t token) {
    switch (token) {
    case SQL_SMALLINT_TOKEN: {
      Ensure(2);
      auto value = static_cast<int16_t>(data[offset] | (data[offset + 1] << 8));
      offset += 2;
      return std::to_string(value);
    }
    case SQL_INT_TOKEN:
      return std::to_string(ReadInt32());
    case SQL_REAL_TOKEN:
      return FormatDouble(ReadFloat());
    case SQL_FLOAT_TOKEN:
      return FormatDouble(ReadDouble());
    case SQL_MONEY_TOKEN:
      return FormatScaledInteger(static_cast<int64_t>(ReadUInt64()), 10000);
    case SQL_BIT_TOKEN:
      return ReadByte() ? "true" : "false";
    case SQL_TINYINT_TOKEN:
      return std::to_string(ReadByte());
    case SQL_BIGINT_TOKEN:
      return std::to_string(static_cast<int64_t>(ReadUInt64()));
    case 0x10:
    case SQL_NCHAR_TOKEN:
    case SQL_NVARCHAR_TOKEN:
      return ReadInlineUtf16Value();
    case 0x12:
      return ReadSqlDateTimeValueText();
    // Legacy SSAS compact scalars (same wire shapes; opcode overlap with other
    // MS-BINXML type tags in non-cell contexts).
    case 0x13: {
      Ensure(2);
      auto value = static_cast<int16_t>(data[offset] | (data[offset + 1] << 8));
      offset += 2;
      return std::to_string(value);
    }
    case 0x14:
      return std::to_string(ReadInt32());
    case 0x15:
      return FormatDouble(ReadDouble());
    case 0x16:
      return "true";
    case 0x17:
      return "false";
    case 0xAE:
    case 0xAF:
    case 0xB0:
    case 0xB1: {
      if (IsLikelyUtf16FramedTokenValue()) {
        return ReadInlineUtf16Value();
      }
      return FormatDouble(ReadDouble());
    }
    case 0x18:
      return std::to_string(ReadByte());
    case 0x19: {
      Ensure(2);
      auto value =
          static_cast<uint16_t>(data[offset] | (data[offset + 1] << 8));
      offset += 2;
      return std::to_string(value);
    }
    case 0x1A: {
      Ensure(4);
      auto value = static_cast<uint32_t>(data[offset]) |
                   (static_cast<uint32_t>(data[offset + 1]) << 8) |
                   (static_cast<uint32_t>(data[offset + 2]) << 16) |
                   (static_cast<uint32_t>(data[offset + 3]) << 24);
      offset += 4;
      return std::to_string(value);
    }
    case 0x1B:
      return std::to_string(ReadUInt64());
    case EMPTY_TEXT_TOKEN:
      return std::string();
    default:
      FailUnsupported(token, offset - 1);
    }
  }

  void ParseAttribute() {
    auto name_id = ReadVarUInt();
    auto value_token = ReadByte();
    pending_attributes[NameText(name_id)] = ReadTextValue(value_token);
  }

  void ParseStartElement() {
    FlushPendingStart();
    pending_name = NameText(ReadVarUInt());
    last_started_name = pending_name;
    pending_attributes.clear();
    pending_start = true;
  }

  void ParseRecord() {
    auto token_offset = offset;
    auto token = ReadByte();
    switch (token) {
    case 0x00:
      return;
    case 0xF0:
    case 0xFD:
    case 0xFE:
      InternString(token);
      return;
    case 0xEF:
      DefineName();
      return;
    case 0xF8:
      ParseStartElement();
      return;
    case 0x01:
      // MS-BINXML uses 0x01 for SQL-SMALLINT. SSAS also uses 0x01 as a compact
      // start/control marker; the following varuint can match a known name id.
      // When we are in a pending cell under a data row, the next bytes are cell
      // payload — treat as smallint first so low values (e.g. int16 1 = 0x01
      // 0x00) cannot be mistaken for name id 1. Do not do this for arbitrary
      // pending starts (schema/metadata or a pending row before it is flushed).
      if (pending_start && !element_stack.empty() &&
          element_stack.back() == "row") {
        auto cell_name = pending_start ? pending_name : last_started_name;
        FlushPendingStart();
        auto text = ReadTextValue(SQL_SMALLINT_TOKEN);
        if (DebugSsasMeasuresEnabled() && !cell_name.empty() &&
            measure_trace_count < MEASURE_TRACE_LIMIT) {
          std::fprintf(
              stderr,
              "[pbi_scanner] SSAS row cell=%s token=0x%02x "
              "text_len=%llu text=\"%s\"\n",
              cell_name.c_str(), static_cast<unsigned int>(SQL_SMALLINT_TOKEN),
              static_cast<unsigned long long>(text.size()), text.c_str());
          measure_trace_count++;
        }
        sink.Text(text);
        return;
      }
      // Disambiguate compact start vs metadata by probing the following
      // varuint.
      {
        uint32_t maybe_name_id = 0;
        idx_t next_offset = offset;
        if (TryReadVarUIntAt(data, size, offset, maybe_name_id, next_offset) &&
            (names_by_id.find(maybe_name_id) != names_by_id.end() ||
             (maybe_name_id >= 1 && maybe_name_id <= names.size()))) {
          ParseStartElement();
          return;
        }
      }
      FlushPendingStart();
      return;
    case 0xF6:
      ParseAttribute();
      return;
    case 0xF5:
      FlushPendingStart();
      return;
    case 0xF7:
      FlushPendingStart();
      sink.EndElement();
      if (!element_stack.empty()) {
        element_stack.pop_back();
      }
      return;
    case SQL_INT_TOKEN:
    case SQL_REAL_TOKEN:
    case SQL_FLOAT_TOKEN:
    case SQL_MONEY_TOKEN:
    case SQL_BIT_TOKEN:
    case SQL_TINYINT_TOKEN:
    case SQL_BIGINT_TOKEN:
    case 0x10:
    case SQL_NCHAR_TOKEN:
    case SQL_NVARCHAR_TOKEN:
    case 0x12:
    case 0x13:
    case 0x14:
    case 0x15:
    case 0x16:
    case 0x17:
    case 0xAE:
    case 0xAF:
    case 0xB0:
    case 0xB1:
    case 0x18:
    case 0x19:
    case 0x1A:
    case 0x1B:
    case EMPTY_TEXT_TOKEN: {
      auto cell_name = pending_start ? pending_name : last_started_name;
      FlushPendingStart();
      auto text = ReadTextValue(token);
      if (DebugSsasMeasuresEnabled() && !cell_name.empty() &&
          measure_trace_count < MEASURE_TRACE_LIMIT) {
        std::fprintf(stderr,
                     "[pbi_scanner] SSAS row cell=%s token=0x%02x "
                     "text_len=%llu text=\"%s\"\n",
                     cell_name.c_str(), static_cast<unsigned int>(token),
                     static_cast<unsigned long long>(text.size()),
                     text.c_str());
        measure_trace_count++;
      }
      sink.Text(text);
    }
      return;
    default:
      FailUnsupported(token, token_offset);
    }
  }

  const_data_ptr_t data;
  idx_t size;
  idx_t offset = 0;
  XmlaStreamParser &sink;
  std::vector<std::string> strings;
  std::vector<ExpandedName> names;
  std::unordered_map<uint32_t, ExpandedName> names_by_id;
  idx_t measure_trace_count = 0;
  bool debug_measures_enabled = false;
  bool pending_start = false;
  std::string pending_name;
  std::string last_started_name;
  case_insensitive_map_t<std::string> pending_attributes;
  std::vector<std::string> element_stack;
};

class SsasFastRowParser {
public:
  SsasFastRowParser(
      const std::vector<XmlaColumn> &columns_p,
      const std::function<bool(const std::vector<Value> &row)> &on_row_p,
      const std::function<bool()> &should_stop_p)
      : columns(columns_p), on_row(on_row_p), should_stop(should_stop_p),
        streaming(true) {
    InitializeColumnIndexes();
  }

  SsasFastRowParser(
      const_data_ptr_t data_p, idx_t size_p,
      const std::vector<XmlaColumn> &columns_p,
      const std::function<bool(const std::vector<Value> &row)> &on_row_p,
      const std::function<bool()> &should_stop_p)
      : data(data_p), size(size_p), columns(columns_p), on_row(on_row_p),
        should_stop(should_stop_p) {
    InitializeColumnIndexes();
  }

  void ParseDocument() { ParseAvailable(true); }

  bool Feed(const_data_ptr_t data_p, idx_t size_p) {
    owned_data.append(reinterpret_cast<const char *>(data_p), size_p);
    data = const_data_ptr_cast(owned_data.data());
    size = owned_data.size();
    ParseAvailable(false);
    CompactOwnedData();
    return !stopped_early;
  }

  void Finish() {
    ParseAvailable(true);
    CompactOwnedData();
  }

  idx_t ProducedRows() const { return produced_rows; }

private:
  class NeedMoreInputException {};

  enum class ElementKind : uint8_t { OTHER, SCHEMA, ROW };
  static constexpr uint8_t SQL_SMALLINT_TOKEN = 0x01;
  static constexpr uint8_t SQL_INT_TOKEN = 0x02;
  static constexpr uint8_t SQL_REAL_TOKEN = 0x03;
  static constexpr uint8_t SQL_FLOAT_TOKEN = 0x04;
  static constexpr uint8_t SQL_MONEY_TOKEN = 0x05;
  static constexpr uint8_t SQL_BIT_TOKEN = 0x06;
  static constexpr uint8_t SQL_TINYINT_TOKEN = 0x07;
  static constexpr uint8_t SQL_BIGINT_TOKEN = 0x08;
  static constexpr uint8_t SQL_NCHAR_TOKEN = 0x0E;
  static constexpr uint8_t SQL_NVARCHAR_TOKEN = 0x11;
  static constexpr uint8_t EMPTY_TEXT_TOKEN = 0x86;
  static constexpr idx_t CELL_TRACE_LIMIT = 80;
  static constexpr idx_t STREAMING_CHECKPOINT_THRESHOLD = 512;

  struct ExpandedName {
    std::string prefix;
    std::string local_name;
    std::string uri;
    idx_t column_index = DConstants::INVALID_INDEX;
  };

  struct StackEntry {
    uint32_t name_id;
    ElementKind kind;
  };

  struct ParserState {
    idx_t offset;
    std::vector<std::string> strings;
    std::vector<ExpandedName> names;
    std::unordered_map<uint32_t, ExpandedName> names_by_id;
    std::vector<StackEntry> stack;
    std::vector<Value> current_row;
    idx_t inside_schema;
    idx_t produced_rows;
    idx_t cell_trace_count;
    uint32_t pending_name_id;
    bool pending_start;
    bool stopped_early;
    bool normalized_preamble;
  };

  void InitializeColumnIndexes() {
    auto *debug_value = std::getenv("PBI_SCANNER_DEBUG_SSAS_MEASURES");
    debug_trace_enabled = debug_value && *debug_value;
    for (idx_t i = 0; i < columns.size(); i++) {
      column_indexes[columns[i].name] = i;
      column_indexes_lower[StringUtil::Lower(columns[i].name)] = i;
    }
  }

  ParserState CaptureState() const {
    return ParserState{offset,
                       strings,
                       names,
                       names_by_id,
                       stack,
                       current_row,
                       inside_schema,
                       produced_rows,
                       cell_trace_count,
                       pending_name_id,
                       pending_start,
                       stopped_early,
                       normalized_preamble};
  }

  void RestoreState(const ParserState &state) {
    offset = state.offset;
    strings = state.strings;
    names = state.names;
    names_by_id = state.names_by_id;
    stack = state.stack;
    current_row = state.current_row;
    inside_schema = state.inside_schema;
    produced_rows = state.produced_rows;
    cell_trace_count = state.cell_trace_count;
    pending_name_id = state.pending_name_id;
    pending_start = state.pending_start;
    stopped_early = state.stopped_early;
    normalized_preamble = state.normalized_preamble;
  }

  void ParseAvailable(bool final) {
    final_parse_pass = final;
    if (!normalized_preamble && (PeekByte() == 0xDF || PeekByte() == 0xB0)) {
      auto state = streaming ? CaptureState() : ParserState();
      try {
        if (PeekByte() == 0xDF) {
          ReadByte();
          ReadVarUInt();
          if (streaming && !final && offset >= size) {
            throw NeedMoreInputException();
          }
        }
        if (PeekByte() == 0xB0) {
          ReadByte();
          ReadByte();
        }
        normalized_preamble = true;
      } catch (const NeedMoreInputException &) {
        if (!streaming || final) {
          Fail("payload ended unexpectedly");
        }
        RestoreState(state);
        return;
      }
    } else {
      normalized_preamble = true;
    }
    while (offset < size && !stopped_early) {
      if (should_stop && should_stop()) {
        stopped_early = true;
        return;
      }
      auto checkpoint = streaming;
      auto state = checkpoint ? CaptureState() : ParserState();
      try {
        ParseRecord();
      } catch (const NeedMoreInputException &) {
        if (!streaming || final) {
          Fail("payload ended unexpectedly");
        }
        RestoreState(state);
        return;
      }
    }
    if (final) {
      FlushPendingStart();
    }
  }

  void CompactOwnedData() {
    constexpr idx_t COMPACT_THRESHOLD = 1024 * 1024;
    if (!streaming || offset == 0) {
      return;
    }
    if (offset >= COMPACT_THRESHOLD || offset * 2 > owned_data.size()) {
      owned_data.erase(0, offset);
      offset = 0;
      data = const_data_ptr_cast(owned_data.data());
      size = owned_data.size();
    }
  }

  [[noreturn]] void Fail(const char *message) const {
    throw IOException("SSAS fast row parser %s at offset %llu", message,
                      static_cast<unsigned long long>(offset));
  }

  [[noreturn]] void FailUnsupported(uint8_t token, idx_t token_offset) const {
    throw IOException(
        "SSAS fast row parser unsupported token 0x%02x at offset %llu", token,
        static_cast<unsigned long long>(token_offset));
  }

  void Ensure(idx_t bytes) const {
    if (offset + bytes > size) {
      if (streaming) {
        throw NeedMoreInputException();
      }
      Fail("payload ended unexpectedly");
    }
  }

  uint8_t PeekByte() const {
    if (offset >= size) {
      return 0;
    }
    return data[offset];
  }

  uint8_t ReadByte() {
    Ensure(1);
    return data[offset++];
  }

  uint32_t ReadVarUInt() {
    uint32_t result = 0;
    for (uint32_t shift = 0; shift <= 28; shift += 7) {
      auto byte = ReadByte();
      result |= static_cast<uint32_t>(byte & 0x7F) << shift;
      if ((byte & 0x80) == 0) {
        return result;
      }
    }
    Fail("variable integer was too large");
  }

  static bool TryReadVarUIntAt(const_data_ptr_t input, idx_t input_size,
                               idx_t start, uint32_t &value_out,
                               idx_t &next_offset_out) {
    if (start >= input_size) {
      return false;
    }
    uint32_t value = 0;
    idx_t pos = start;
    for (uint32_t shift = 0; shift <= 28; shift += 7) {
      if (pos >= input_size) {
        return false;
      }
      auto byte = static_cast<uint8_t>(input[pos++]);
      value |= static_cast<uint32_t>(byte & 0x7F) << shift;
      if ((byte & 0x80) == 0) {
        value_out = value;
        next_offset_out = pos;
        return true;
      }
    }
    return false;
  }

  uint16_t ReadUInt16() {
    Ensure(2);
    auto value = static_cast<uint16_t>(data[offset]) |
                 static_cast<uint16_t>(data[offset + 1] << 8);
    offset += 2;
    return value;
  }

  uint32_t ReadUInt32() {
    Ensure(4);
    auto value = static_cast<uint32_t>(data[offset]) |
                 (static_cast<uint32_t>(data[offset + 1]) << 8) |
                 (static_cast<uint32_t>(data[offset + 2]) << 16) |
                 (static_cast<uint32_t>(data[offset + 3]) << 24);
    offset += 4;
    return value;
  }

  int32_t ReadInt32() { return static_cast<int32_t>(ReadUInt32()); }

  uint64_t ReadUInt64() {
    Ensure(8);
    uint64_t result = 0;
    for (idx_t i = 0; i < 8; i++) {
      result |= static_cast<uint64_t>(data[offset + i]) << (i * 8);
    }
    offset += 8;
    return result;
  }

  double ReadDouble() {
    auto raw = ReadUInt64();
    double value;
    std::memcpy(&value, &raw, sizeof(value));
    return value;
  }

  float ReadFloat() {
    auto raw = ReadUInt32();
    float value;
    std::memcpy(&value, &raw, sizeof(value));
    return value;
  }

  static void AppendUtf8(std::string &result, uint32_t codepoint) {
    if (codepoint <= 0x7F) {
      result.push_back(static_cast<char>(codepoint));
    } else if (codepoint <= 0x7FF) {
      result.push_back(static_cast<char>(0xC0 | (codepoint >> 6)));
      result.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
    } else if (codepoint <= 0xFFFF) {
      result.push_back(static_cast<char>(0xE0 | (codepoint >> 12)));
      result.push_back(static_cast<char>(0x80 | ((codepoint >> 6) & 0x3F)));
      result.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
    } else {
      result.push_back(static_cast<char>(0xF0 | (codepoint >> 18)));
      result.push_back(static_cast<char>(0x80 | ((codepoint >> 12) & 0x3F)));
      result.push_back(static_cast<char>(0x80 | ((codepoint >> 6) & 0x3F)));
      result.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
    }
  }

  std::string FormatDouble(double value) const {
    std::ostringstream stream;
    stream << std::setprecision(17) << value;
    return stream.str();
  }

  std::string FormatScaledInteger(int64_t raw_value, int32_t scale) const {
    bool negative = raw_value < 0;
    uint64_t abs_value;
    if (negative) {
      abs_value = static_cast<uint64_t>(-(raw_value + 1)) + 1;
    } else {
      abs_value = static_cast<uint64_t>(raw_value);
    }
    auto integer_part = abs_value / static_cast<uint64_t>(scale);
    auto fractional_part = abs_value % static_cast<uint64_t>(scale);
    std::ostringstream stream;
    if (negative) {
      stream << "-";
    }
    stream << integer_part;
    if (fractional_part != 0) {
      std::string fraction = std::to_string(fractional_part);
      while (fraction.size() < 4) {
        fraction.insert(fraction.begin(), '0');
      }
      while (!fraction.empty() && fraction.back() == '0') {
        fraction.pop_back();
      }
      stream << "." << fraction;
    }
    return stream.str();
  }

  std::string ReadSqlDateTimeValueText() {
    static constexpr int64_t MICROS_PER_DAY = 24LL * 60LL * 60LL * 1000000LL;
    static const int32_t SQL_DATETIME_BASE_EPOCH_DAYS =
        Date::EpochDays(Date::FromDate(1900, 1, 1));
    auto day_part = static_cast<int32_t>(ReadUInt32());
    auto tick_part = ReadUInt32();
    auto total_micros = static_cast<int64_t>(tick_part) * 1000000LL;
    auto micros = (total_micros + 150) / 300;
    auto day_adjust = micros / MICROS_PER_DAY;
    micros %= MICROS_PER_DAY;
    auto epoch_days = static_cast<int64_t>(SQL_DATETIME_BASE_EPOCH_DAYS) +
                      static_cast<int64_t>(day_part) + day_adjust;
    auto date_value = Date::EpochDaysToDate(static_cast<int32_t>(epoch_days));
    auto timestamp = Timestamp::FromDatetime(date_value, dtime_t(micros));
    return Timestamp::ToString(timestamp);
  }

  std::string ReadUtf16String(idx_t code_units, bool consume_null) {
    Ensure(code_units * 2);
    std::string result;
    result.reserve(code_units);
    for (idx_t i = 0; i < code_units; i++) {
      auto unit = static_cast<uint16_t>(data[offset + i * 2]) |
                  static_cast<uint16_t>(data[offset + i * 2 + 1] << 8);
      if (unit >= 0xD800 && unit <= 0xDBFF && i + 1 < code_units) {
        auto next = static_cast<uint16_t>(data[offset + (i + 1) * 2]) |
                    static_cast<uint16_t>(data[offset + (i + 1) * 2 + 1] << 8);
        if (next >= 0xDC00 && next <= 0xDFFF) {
          auto codepoint =
              0x10000 + (((unit - 0xD800) << 10) | (next - 0xDC00));
          AppendUtf8(result, codepoint);
          i++;
          continue;
        }
      }
      AppendUtf8(result, unit);
    }
    offset += code_units * 2;
    if (consume_null && offset + 1 < size && data[offset] == 0 &&
        data[offset + 1] == 0) {
      offset += 2;
    } else if (consume_null && offset < size && data[offset] == 0) {
      offset++;
    }
    return result;
  }

  std::string InternString(uint8_t token) {
    auto length = ReadVarUInt();
    auto value = ReadUtf16String(length, token == 0xFD);
    if (token == 0xF0) {
      strings.push_back(value);
    }
    return value;
  }

  const std::string &LookupString(uint32_t id) const {
    if (id == 0 || id > strings.size()) {
      throw IOException("SSAS fast row parser string id %llu was not defined",
                        static_cast<unsigned long long>(id));
    }
    return strings[id - 1];
  }

  const ExpandedName &LookupName(uint32_t id) const {
    auto mapped = names_by_id.find(id);
    if (mapped != names_by_id.end()) {
      return mapped->second;
    }
    if (id == 0 || id > names.size()) {
      throw IOException("SSAS fast row parser name id %llu was not defined",
                        static_cast<unsigned long long>(id));
    }
    return names[id - 1];
  }

  ExpandedName &LookupNameMutable(uint32_t id) {
    auto mapped = names_by_id.find(id);
    if (mapped != names_by_id.end()) {
      return mapped->second;
    }
    if (id == 0 || id > names.size()) {
      throw IOException("SSAS fast row parser name id %llu was not defined",
                        static_cast<unsigned long long>(id));
    }
    return names[id - 1];
  }

  idx_t ResolveColumnIndex(const std::string &name) const {
    auto exact = column_indexes.find(name);
    if (exact != column_indexes.end()) {
      return exact->second;
    }
    auto lowered = column_indexes_lower.find(StringUtil::Lower(name));
    if (lowered != column_indexes_lower.end()) {
      return lowered->second;
    }
    return DConstants::INVALID_INDEX;
  }

  void DefineName() {
    ExpandedName name;
    auto first = ReadVarUInt();
    uint32_t name_id = static_cast<uint32_t>(names.size() + 1);
    uint32_t uri_id;
    uint32_t prefix_id;
    uint32_t local_id;
    if (first > strings.size() + 1) {
      name_id = first;
      uri_id = ReadVarUInt();
      prefix_id = ReadVarUInt();
      local_id = ReadVarUInt();
    } else {
      uri_id = first;
      prefix_id = ReadVarUInt();
      local_id = ReadVarUInt();
    }
    if (prefix_id != 0) {
      name.prefix = LookupString(prefix_id);
    }
    if (local_id != 0) {
      name.local_name = DecodeXMLName(ExtractLocalName(LookupString(local_id)));
    } else if (prefix_id != 0) {
      name.local_name =
          DecodeXMLName(ExtractLocalName(LookupString(prefix_id)));
    }
    if (uri_id != 0) {
      name.uri = LookupString(uri_id);
    }
    name.column_index = ResolveColumnIndex(name.local_name);
    names.push_back(name);
    names_by_id[name_id] = std::move(name);
  }

  idx_t ResolveCellColumnIndex(uint32_t name_id) const {
    const auto &name = LookupName(name_id);
    if (name.column_index != DConstants::INVALID_INDEX) {
      return name.column_index;
    }
    return DConstants::INVALID_INDEX;
  }

  idx_t ResolveRuntimeCellColumnIndex(uint32_t name_id) {
    auto resolved = ResolveCellColumnIndex(name_id);
    if (resolved != DConstants::INVALID_INDEX) {
      return resolved;
    }
    auto &name = LookupNameMutable(name_id);
    auto ordinal = CompactXmlaCellOrdinal(name.local_name);
    if (ordinal == DConstants::INVALID_INDEX || ordinal >= columns.size()) {
      return DConstants::INVALID_INDEX;
    }
    name.column_index = ordinal;
    return ordinal;
  }

  void StartElement(uint32_t name_id) {
    const auto &name = LookupName(name_id);
    auto kind = ElementKind::OTHER;
    if (name.local_name == "schema") {
      kind = ElementKind::SCHEMA;
      inside_schema++;
    } else if (name.local_name == "row" && inside_schema == 0) {
      kind = ElementKind::ROW;
      current_row.assign(columns.size(), Value(nullptr));
    }
    stack.push_back(StackEntry{name_id, kind});
  }

  void FlushPendingStart() {
    if (!pending_start) {
      return;
    }
    StartElement(pending_name_id);
    pending_start = false;
    pending_name_id = 0;
  }

  void EndElement() {
    FlushPendingStart();
    if (stack.empty()) {
      return;
    }
    auto entry = stack.back();
    stack.pop_back();
    if (entry.kind == ElementKind::ROW) {
      if (on_row && !on_row(current_row)) {
        stopped_early = true;
      }
      produced_rows++;
      current_row.clear();
      return;
    }
    if (entry.kind == ElementKind::SCHEMA && inside_schema > 0) {
      inside_schema--;
      return;
    }
  }

  std::string ReadInlineUtf16Value() {
    auto length = ReadVarUInt();
    return ReadUtf16String(length, false);
  }

  bool IsLikelyRecordToken(uint8_t token) const {
    switch (token) {
    case 0x00:
    case 0x01:
    case 0x04:
    case 0x08:
    case 0x0E:
    case 0x10:
    case 0x11:
    case 0x12:
    case 0x13:
    case 0x14:
    case 0x15:
    case 0x16:
    case 0x17:
    case 0x18:
    case 0x19:
    case 0x1A:
    case 0x1B:
    case 0xAE:
    case 0xAF:
    case 0xB0:
    case 0xB1:
    case 0xEF:
    case 0xF0:
    case 0xF8:
    case 0xF9:
    case 0xFA:
    case 0xFB:
    case 0xFD:
    case 0xFE:
    case 0xFF:
      return true;
    default:
      return false;
    }
  }

  bool IsLikelyUtf16FramedTokenValue() const {
    static constexpr uint32_t MAX_INLINE_UTF16_CODE_UNITS = 4096;
    uint32_t maybe_length = 0;
    idx_t next_offset = offset;
    if (!TryReadVarUIntAt(data, size, offset, maybe_length, next_offset)) {
      return false;
    }
    if (maybe_length > MAX_INLINE_UTF16_CODE_UNITS) {
      return false;
    }
    auto payload_end = next_offset + static_cast<idx_t>(maybe_length) * 2;
    if (payload_end > size) {
      return false;
    }
    if (payload_end == size) {
      if (streaming && !final_parse_pass) {
        throw NeedMoreInputException();
      }
      return true;
    }
    return IsLikelyRecordToken(static_cast<uint8_t>(data[payload_end]));
  }

  std::string ReadTextValue(uint8_t token) {
    switch (token) {
    case SQL_SMALLINT_TOKEN:
      return std::to_string(static_cast<int16_t>(ReadUInt16()));
    case SQL_INT_TOKEN:
      return std::to_string(ReadInt32());
    case SQL_REAL_TOKEN:
      return FormatDouble(ReadFloat());
    case SQL_FLOAT_TOKEN:
      return FormatDouble(ReadDouble());
    case SQL_MONEY_TOKEN:
      return FormatScaledInteger(static_cast<int64_t>(ReadUInt64()), 10000);
    case SQL_BIT_TOKEN:
      return ReadByte() ? "true" : "false";
    case SQL_TINYINT_TOKEN:
      return std::to_string(ReadByte());
    case SQL_BIGINT_TOKEN:
      return std::to_string(static_cast<int64_t>(ReadUInt64()));
    case 0x10:
    case SQL_NCHAR_TOKEN:
    case SQL_NVARCHAR_TOKEN:
      return ReadInlineUtf16Value();
    case 0x12:
      return ReadSqlDateTimeValueText();
    // Legacy SSAS compact scalars (same wire shapes; opcode overlap with other
    // MS-BINXML type tags in non-cell contexts).
    case 0x13:
      return std::to_string(static_cast<int16_t>(ReadUInt16()));
    case 0x14:
      return std::to_string(ReadInt32());
    case 0x15:
      return FormatDouble(ReadDouble());
    case 0x16:
      return "true";
    case 0x17:
      return "false";
    case 0xAE:
    case 0xAF:
    case 0xB0:
    case 0xB1: {
      if (IsLikelyUtf16FramedTokenValue()) {
        return ReadInlineUtf16Value();
      }
      return FormatDouble(ReadDouble());
    }
    case 0x18:
      return std::to_string(ReadByte());
    case 0x19:
      return std::to_string(ReadUInt16());
    case 0x1A:
      return std::to_string(ReadUInt32());
    case 0x1B:
      return std::to_string(ReadUInt64());
    case EMPTY_TEXT_TOKEN:
      return std::string();
    default:
      FailUnsupported(token, offset - 1);
    }
  }

  Value ValueFromText(const std::string &text,
                      XmlaCoercionKind coercion_kind) const {
    return CoerceXmlValue(text, coercion_kind);
  }

  Value ReadCellValue(uint8_t token, XmlaCoercionKind coercion_kind) {
    switch (token) {
    case SQL_REAL_TOKEN:
    case SQL_FLOAT_TOKEN: {
      auto value = token == SQL_REAL_TOKEN ? static_cast<double>(ReadFloat())
                                           : ReadDouble();
      if (coercion_kind == XmlaCoercionKind::DOUBLE ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::DOUBLE(value);
      }
      return ValueFromText(FormatDouble(value), coercion_kind);
    }
    case 0x15: {
      auto value = ReadDouble();
      if (coercion_kind == XmlaCoercionKind::DOUBLE ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::DOUBLE(value);
      }
      return ValueFromText(FormatDouble(value), coercion_kind);
    }
    case 0xAE:
    case 0xAF:
    case 0xB0:
    case 0xB1: {
      if (IsLikelyUtf16FramedTokenValue()) {
        return ValueFromText(ReadInlineUtf16Value(), coercion_kind);
      }
      auto numeric_value = ReadDouble();
      if (coercion_kind == XmlaCoercionKind::DOUBLE ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::DOUBLE(numeric_value);
      }
      return ValueFromText(FormatDouble(numeric_value), coercion_kind);
    }
    case SQL_MONEY_TOKEN: {
      auto text =
          FormatScaledInteger(static_cast<int64_t>(ReadUInt64()), 10000);
      return ValueFromText(text, coercion_kind);
    }
    case SQL_BIGINT_TOKEN: {
      auto value = static_cast<int64_t>(ReadUInt64());
      if (coercion_kind == XmlaCoercionKind::BIGINT ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::BIGINT(value);
      }
      if (coercion_kind == XmlaCoercionKind::DOUBLE) {
        return Value::DOUBLE(static_cast<double>(value));
      }
      return ValueFromText(std::to_string(value), coercion_kind);
    }
    case 0x12: {
      auto text = ReadSqlDateTimeValueText();
      return ValueFromText(text, coercion_kind);
    }
    case SQL_SMALLINT_TOKEN:
    case 0x13: {
      auto value = static_cast<int16_t>(ReadUInt16());
      if (coercion_kind == XmlaCoercionKind::BIGINT ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::BIGINT(value);
      }
      if (coercion_kind == XmlaCoercionKind::DOUBLE) {
        return Value::DOUBLE(static_cast<double>(value));
      }
      return ValueFromText(std::to_string(value), coercion_kind);
    }
    case SQL_INT_TOKEN:
    case 0x14: {
      auto value = ReadInt32();
      if (coercion_kind == XmlaCoercionKind::BIGINT ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::BIGINT(value);
      }
      if (coercion_kind == XmlaCoercionKind::DOUBLE) {
        return Value::DOUBLE(static_cast<double>(value));
      }
      return ValueFromText(std::to_string(value), coercion_kind);
    }
    case SQL_TINYINT_TOKEN: {
      auto value = static_cast<uint64_t>(ReadByte());
      if (coercion_kind == XmlaCoercionKind::UBIGINT) {
        return Value::UBIGINT(value);
      }
      if (coercion_kind == XmlaCoercionKind::BIGINT ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::BIGINT(static_cast<int64_t>(value));
      }
      if (coercion_kind == XmlaCoercionKind::DOUBLE) {
        return Value::DOUBLE(static_cast<double>(value));
      }
      return ValueFromText(std::to_string(value), coercion_kind);
    }
    case SQL_BIT_TOKEN:
      if (ReadByte()) {
        if (coercion_kind == XmlaCoercionKind::BOOLEAN ||
            coercion_kind == XmlaCoercionKind::INFER) {
          return Value::BOOLEAN(true);
        }
        return ValueFromText("true", coercion_kind);
      }
      if (coercion_kind == XmlaCoercionKind::BOOLEAN ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::BOOLEAN(false);
      }
      return ValueFromText("false", coercion_kind);
    case 0x16:
      if (coercion_kind == XmlaCoercionKind::BOOLEAN ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::BOOLEAN(true);
      }
      return ValueFromText("true", coercion_kind);
    case 0x17:
      if (coercion_kind == XmlaCoercionKind::BOOLEAN ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::BOOLEAN(false);
      }
      return ValueFromText("false", coercion_kind);
    case 0x19: {
      auto value = static_cast<uint64_t>(ReadUInt16());
      if (coercion_kind == XmlaCoercionKind::UBIGINT) {
        return Value::UBIGINT(value);
      }
      if (coercion_kind == XmlaCoercionKind::BIGINT ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::BIGINT(static_cast<int64_t>(value));
      }
      if (coercion_kind == XmlaCoercionKind::DOUBLE) {
        return Value::DOUBLE(static_cast<double>(value));
      }
      return ValueFromText(std::to_string(value), coercion_kind);
    }
    case 0x1A: {
      auto value = static_cast<uint64_t>(ReadUInt32());
      if (coercion_kind == XmlaCoercionKind::UBIGINT) {
        return Value::UBIGINT(value);
      }
      if (coercion_kind == XmlaCoercionKind::BIGINT ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::BIGINT(static_cast<int64_t>(value));
      }
      if (coercion_kind == XmlaCoercionKind::DOUBLE) {
        return Value::DOUBLE(static_cast<double>(value));
      }
      return ValueFromText(std::to_string(value), coercion_kind);
    }
    case 0x1B: {
      auto value = ReadUInt64();
      if (coercion_kind == XmlaCoercionKind::UBIGINT ||
          coercion_kind == XmlaCoercionKind::INFER) {
        return Value::UBIGINT(value);
      }
      if (coercion_kind == XmlaCoercionKind::DOUBLE) {
        return Value::DOUBLE(static_cast<double>(value));
      }
      return ValueFromText(std::to_string(value), coercion_kind);
    }
    case 0x10:
    case SQL_NCHAR_TOKEN:
    case SQL_NVARCHAR_TOKEN:
      return ValueFromText(ReadInlineUtf16Value(), coercion_kind);
    case EMPTY_TEXT_TOKEN:
      return ValueFromText(std::string(), coercion_kind);
    default:
      FailUnsupported(token, offset - 1);
    }
  }

  void ParseAttribute() {
    ReadVarUInt();
    auto value_token = ReadByte();
    ReadTextValue(value_token);
  }

  void ParseStartElement() {
    FlushPendingStart();
    pending_name_id = ReadVarUInt();
    pending_start = true;
  }

  bool ParentIsRow() const {
    return !stack.empty() && stack.back().kind == ElementKind::ROW;
  }

  idx_t ActiveColumnIndex() {
    if (pending_start && ParentIsRow()) {
      return ResolveRuntimeCellColumnIndex(pending_name_id);
    }
    if (stack.size() >= 2 && stack[stack.size() - 2].kind == ElementKind::ROW) {
      return ResolveRuntimeCellColumnIndex(stack.back().name_id);
    }
    return DConstants::INVALID_INDEX;
  }

  void ParseText(uint8_t token) {
    auto column_index = ActiveColumnIndex();
    if (debug_trace_enabled && cell_trace_count < CELL_TRACE_LIMIT) {
      std::string cell_name;
      if (pending_start) {
        cell_name = LookupName(pending_name_id).local_name;
      } else if (!stack.empty()) {
        cell_name = LookupName(stack.back().name_id).local_name;
      }
      std::fprintf(stderr,
                   "[pbi_scanner] SSAS fast cell=%s token=0x%02x "
                   "parent_is_row=%d column_index=%llu\n",
                   cell_name.c_str(), static_cast<unsigned int>(token),
                   ParentIsRow() ? 1 : 0,
                   static_cast<unsigned long long>(column_index));
      cell_trace_count++;
    }
    FlushPendingStart();
    if (column_index == DConstants::INVALID_INDEX || current_row.empty()) {
      ReadTextValue(token);
      return;
    }
    current_row[column_index] =
        ReadCellValue(token, columns[column_index].coercion_kind);
  }

  void ParseRecord() {
    auto token_offset = offset;
    auto token = ReadByte();
    switch (token) {
    case 0x00:
      return;
    case 0xF0:
    case 0xFD:
    case 0xFE:
      InternString(token);
      return;
    case 0xEF:
      DefineName();
      return;
    case 0xF8:
      ParseStartElement();
      return;
    case 0x01: {
      if (pending_start && ParentIsRow()) {
        ParseText(SQL_SMALLINT_TOKEN);
        return;
      }
      uint32_t maybe_name_id = 0;
      idx_t next_offset = offset;
      auto has_name_id =
          TryReadVarUIntAt(data, size, offset, maybe_name_id, next_offset);
      if (!has_name_id) {
        if (streaming) {
          throw NeedMoreInputException();
        }
        FlushPendingStart();
        return;
      }
      if (names_by_id.find(maybe_name_id) != names_by_id.end() ||
          (maybe_name_id >= 1 && maybe_name_id <= names.size())) {
        ParseStartElement();
        return;
      }
      FlushPendingStart();
      return;
    }
    case 0xF6:
      ParseAttribute();
      return;
    case 0xF5:
      FlushPendingStart();
      return;
    case 0xF7:
      EndElement();
      return;
    case SQL_INT_TOKEN:
    case SQL_REAL_TOKEN:
    case SQL_FLOAT_TOKEN:
    case SQL_MONEY_TOKEN:
    case SQL_BIT_TOKEN:
    case SQL_TINYINT_TOKEN:
    case SQL_BIGINT_TOKEN:
    case 0x10:
    case SQL_NCHAR_TOKEN:
    case SQL_NVARCHAR_TOKEN:
    case 0x12:
    case 0x13:
    case 0x14:
    case 0x15:
    case 0x16:
    case 0x17:
    case 0xAE:
    case 0xAF:
    case 0xB0:
    case 0xB1:
    case 0x18:
    case 0x19:
    case 0x1A:
    case 0x1B:
    case EMPTY_TEXT_TOKEN:
      ParseText(token);
      return;
    default:
      FailUnsupported(token, token_offset);
    }
  }

  const_data_ptr_t data;
  idx_t size;
  idx_t offset = 0;
  const std::vector<XmlaColumn> &columns;
  std::function<bool(const std::vector<Value> &row)> on_row;
  std::function<bool()> should_stop;
  std::vector<std::string> strings;
  std::vector<ExpandedName> names;
  std::unordered_map<uint32_t, ExpandedName> names_by_id;
  std::unordered_map<std::string, idx_t> column_indexes;
  std::unordered_map<std::string, idx_t> column_indexes_lower;
  std::vector<StackEntry> stack;
  std::vector<Value> current_row;
  idx_t inside_schema = 0;
  idx_t produced_rows = 0;
  idx_t cell_trace_count = 0;
  uint32_t pending_name_id = 0;
  bool pending_start = false;
  bool stopped_early = false;
  bool normalized_preamble = false;
  bool debug_trace_enabled = false;
  bool streaming = false;
  bool final_parse_pass = false;
  std::string owned_data;
};

struct XmlaSessionState {
  std::string session_id;
  std::string routing_hint;
  std::string workload_moniker;
  std::chrono::steady_clock::time_point last_used;
};

struct XmlaRoutingHints {
  std::string routing_hint;
  std::string workload_moniker;
  std::chrono::steady_clock::time_point last_used;
};

static constexpr int64_t XMLA_SESSION_IDLE_TTL_SECONDS = 10 * 60;
static constexpr idx_t XMLA_SESSION_MAX_PER_KEY = 16;

std::mutex xmla_session_pool_lock;
std::unordered_map<std::string, std::deque<XmlaSessionState>> xmla_session_pool;
std::unordered_map<std::string, XmlaRoutingHints> xmla_routing_cache;

static bool XmlaSessionPoolingDisabled() {
  auto *value = std::getenv("PBI_SCANNER_DISABLE_XMLA_SESSIONS");
  if (!value || !*value) {
    return false;
  }
  auto normalized = StringUtil::Lower(Trimmed(value));
  return normalized == "1" || normalized == "true" || normalized == "yes" ||
         normalized == "on";
}

static std::string HashSecretForPoolKey(const std::string &secret) {
  if (secret.empty()) {
    return "0";
  }
  uint64_t h1 = 14695981039346656037ULL;
  uint64_t h2 = 1099511628211ULL ^ 0x9E3779B97F4A7C15ULL;
  for (unsigned char c : secret) {
    h1 ^= c;
    h1 *= 1099511628211ULL;
    h2 ^= static_cast<uint64_t>(c) + 0x9E3779B9ULL + (h2 << 6) + (h2 >> 2);
  }
  char buf[33];
  std::snprintf(buf, sizeof(buf), "%016llx%016llx",
                static_cast<unsigned long long>(h1),
                static_cast<unsigned long long>(h2));
  return std::string(buf);
}

static void AppendLengthPrefixedKeyPart(std::string &out,
                                        const std::string &part) {
  out += std::to_string(part.size());
  out.push_back(':');
  out += part;
  out.push_back(';');
}

static std::string XmlaSessionPoolKey(const XmlaRequest &request) {
  std::string key;
  key.reserve(request.url.size() + request.catalog.size() + 128);
  AppendLengthPrefixedKeyPart(key, request.url);
  AppendLengthPrefixedKeyPart(key, request.catalog);
  AppendLengthPrefixedKeyPart(key, request.xmla_server);
  AppendLengthPrefixedKeyPart(key, request.xmla_workspace_id);
  AppendLengthPrefixedKeyPart(key, request.auth_scheme);
  AppendLengthPrefixedKeyPart(key, Trimmed(request.effective_user_name));
  AppendLengthPrefixedKeyPart(key, request.read_only ? "ro" : "rw");
  AppendLengthPrefixedKeyPart(key, HashSecretForPoolKey(request.access_token));
  return key;
}

static XmlaSessionState AcquireXmlaSession(const XmlaRequest &request) {
  XmlaSessionState state;
  if (XmlaSessionPoolingDisabled() || request.xmla_server.empty()) {
    return state;
  }
  auto key = XmlaSessionPoolKey(request);
  auto now = std::chrono::steady_clock::now();
  std::lock_guard<std::mutex> guard(xmla_session_pool_lock);
  auto it = xmla_session_pool.find(key);
  if (it != xmla_session_pool.end()) {
    auto &queue = it->second;
    while (!queue.empty()) {
      auto candidate = std::move(queue.back());
      queue.pop_back();
      auto idle = std::chrono::duration_cast<std::chrono::seconds>(
                      now - candidate.last_used)
                      .count();
      if (idle <= XMLA_SESSION_IDLE_TTL_SECONDS &&
          !candidate.session_id.empty()) {
        if (queue.empty()) {
          xmla_session_pool.erase(it);
        }
        return candidate;
      }
    }
    xmla_session_pool.erase(it);
  }
  // Seed routing hint even for a fresh/parallel session so we skip gateway
  // re-routing on the very first request.
  auto hint_it = xmla_routing_cache.find(key);
  if (hint_it != xmla_routing_cache.end()) {
    auto idle = std::chrono::duration_cast<std::chrono::seconds>(
                    now - hint_it->second.last_used)
                    .count();
    if (idle <= XMLA_SESSION_IDLE_TTL_SECONDS) {
      state.routing_hint = hint_it->second.routing_hint;
      state.workload_moniker = hint_it->second.workload_moniker;
    } else {
      xmla_routing_cache.erase(hint_it);
    }
  }
  return state;
}

static void ReleaseXmlaSession(const XmlaRequest &request,
                               XmlaSessionState state, bool reusable) {
  if (XmlaSessionPoolingDisabled() || request.xmla_server.empty()) {
    return;
  }
  if (!reusable) {
    return;
  }
  auto key = XmlaSessionPoolKey(request);
  auto now = std::chrono::steady_clock::now();
  std::lock_guard<std::mutex> guard(xmla_session_pool_lock);
  if (!state.routing_hint.empty() || !state.workload_moniker.empty()) {
    xmla_routing_cache[key] =
        XmlaRoutingHints{state.routing_hint, state.workload_moniker, now};
  }
  if (state.session_id.empty()) {
    return;
  }
  state.last_used = now;
  auto &queue = xmla_session_pool[key];
  if (queue.size() >= XMLA_SESSION_MAX_PER_KEY) {
    queue.pop_front();
  }
  queue.push_back(std::move(state));
}

static void UpdateSessionFromResponse(const HttpResponse &response,
                                      const std::string &parsed_session_id,
                                      XmlaSessionState &state) {
  auto hint = response.GetHeader("x-ms-routing-hint");
  if (!hint.empty()) {
    state.routing_hint = std::move(hint);
  }
  auto moniker = response.GetHeader("x-ms-workload-resource-moniker");
  if (!moniker.empty()) {
    state.workload_moniker = std::move(moniker);
  }
  if (!parsed_session_id.empty()) {
    state.session_id = parsed_session_id;
  }
}

static bool IsSessionInvalidFault(const std::string &fault_message) {
  auto lower = StringUtil::Lower(fault_message);
  return lower.find("session") != std::string::npos &&
         (lower.find("not found") != std::string::npos ||
          lower.find("cannot be found") != std::string::npos ||
          lower.find("expired") != std::string::npos ||
          lower.find("invalid") != std::string::npos ||
          lower.find("does not exist") != std::string::npos);
}

static HttpHeaders
XmlaHeaders(const XmlaRequest &request, XmlaTransportMode transport_mode,
            const XmlaSessionState *session_state = nullptr) {
  // ADOMD.NET / DAX Studio also negotiate SOAP ProtocolCapabilities sx (binary
  // XML) and xpress (compression) per MS docs; that changes the response wire
  // format. Prefer sx+xpress by default because it has the smallest observed
  // payload; callers can set PBI_SCANNER_XMLA_TRANSPORT=plain for fallback.
  HttpHeaders headers{
      std::make_pair("Authorization",
                     request.auth_scheme + " " + request.access_token),
      std::make_pair("SOAPAction",
                     "\"urn:schemas-microsoft-com:xml-analysis:Execute\""),
      std::make_pair("User-Agent", "ASClient/.NET-Core"),
      std::make_pair("X-AS-AcquireTokenStats", "AppName="),
      std::make_pair("X-Transport-Caps-Negotiation-Flags",
                     XmlaTransportFlags(transport_mode)),
      std::make_pair("SspropInitAppName", "pbi_scanner")};
  if (!request.xmla_server.empty()) {
    headers.emplace_back("x-ms-xmlacaps-negotiation-flags",
                         XmlaTransportFlags(transport_mode));
    headers.emplace_back("x-ms-xmlaserver", request.xmla_server);
    headers.emplace_back("x-ms-xmladatabase", request.catalog);
    headers.emplace_back("x-ms-xmlaintendedusage", "0");
    headers.emplace_back("x-ms-xmlatransientmodelmode", "0");
    headers.emplace_back("x-ms-xmladedicatedconnection", "0");
    headers.emplace_back("x-ms-xmlaclienttraits", "1");
    if (request.read_only) {
      headers.emplace_back("x-ms-xmlareadonly", "1");
    }
    headers.emplace_back("x-ms-xmlaapp-general-info",
                         "Host=Other,AadClient=MSAL,CacheUsed=1,ConStrId=1,"
                         "PbipExternal=true,sspropInitApp=pbi_scanner");
    if (session_state) {
      if (!session_state->routing_hint.empty()) {
        headers.emplace_back("x-ms-routing-hint", session_state->routing_hint);
      }
      if (!session_state->workload_moniker.empty()) {
        headers.emplace_back("x-ms-workload-resource-moniker",
                             session_state->workload_moniker);
      }
      if (!session_state->session_id.empty()) {
        headers.emplace_back("x-ms-xmlasession-id", session_state->session_id);
      }
    }
  }
  if (request.auth_scheme == "Bearer" && !request.xmla_workspace_id.empty()) {
    headers.emplace_back("x-ms-xmlaworkspaceobjectid",
                         request.xmla_workspace_id);
  }
#ifdef CPPHTTPLIB_ZLIB_SUPPORT
  headers.emplace_back("Accept-Encoding", "gzip, deflate");
#endif
  return headers;
}

static bool IsPlainXmlaResponse(const HttpResponse &response) {
  auto content_type = StringUtil::Lower(response.GetHeader("Content-Type"));
  auto content_encoding =
      StringUtil::Lower(response.GetHeader("Content-Encoding"));
  if (content_encoding.find("xpress") != std::string::npos) {
    return false;
  }
  return content_type.empty() ||
         StringUtil::StartsWith(content_type, "text/xml") ||
         content_type == "application/xml" ||
         StringUtil::StartsWith(content_type, "application/xml;");
}

static bool IsXpressXmlaResponse(const HttpResponse &response) {
  auto content_type = StringUtil::Lower(response.GetHeader("Content-Type"));
  return content_type.find("application/xml+xpress") != std::string::npos;
}

static bool IsSxXmlaResponse(const HttpResponse &response) {
  auto content_type = StringUtil::Lower(response.GetHeader("Content-Type"));
  return content_type.find("application/sx") != std::string::npos &&
         content_type.find("application/sx+xpress") == std::string::npos;
}

static bool IsSxXpressXmlaResponse(const HttpResponse &response) {
  auto content_type = StringUtil::Lower(response.GetHeader("Content-Type"));
  return content_type.find("application/sx+xpress") != std::string::npos;
}

static idx_t SkipSxDfPreamble(const std::string &payload, idx_t start = 0) {
  if (start >= payload.size() || static_cast<uint8_t>(payload[start]) != 0xDF) {
    return 0;
  }
  idx_t offset = start + 1;
  for (uint32_t shift = 0; shift <= 28; shift += 7) {
    if (offset >= payload.size()) {
      return 0;
    }
    auto byte = static_cast<uint8_t>(payload[offset++]);
    if ((byte & 0x80) == 0) {
      return offset - start;
    }
  }
  return 0;
}

static idx_t BinXmlPayloadOffset(const std::string &payload) {
  idx_t offset = 0;
  while (offset < payload.size() &&
         static_cast<uint8_t>(payload[offset]) == 0xDF) {
    auto preamble_size = SkipSxDfPreamble(payload, offset);
    if (preamble_size > 0) {
      offset += preamble_size;
      continue;
    }
    // Some payloads include a bare 0xDF marker before actual payload bytes.
    offset++;
  }
  return offset;
}

static idx_t SkipOptionalSsasFramingMarker(const std::string &payload,
                                           idx_t start) {
  if (start >= payload.size() || static_cast<uint8_t>(payload[start]) != 0xB0) {
    return start;
  }
  idx_t offset = start + 1;
  if (offset < payload.size() &&
      (static_cast<uint8_t>(payload[offset]) == 0x01 ||
       static_cast<uint8_t>(payload[offset]) == 0x04)) {
    offset++;
  }
  return offset;
}

static std::vector<idx_t>
BuildNormalizedPayloadCandidates(const std::string &payload) {
  std::vector<idx_t> candidates;
  candidates.push_back(0);

  auto df_offset = BinXmlPayloadOffset(payload);
  if (df_offset < payload.size()) {
    candidates.push_back(df_offset);
  }

  const auto initial_count = candidates.size();
  for (idx_t i = 0; i < initial_count; i++) {
    auto framed_offset = SkipOptionalSsasFramingMarker(payload, candidates[i]);
    if (framed_offset < payload.size()) {
      candidates.push_back(framed_offset);
    }
  }

  std::sort(candidates.begin(), candidates.end());
  candidates.erase(std::unique(candidates.begin(), candidates.end()),
                   candidates.end());
  return candidates;
}

static bool TryParseSsasRowsFast(
    const std::string &payload, const std::vector<XmlaColumn> &known_columns,
    const std::function<bool(const std::vector<Value> &row)> &on_row,
    const std::function<bool()> &should_stop) {
  auto candidates = BuildNormalizedPayloadCandidates(payload);
  for (auto offset : candidates) {
    auto candidate_size = payload.size() - offset;
    if (candidate_size == 0) {
      continue;
    }
    auto candidate_ptr = const_data_ptr_cast(payload.data() + offset);
    SsasFastRowParser parser(candidate_ptr, candidate_size, known_columns,
                             on_row, should_stop);
    try {
      parser.ParseDocument();
      return true;
    } catch (const Exception &) {
      if (parser.ProducedRows() > 0) {
        throw;
      }
      continue;
    }
  }
  return false;
}

static bool IsRecoverableEarlyFramingError(const Exception &ex,
                                           idx_t candidate_offset) {
  if (candidate_offset >= 8) {
    return false;
  }
  auto message = StringUtil::Lower(ex.what());
  auto offset_pos = message.find("offset ");
  if (offset_pos == std::string::npos) {
    return false;
  }
  offset_pos += 7;
  auto end_pos = offset_pos;
  while (end_pos < message.size() && message[end_pos] >= '0' &&
         message[end_pos] <= '9') {
    end_pos++;
  }
  if (end_pos == offset_pos) {
    return false;
  }
  idx_t parser_offset = 0;
  try {
    parser_offset = static_cast<idx_t>(
        std::stoull(message.substr(offset_pos, end_pos - offset_pos)));
  } catch (...) {
    return false;
  }
  if (parser_offset >= 8) {
    return false;
  }
  return message.find("unsupported token 0xdf at offset 0") !=
             std::string::npos ||
         message.find("unsupported token 0xfe at offset") !=
             std::string::npos ||
         message.find("encountered ssas record token") != std::string::npos ||
         message.find("ssas binary xml unsupported token") != std::string::npos;
}

static void ParseBinXmlResponse(const std::string &payload,
                                XmlaStreamParser &parser) {
  auto candidates = BuildNormalizedPayloadCandidates(payload);
  std::string last_error_message;
  bool have_last_error = false;

  for (auto offset : candidates) {
    auto candidate_size = payload.size() - offset;
    if (candidate_size == 0) {
      continue;
    }
    auto candidate_ptr = const_data_ptr_cast(payload.data() + offset);

    bool ssas_recoverable = false;
    try {
      SsasBinaryXmlParser ssas_binxml(candidate_ptr, candidate_size, parser);
      ssas_binxml.ParseDocument();
      return;
    } catch (const Exception &ex) {
      if (!IsRecoverableEarlyFramingError(ex, offset)) {
        throw;
      }
      ssas_recoverable = true;
      have_last_error = true;
      last_error_message = ex.what();
    }

    try {
      BinXmlParser binxml(candidate_ptr, candidate_size, parser);
      binxml.ParseDocument();
      return;
    } catch (const Exception &ex) {
      if (!IsRecoverableEarlyFramingError(ex, offset)) {
        throw;
      }
      have_last_error = true;
      last_error_message = ex.what();
      if (!ssas_recoverable) {
        continue;
      }
      // Try next normalized candidate only for early framing/token signatures.
      continue;
    }
  }

  if (have_last_error) {
    throw IOException("%s", last_error_message.c_str());
  }
  throw IOException("BINXML payload was empty after normalization");
}

static bool DecodeBufferedXmlaResponse(
    const HttpResponse &response, const std::string &buffered_response,
    XmlaStreamParser &parser, const char *operation_label,
    const std::vector<XmlaColumn> *known_columns = nullptr,
    const std::function<bool(const std::vector<Value> &row)> *on_row = nullptr,
    const std::function<bool()> *should_stop = nullptr) {
  auto stop_callback = should_stop ? *should_stop : std::function<bool()>();
  if (IsSxXpressXmlaResponse(response)) {
    auto decompress_start = std::chrono::steady_clock::now();
    auto decompressed = DecompressXpressLz77Framed(buffered_response);
    DebugTiming(
        (std::string("SX_XPRESS ") + operation_label + " decompress").c_str(),
        decompress_start);
    auto parse_start = std::chrono::steady_clock::now();
    if (EnableSsasFastRowParser() && known_columns && on_row &&
        TryParseSsasRowsFast(decompressed, *known_columns, *on_row,
                             stop_callback)) {
      DebugTiming(
          (std::string("SX_XPRESS ") + operation_label + " fast parse").c_str(),
          parse_start);
      return true;
    }
    ParseBinXmlResponse(decompressed, parser);
    DebugTiming(
        (std::string("SX_XPRESS ") + operation_label + " parse").c_str(),
        parse_start);
    return true;
  }
  if (IsSxXmlaResponse(response)) {
    auto parse_start = std::chrono::steady_clock::now();
    if (EnableSsasFastRowParser() && known_columns && on_row &&
        TryParseSsasRowsFast(buffered_response, *known_columns, *on_row,
                             stop_callback)) {
      DebugTiming(
          (std::string("SX ") + operation_label + " fast parse").c_str(),
          parse_start);
      return true;
    }
    ParseBinXmlResponse(buffered_response, parser);
    DebugTiming((std::string("SX ") + operation_label + " parse").c_str(),
                parse_start);
    return true;
  }
  if (IsXpressXmlaResponse(response)) {
    auto decompress_start = std::chrono::steady_clock::now();
    auto decompressed = DecompressXpressLz77Framed(buffered_response);
    DebugTiming(
        (std::string("XPRESS ") + operation_label + " decompress").c_str(),
        decompress_start);
    auto parse_start = std::chrono::steady_clock::now();
    parser.Feed(const_data_ptr_cast(decompressed.data()), decompressed.size());
    DebugTiming((std::string("XPRESS ") + operation_label + " parse").c_str(),
                parse_start);
    return true;
  }
  parser.Feed(const_data_ptr_cast(buffered_response.data()),
              buffered_response.size());
  return false;
}

static bool IsUnsupportedSsasTokenError(const Exception &ex) {
  auto message = StringUtil::Lower(ex.what());
  return message.find("ssas binary xml unsupported token") !=
             std::string::npos ||
         message.find("ssas fast row parser unsupported token") !=
             std::string::npos;
}

static void ValidateXmlaContentType(const HttpResponse &response,
                                    const std::string &operation,
                                    bool decoded_response) {
  if (response.HasRequestError() || response.status >= 400) {
    return;
  }
  if (decoded_response &&
      (IsXpressXmlaResponse(response) || IsSxXmlaResponse(response) ||
       IsSxXpressXmlaResponse(response))) {
    return;
  }
  if (IsPlainXmlaResponse(response)) {
    return;
  }
  throw IOException(
      "%s returned unsupported XMLA Content-Type \"%s\" "
      "(Content-Encoding \"%s\", %llu bytes in %llu chunks). "
      "Set PBI_SCANNER_XMLA_TRANSPORT=plain until this negotiated "
      "wire format has a decoder.",
      operation, response.GetHeader("Content-Type").c_str(),
      response.GetHeader("Content-Encoding").c_str(),
      static_cast<unsigned long long>(response.streamed_bytes),
      static_cast<unsigned long long>(response.streamed_chunks));
}

static std::string XmlaHttpErrorDetail(const HttpResponse &response,
                                       const XmlaStreamParser &parser) {
  if (!parser.Excerpt().empty()) {
    return parser.Excerpt();
  }
  if (!response.body.empty()) {
    return response.body;
  }
  return response.reason;
}

static bool LooksLikePausedCapacityError(const std::string &detail) {
  auto normalized = StringUtil::Lower(detail);
  return normalized.find("error in xmla in dedicated") != std::string::npos;
}

static void ValidateHttpResponse(const HttpResponse &response,
                                 const XmlaStreamParser &parser,
                                 const std::string &operation,
                                 bool allow_canceled_probe,
                                 bool decoded_response = false) {
  if (parser.HasFault()) {
    throw IOException("%s failed: %s", operation, parser.GetFaultMessage());
  }
  if (allow_canceled_probe && parser.StoppedEarly()) {
    return;
  }
  ValidateXmlaContentType(response, operation, decoded_response);
  if (response.HasRequestError()) {
    throw IOException("%s request failed: %s", operation,
                      response.request_error);
  }
  if (response.status >= 400) {
    auto detail = XmlaHttpErrorDetail(response, parser);
    if (response.status == 500 && LooksLikePausedCapacityError(detail)) {
      throw IOException(
          "%s http %d: Power BI/Fabric capacity appears to be paused or "
          "unavailable. Resume the capacity that hosts this semantic model, "
          "then retry the query. Original service message: %s",
          operation, response.status, detail.c_str());
    }
    throw IOException("%s http %d: %s", operation, response.status,
                      detail.c_str());
  }
}

static std::string BuildXmlaExecuteEnvelopeForTransport(
    const std::string &catalog, const std::string &statement,
    const std::string &effective_user_name, XmlaTransportMode transport_mode,
    bool include_schema, bool begin_session = false,
    const std::string &session_id = std::string()) {
  std::string envelope;
  envelope.reserve(catalog.size() + statement.size() +
                   effective_user_name.size() + 640);
  envelope += "<?xml version=\"1.0\" encoding=\"utf-8\"?>";
  envelope += "<Envelope xmlns=\"http://schemas.xmlsoap.org/soap/envelope/\">";
  envelope += "<Header>";
  if (begin_session) {
    envelope +=
        "<BeginSession xmlns=\"urn:schemas-microsoft-com:xml-analysis\" "
        "mustUnderstand=\"1\"/>";
  } else if (!session_id.empty()) {
    envelope += "<Session xmlns=\"urn:schemas-microsoft-com:xml-analysis\" "
                "SessionId=\"";
    envelope += EscapeXML(session_id);
    envelope += "\"/>";
  }
  envelope += "<Version "
              "xmlns=\"http://schemas.microsoft.com/analysisservices/2003/"
              "engine/2\" Sequence=\"926\" />";
  AppendProtocolCapabilities(envelope, transport_mode);
  envelope += "</Header>";
  envelope +=
      "<Body><Execute xmlns=\"urn:schemas-microsoft-com:xml-analysis\">";
  envelope += "<Command><Statement>";
  envelope += EscapeXML(statement);
  envelope += "</Statement></Command>";
  envelope += "<Properties><PropertyList><Catalog>";
  envelope += EscapeXML(catalog);
  envelope += "</Catalog>";
  if (!Trimmed(effective_user_name).empty()) {
    envelope += "<EffectiveUserName>";
    envelope += EscapeXML(Trimmed(effective_user_name));
    envelope += "</EffectiveUserName>";
  }
  envelope += "<Format>Tabular</Format><Content>";
  envelope += include_schema ? "SchemaData" : "Data";
  envelope += "</Content></PropertyList></Properties>";
  envelope += "</Execute></Body></Envelope>";
  return envelope;
}

} // namespace

Value CoerceXmlValueForTesting(const std::string &raw_value,
                               XmlaCoercionKind coercion_kind) {
  return CoerceXmlValue(raw_value, coercion_kind);
}

std::string
EffectiveExecutionTransportForTesting(const std::string &statement) {
  (void)statement;
  return XmlaTransportName(ResolveXmlaTransportMode());
}

std::string BuildXmlaExecuteEnvelope(const std::string &catalog,
                                     const std::string &statement,
                                     const std::string &effective_user_name) {
  return BuildXmlaExecuteEnvelopeForTransport(
      catalog, statement, effective_user_name, ResolveXmlaTransportMode(),
      false);
}

XmlaParseTestResult
ParseXmlaChunksForTesting(const std::vector<std::string> &chunks,
                          bool stop_after_schema,
                          const std::vector<XmlaColumn> *known_columns) {
  XmlaParseTestResult result;
  XmlaStreamParser parser(
      stop_after_schema,
      [&](const std::vector<XmlaColumn> &columns) { result.columns = columns; },
      [&](const std::vector<Value> &row) {
        result.rows.push_back(row);
        return true;
      },
      known_columns);

  for (const auto &chunk : chunks) {
    if (!parser.Feed(const_data_ptr_cast(chunk.data()), chunk.size())) {
      break;
    }
  }
  parser.Finish();
  result.stopped_early = parser.StoppedEarly();
  if (result.columns.empty() && parser.HasSchema()) {
    result.columns = parser.Columns();
  }
  if (parser.HasFault()) {
    result.fault_message = parser.GetFaultMessage();
  }
  return result;
}

XmlaParseTestResult ParseBinXmlForTesting(const std::string &payload,
                                          bool stop_after_schema) {
  XmlaParseTestResult result;
  XmlaStreamParser parser(
      stop_after_schema,
      [&](const std::vector<XmlaColumn> &columns) { result.columns = columns; },
      [&](const std::vector<Value> &row) {
        result.rows.push_back(row);
        return true;
      });
  ParseBinXmlResponse(payload, parser);
  parser.Finish();
  result.stopped_early = parser.StoppedEarly();
  if (result.columns.empty() && parser.HasSchema()) {
    result.columns = parser.Columns();
  }
  if (parser.HasFault()) {
    result.fault_message = parser.GetFaultMessage();
  }
  return result;
}

XmlaParseTestResult ParseStreamingSxRowsForTesting(const std::string &payload,
                                                   idx_t chunk_size) {
  XmlaParseTestResult result;
  if (chunk_size == 0) {
    throw InvalidInputException("chunk_size must be greater than zero");
  }
  XmlaColumn column;
  column.name = "Rate";
  column.source_type = "xsd:double";
  column.duckdb_type = LogicalType::DOUBLE;
  column.coercion_kind = XmlaCoercionKind::DOUBLE;
  result.columns.push_back(column);

  SsasFastRowParser parser(
      result.columns,
      [&](const std::vector<Value> &row) {
        result.rows.push_back(row);
        return true;
      },
      nullptr);
  for (idx_t offset = 0; offset < payload.size(); offset += chunk_size) {
    auto remaining = payload.size() - offset;
    auto current_size = MinValue<idx_t>(chunk_size, remaining);
    if (!parser.Feed(const_data_ptr_cast(payload.data() + offset),
                     current_size)) {
      break;
    }
  }
  parser.Finish();
  result.stopped_early = false;
  return result;
}

XmlaExecutor::XmlaExecutor(int64_t timeout_ms_p)
    : XmlaExecutor(timeout_ms_p, nullptr) {}

XmlaExecutor::XmlaExecutor(int64_t timeout_ms_p,
                           std::shared_ptr<HttpClient> shared_http)
    : timeout_ms(timeout_ms_p > 0 ? timeout_ms_p : 300000),
      http(shared_http ? std::move(shared_http)
                       : std::make_shared<HttpClient>(timeout_ms)) {}

std::vector<XmlaColumn> XmlaExecutor::ProbeSchema(const XmlaRequest &request) {
  auto transport_mode = ResolveXmlaTransportMode();
  auto schema_transport_mode = SchemaProbeTransportMode(transport_mode);
  auto use_sessions =
      !XmlaSessionPoolingDisabled() && !request.xmla_server.empty();

  for (int attempt = 0; attempt < 2; attempt++) {
    auto session_state = AcquireXmlaSession(request);
    bool begin_session = use_sessions && session_state.session_id.empty();
    auto envelope = BuildXmlaExecuteEnvelopeForTransport(
        request.catalog, request.statement, request.effective_user_name,
        schema_transport_mode, true, begin_session, session_state.session_id);
    std::vector<XmlaColumn> schema;
    std::string raw_excerpt;
    std::string stream_error;
    std::string discovered_session_id;
    std::string fault_message;
    bool stopped_early = false;
    bool decoded_response = false;

    enum class WireKind : uint8_t {
      UNKNOWN,
      PLAIN_XML,
      RAW_BINXML,
      XPRESS_WRAP
    };
    enum class InnerKind : uint8_t { UNKNOWN, TEXT_XML, BINXML };
    WireKind wire_kind = WireKind::UNKNOWN;
    InnerKind inner_kind = InnerKind::UNKNOWN;
    std::string probe_prefix;
    std::string inner_prefix;
    XpressLz77FrameStream xpress_stream;
    XmlaStreamParser xml_parser(
        true, [&](const std::vector<XmlaColumn> &cols) { schema = cols; },
        nullptr);
    MsBinXmlDirectParser binxml_parser(
        nullptr, [&](const std::vector<XmlaColumn> &cols) { schema = cols; },
        nullptr, nullptr, true);

    auto is_likely_plain_xml = [](const uint8_t *b, idx_t len) -> bool {
      idx_t pos = 0;
      if (len >= 3 && b[0] == 0xEF && b[1] == 0xBB && b[2] == 0xBF) {
        pos = 3;
      }
      while (pos < len && (b[pos] == ' ' || b[pos] == '\t' || b[pos] == '\r' ||
                           b[pos] == '\n')) {
        pos++;
      }
      if (pos + 1 >= len || b[pos] != '<') {
        return false;
      }
      unsigned char next = b[pos + 1];
      return next == '?' || next == '!' || next == '/' || next == '_' ||
             next == ':' || (next >= 'A' && next <= 'Z') ||
             (next >= 'a' && next <= 'z');
    };
    auto is_binxml_header = [](const uint8_t *b, idx_t len) -> bool {
      return len >= 3 && b[0] == 0xDF && b[1] == 0xFF &&
             (b[2] == 0x01 || b[2] == 0x02);
    };

    auto feed_inner = [&](const_data_ptr_t d, idx_t n) -> bool {
      if (n == 0) {
        return true;
      }
      if (inner_kind == InnerKind::UNKNOWN) {
        inner_prefix.append(reinterpret_cast<const char *>(d), n);
        if (inner_prefix.size() < 2) {
          return true;
        }
        auto *bytes = reinterpret_cast<const uint8_t *>(inner_prefix.data());
        if (bytes[0] == 0xDF && bytes[1] == 0xFF) {
          inner_kind = InnerKind::BINXML;
          auto ok = binxml_parser.Feed(const_data_ptr_cast(inner_prefix.data()),
                                       inner_prefix.size());
          inner_prefix.clear();
          return ok;
        }
        inner_kind = InnerKind::TEXT_XML;
        auto ok = xml_parser.Feed(const_data_ptr_cast(inner_prefix.data()),
                                  inner_prefix.size());
        inner_prefix.clear();
        return ok;
      }
      if (inner_kind == InnerKind::BINXML) {
        return binxml_parser.Feed(d, n);
      }
      return xml_parser.Feed(d, n);
    };

    auto response = http->PostStream(
        request.url,
        XmlaHeaders(request, schema_transport_mode, &session_state), envelope,
        "text/xml",
        [&](const_data_ptr_t data, idx_t data_length) {
          if (raw_excerpt.size() < 16384) {
            auto take =
                MinValue<idx_t>(16384 - raw_excerpt.size(), data_length);
            raw_excerpt.append(reinterpret_cast<const char *>(data), take);
          }
          if (!stream_error.empty()) {
            return false;
          }
          try {
            if (wire_kind == WireKind::UNKNOWN) {
              probe_prefix.append(reinterpret_cast<const char *>(data),
                                  data_length);
              if (probe_prefix.size() < 5) {
                return true;
              }
              auto *b = reinterpret_cast<const uint8_t *>(probe_prefix.data());
              if (is_likely_plain_xml(b, probe_prefix.size())) {
                wire_kind = WireKind::PLAIN_XML;
                auto ok =
                    xml_parser.Feed(const_data_ptr_cast(probe_prefix.data()),
                                    probe_prefix.size());
                probe_prefix.clear();
                return ok;
              }
              if (is_binxml_header(b, probe_prefix.size())) {
                wire_kind = WireKind::RAW_BINXML;
                decoded_response = true;
                auto ok =
                    binxml_parser.Feed(const_data_ptr_cast(probe_prefix.data()),
                                       probe_prefix.size());
                probe_prefix.clear();
                return ok;
              }
              if (schema_transport_mode == XmlaTransportMode::XPRESS ||
                  schema_transport_mode == XmlaTransportMode::SX_XPRESS) {
                wire_kind = WireKind::XPRESS_WRAP;
                decoded_response = true;
                auto ok =
                    xpress_stream.Feed(const_data_ptr_cast(probe_prefix.data()),
                                       probe_prefix.size(), feed_inner);
                probe_prefix.clear();
                return ok;
              }
              wire_kind = WireKind::PLAIN_XML;
              auto ok =
                  xml_parser.Feed(const_data_ptr_cast(probe_prefix.data()),
                                  probe_prefix.size());
              probe_prefix.clear();
              return ok;
            }
            if (wire_kind == WireKind::XPRESS_WRAP) {
              return xpress_stream.Feed(data, data_length, feed_inner);
            }
            if (wire_kind == WireKind::RAW_BINXML) {
              return binxml_parser.Feed(data, data_length);
            }
            return xml_parser.Feed(data, data_length);
          } catch (const Exception &ex) {
            stream_error = ex.what();
            return false;
          } catch (const std::exception &ex) {
            stream_error = ex.what();
            return false;
          }
        },
        false);

    if (stream_error.empty() && !probe_prefix.empty()) {
      try {
        xml_parser.Feed(const_data_ptr_cast(probe_prefix.data()),
                        probe_prefix.size());
      } catch (const std::exception &ex) {
        stream_error = ex.what();
      }
      probe_prefix.clear();
    }
    if (stream_error.empty() && !inner_prefix.empty()) {
      try {
        inner_kind = InnerKind::TEXT_XML;
        xml_parser.Feed(const_data_ptr_cast(inner_prefix.data()),
                        inner_prefix.size());
      } catch (const std::exception &ex) {
        stream_error = ex.what();
      }
      inner_prefix.clear();
    }

    if (stream_error.empty() && response.status >= 200 &&
        response.status < 300) {
      bool parser_stopped_early =
          binxml_parser.StoppedEarly() || xml_parser.StoppedEarly();
      try {
        if (wire_kind == WireKind::XPRESS_WRAP && !parser_stopped_early &&
            !response.HasRequestError()) {
          xpress_stream.Finish();
        }
        if (wire_kind == WireKind::RAW_BINXML ||
            inner_kind == InnerKind::BINXML) {
          binxml_parser.Finish();
        } else {
          xml_parser.Finish();
        }
      } catch (const Exception &ex) {
        if (!parser_stopped_early || schema.empty()) {
          stream_error = ex.what();
        }
      } catch (const std::exception &ex) {
        if (!parser_stopped_early || schema.empty()) {
          stream_error = ex.what();
        }
      }
    }

    if (wire_kind == WireKind::RAW_BINXML || inner_kind == InnerKind::BINXML) {
      discovered_session_id = binxml_parser.SessionId();
      if (binxml_parser.HasFault()) {
        fault_message = binxml_parser.GetFaultMessage();
      }
      stopped_early = binxml_parser.StoppedEarly();
      if (schema.empty() && binxml_parser.HasSchema()) {
        schema = binxml_parser.Columns();
      }
    } else {
      discovered_session_id = xml_parser.SessionId();
      if (xml_parser.HasFault()) {
        fault_message = xml_parser.GetFaultMessage();
      }
      stopped_early = xml_parser.StoppedEarly();
      if (schema.empty() && xml_parser.HasSchema()) {
        schema = xml_parser.Columns();
      }
    }

    if (!fault_message.empty() && !begin_session &&
        !session_state.session_id.empty() && attempt == 0 &&
        IsSessionInvalidFault(fault_message)) {
      ReleaseXmlaSession(request, std::move(session_state), false);
      continue;
    }
    UpdateSessionFromResponse(response, discovered_session_id, session_state);
    bool session_ok = fault_message.empty() && stream_error.empty() &&
                      response.status >= 200 && response.status < 300 &&
                      (!response.HasRequestError() || stopped_early);
    ReleaseXmlaSession(request, std::move(session_state), session_ok);

    if (!fault_message.empty()) {
      throw IOException("XMLA schema probe failed: %s", fault_message.c_str());
    }
    if (response.status >= 400) {
      auto detail =
          !raw_excerpt.empty()
              ? raw_excerpt
              : (!response.body.empty() ? response.body : response.reason);
      if (response.status == 500 && LooksLikePausedCapacityError(detail)) {
        throw IOException(
            "XMLA schema probe http %d: Power BI/Fabric capacity appears to be "
            "paused or unavailable. Resume the capacity that hosts this "
            "semantic model, then retry the query. Original service message: "
            "%s",
            response.status, detail.c_str());
      }
      throw IOException("XMLA schema probe http %d: %s", response.status,
                        detail.c_str());
    }
    if (!stopped_early) {
      if (!stream_error.empty()) {
        throw IOException("%s", stream_error.c_str());
      }
      ValidateXmlaContentType(response, "XMLA schema probe", decoded_response);
      if (response.HasRequestError()) {
        throw IOException("XMLA schema probe request failed: %s",
                          response.request_error.c_str());
      }
    }
    if (schema.empty()) {
      throw IOException("XMLA schema probe did not discover any columns");
    }
    return schema;
  }
  throw IOException("XMLA schema probe did not discover any columns");
}

void XmlaExecutor::ExecuteStreamingDirect(
    const XmlaRequest &request, const std::vector<XmlaColumn> *known_columns,
    bool include_schema,
    const std::function<void(const std::vector<XmlaColumn> &columns)>
        &on_schema,
    const std::function<bool(unique_ptr<DataChunk> chunk)> &on_chunk,
    const std::function<bool()> &should_stop) {
  auto transport_mode = ResolveXmlaTransportMode();
  auto use_sessions =
      !XmlaSessionPoolingDisabled() && !request.xmla_server.empty();

  // If streaming SX parser was explicitly disabled via env var and we have
  // known columns, delegate to legacy ExecuteStreaming -> DataChunk adapter.
  if (!EnableStreamingSxParser() && known_columns && !include_schema) {
    vector<LogicalType> types;
    types.reserve(known_columns->size());
    for (const auto &c : *known_columns) {
      types.push_back(c.duckdb_type);
    }
    auto make_chunk = [&]() {
      auto c = make_uniq<DataChunk>();
      c->Initialize(Allocator::DefaultAllocator(), types, STANDARD_VECTOR_SIZE);
      return c;
    };
    auto cur = make_chunk();
    idx_t cur_rows = 0;
    ExecuteStreaming(
        request, known_columns, on_schema,
        [&](const std::vector<Value> &row) {
          if (cur_rows >= STANDARD_VECTOR_SIZE) {
            cur->SetChildCardinality(cur_rows);
            cur_rows = 0;
            if (!on_chunk(std::move(cur))) {
              return false;
            }
            cur = make_chunk();
          }
          for (idx_t i = 0; i < row.size(); i++) {
            auto &vec = cur->data[i];
            if (!TrySetFlatVectorValue(vec, cur_rows, row[i], types[i])) {
              vec.SetValue(cur_rows, row[i]);
            }
          }
          cur_rows++;
          return true;
        },
        should_stop);
    if (cur_rows > 0) {
      cur->SetChildCardinality(cur_rows);
      on_chunk(std::move(cur));
    }
    return;
  }

  for (int attempt = 0; attempt < 2; attempt++) {
    auto session_state = AcquireXmlaSession(request);
    bool begin_session = use_sessions && session_state.session_id.empty();
    auto envelope = BuildXmlaExecuteEnvelopeForTransport(
        request.catalog, request.statement, request.effective_user_name,
        transport_mode, include_schema, begin_session,
        session_state.session_id);

    auto start_time = std::chrono::steady_clock::now();
    std::string raw_excerpt;
    std::string stream_error;
    bool emitted_any_chunk = false;
    bool decoded_response = false;
    idx_t total_decompressed_bytes = 0;

    auto tracked_on_chunk = [&](unique_ptr<DataChunk> chunk) -> bool {
      emitted_any_chunk = true;
      return on_chunk ? on_chunk(std::move(chunk)) : true;
    };

    // Fallback XML -> DataChunk adapter (used for plain, xpress, or plain SOAP
    // faults returned on sx_xpress).
    vector<LogicalType> xml_col_types;
    unique_ptr<DataChunk> xml_cur_chunk;
    idx_t xml_cur_rows = 0;
    auto init_xml_types = [&](const std::vector<XmlaColumn> &cols) {
      xml_col_types.clear();
      xml_col_types.reserve(cols.size());
      for (const auto &c : cols) {
        xml_col_types.push_back(c.duckdb_type);
      }
    };
    if (known_columns) {
      init_xml_types(*known_columns);
    }
    auto flush_xml_chunk = [&]() -> bool {
      if (!xml_cur_chunk || xml_cur_rows == 0) {
        return true;
      }
      xml_cur_chunk->SetChildCardinality(xml_cur_rows);
      auto to_send = std::move(xml_cur_chunk);
      xml_cur_rows = 0;
      return tracked_on_chunk(std::move(to_send));
    };

    XmlaStreamParser xml_parser(
        false,
        [&](const std::vector<XmlaColumn> &cols) {
          init_xml_types(cols);
          if (on_schema) {
            on_schema(cols);
          }
        },
        [&](const std::vector<Value> &row) -> bool {
          if (should_stop && should_stop()) {
            return false;
          }
          if (!xml_cur_chunk) {
            xml_cur_chunk = make_uniq<DataChunk>();
            xml_cur_chunk->Initialize(Allocator::DefaultAllocator(),
                                      xml_col_types, STANDARD_VECTOR_SIZE);
            xml_cur_rows = 0;
          }
          if (row.size() != xml_col_types.size()) {
            throw IOException(
                "XMLA row column count (%llu) does not match "
                "bound schema (%llu)",
                static_cast<unsigned long long>(row.size()),
                static_cast<unsigned long long>(xml_col_types.size()));
          }
          for (idx_t i = 0; i < row.size(); i++) {
            auto &vec = xml_cur_chunk->data[i];
            if (!TrySetFlatVectorValue(vec, xml_cur_rows, row[i],
                                       xml_col_types[i])) {
              vec.SetValue(xml_cur_rows, row[i]);
            }
          }
          xml_cur_rows++;
          if (xml_cur_rows >= STANDARD_VECTOR_SIZE) {
            return flush_xml_chunk();
          }
          return true;
        },
        known_columns);

    MsBinXmlDirectParser binxml_parser(known_columns, on_schema,
                                       tracked_on_chunk, should_stop, false);

    enum class WireKind : uint8_t {
      UNKNOWN,
      PLAIN_XML,
      RAW_BINXML,
      XPRESS_WRAP
    };
    enum class InnerKind : uint8_t { UNKNOWN, TEXT_XML, BINXML };
    WireKind wire_kind = WireKind::UNKNOWN;
    InnerKind inner_kind = InnerKind::UNKNOWN;
    std::string prefix_buf;
    std::string inner_prefix;
    XpressLz77FrameStream xpress_stream;

    auto is_likely_plain_xml = [](const uint8_t *b, idx_t len) -> bool {
      idx_t pos = 0;
      if (len >= 3 && b[0] == 0xEF && b[1] == 0xBB && b[2] == 0xBF) {
        pos = 3;
      }
      while (pos < len && (b[pos] == ' ' || b[pos] == '\t' || b[pos] == '\r' ||
                           b[pos] == '\n')) {
        pos++;
      }
      if (pos + 1 >= len || b[pos] != '<') {
        return false;
      }
      unsigned char next = b[pos + 1];
      return next == '?' || next == '!' || next == '/' || next == '_' ||
             next == ':' || (next >= 'A' && next <= 'Z') ||
             (next >= 'a' && next <= 'z');
    };
    auto is_binxml_header = [](const uint8_t *b, idx_t len) -> bool {
      return len >= 3 && b[0] == 0xDF && b[1] == 0xFF &&
             (b[2] == 0x01 || b[2] == 0x02);
    };

    auto feed_inner = [&](const_data_ptr_t d, idx_t n) -> bool {
      if (n == 0) {
        return true;
      }
      total_decompressed_bytes += n;
      if (inner_kind == InnerKind::UNKNOWN) {
        inner_prefix.append(reinterpret_cast<const char *>(d), n);
        if (inner_prefix.size() < 2) {
          return true;
        }
        auto *bytes = reinterpret_cast<const uint8_t *>(inner_prefix.data());
        if (bytes[0] == 0xDF && bytes[1] == 0xFF) {
          inner_kind = InnerKind::BINXML;
          auto ok = binxml_parser.Feed(const_data_ptr_cast(inner_prefix.data()),
                                       inner_prefix.size());
          inner_prefix.clear();
          return ok;
        }
        inner_kind = InnerKind::TEXT_XML;
        auto ok = xml_parser.Feed(const_data_ptr_cast(inner_prefix.data()),
                                  inner_prefix.size());
        inner_prefix.clear();
        return ok;
      }
      if (inner_kind == InnerKind::BINXML) {
        return binxml_parser.Feed(d, n);
      }
      return xml_parser.Feed(d, n);
    };

    auto response = http->PostStream(
        request.url, XmlaHeaders(request, transport_mode, &session_state),
        envelope, "text/xml",
        [&](const_data_ptr_t data, idx_t data_length) -> bool {
          if (should_stop && should_stop()) {
            return false;
          }
          if (raw_excerpt.size() < 16384) {
            auto take =
                MinValue<idx_t>(16384 - raw_excerpt.size(), data_length);
            raw_excerpt.append(reinterpret_cast<const char *>(data), take);
          }
          if (!stream_error.empty()) {
            return false;
          }
          try {
            if (wire_kind == WireKind::UNKNOWN) {
              prefix_buf.append(reinterpret_cast<const char *>(data),
                                data_length);
              if (prefix_buf.size() < 5) {
                return true;
              }
              auto *b = reinterpret_cast<const uint8_t *>(prefix_buf.data());
              if (is_likely_plain_xml(b, prefix_buf.size())) {
                wire_kind = WireKind::PLAIN_XML;
                auto ok = xml_parser.Feed(
                    const_data_ptr_cast(prefix_buf.data()), prefix_buf.size());
                prefix_buf.clear();
                return ok;
              }
              if (is_binxml_header(b, prefix_buf.size())) {
                wire_kind = WireKind::RAW_BINXML;
                decoded_response = true;
                auto ok = binxml_parser.Feed(
                    const_data_ptr_cast(prefix_buf.data()), prefix_buf.size());
                prefix_buf.clear();
                return ok;
              }
              if (transport_mode == XmlaTransportMode::XPRESS ||
                  transport_mode == XmlaTransportMode::SX_XPRESS) {
                wire_kind = WireKind::XPRESS_WRAP;
                decoded_response = true;
                auto ok =
                    xpress_stream.Feed(const_data_ptr_cast(prefix_buf.data()),
                                       prefix_buf.size(), feed_inner);
                prefix_buf.clear();
                return ok;
              }
              wire_kind = WireKind::PLAIN_XML;
              auto ok = xml_parser.Feed(const_data_ptr_cast(prefix_buf.data()),
                                        prefix_buf.size());
              prefix_buf.clear();
              return ok;
            }
            if (wire_kind == WireKind::XPRESS_WRAP) {
              return xpress_stream.Feed(data, data_length, feed_inner);
            }
            if (wire_kind == WireKind::RAW_BINXML) {
              return binxml_parser.Feed(data, data_length);
            }
            return xml_parser.Feed(data, data_length);
          } catch (const Exception &ex) {
            stream_error = ex.what();
            return false;
          } catch (const std::exception &ex) {
            stream_error = ex.what();
            return false;
          }
        },
        false);

    if (should_stop && should_stop()) {
      ReleaseXmlaSession(request, std::move(session_state), false);
      return;
    }

    if (stream_error.empty() && !prefix_buf.empty()) {
      try {
        xml_parser.Feed(const_data_ptr_cast(prefix_buf.data()),
                        prefix_buf.size());
      } catch (const std::exception &ex) {
        stream_error = ex.what();
      }
      prefix_buf.clear();
    }
    if (stream_error.empty() && !inner_prefix.empty()) {
      try {
        inner_kind = InnerKind::TEXT_XML;
        xml_parser.Feed(const_data_ptr_cast(inner_prefix.data()),
                        inner_prefix.size());
      } catch (const std::exception &ex) {
        stream_error = ex.what();
      }
      inner_prefix.clear();
    }

    bool used_binxml =
        (wire_kind == WireKind::RAW_BINXML || inner_kind == InnerKind::BINXML);
    if (stream_error.empty() && !response.HasRequestError() &&
        response.status >= 200 && response.status < 300) {
      try {
        if (wire_kind == WireKind::XPRESS_WRAP) {
          xpress_stream.Finish();
        }
        if (used_binxml) {
          binxml_parser.Finish();
        } else {
          xml_parser.Finish();
          flush_xml_chunk();
        }
      } catch (const Exception &ex) {
        stream_error = ex.what();
      } catch (const std::exception &ex) {
        stream_error = ex.what();
      }
    }

    std::string discovered_session_id =
        used_binxml ? binxml_parser.SessionId() : xml_parser.SessionId();
    std::string fault_message;
    if (used_binxml && binxml_parser.HasFault()) {
      fault_message = binxml_parser.GetFaultMessage();
    } else if (!used_binxml && xml_parser.HasFault()) {
      fault_message = xml_parser.GetFaultMessage();
    }

    if (!fault_message.empty() && !emitted_any_chunk && !begin_session &&
        !session_state.session_id.empty() && attempt == 0 &&
        IsSessionInvalidFault(fault_message)) {
      ReleaseXmlaSession(request, std::move(session_state), false);
      continue;
    }

    UpdateSessionFromResponse(response, discovered_session_id, session_state);
    bool session_ok = fault_message.empty() && stream_error.empty() &&
                      !response.HasRequestError() && response.status >= 200 &&
                      response.status < 300;
    ReleaseXmlaSession(request, std::move(session_state), session_ok);

    if (!fault_message.empty()) {
      throw IOException("XMLA execution failed: %s", fault_message.c_str());
    }
    if (response.status >= 400) {
      auto detail =
          !raw_excerpt.empty()
              ? raw_excerpt
              : (!response.body.empty() ? response.body : response.reason);
      if (response.status == 500 && LooksLikePausedCapacityError(detail)) {
        throw IOException(
            "XMLA execution http %d: Power BI/Fabric capacity appears to be "
            "paused or unavailable. Resume the capacity that hosts this "
            "semantic model, then retry the query. Original service message: "
            "%s",
            response.status, detail.c_str());
      }
      throw IOException("XMLA execution http %d: %s", response.status,
                        detail.c_str());
    }
    if (!stream_error.empty()) {
      throw IOException("%s", stream_error.c_str());
    }
    ValidateXmlaContentType(response, "XMLA execution", decoded_response);
    if (response.HasRequestError()) {
      throw IOException("XMLA execution request failed: %s",
                        response.request_error.c_str());
    }
    if (DebugTimingsEnabled() && used_binxml) {
      DebugTiming("SX_XPRESS direct streaming total", start_time);
      std::fprintf(
          stderr,
          "[pbi_scanner] SX direct streaming: %llu rows, %llu chunks "
          "(decompressed %llu bytes)\n",
          static_cast<unsigned long long>(binxml_parser.ProducedRows()),
          static_cast<unsigned long long>(binxml_parser.PublishedChunks()),
          static_cast<unsigned long long>(total_decompressed_bytes));
    }
    return;
  }
}

void XmlaExecutor::ExecuteStreaming(
    const XmlaRequest &request, const std::vector<XmlaColumn> *known_columns,
    const std::function<void(const std::vector<XmlaColumn> &columns)>
        &on_schema,
    const std::function<bool(const std::vector<Value> &row)> &on_row,
    const std::function<bool()> &should_stop) {
  auto transport_mode = ResolveXmlaTransportMode();
  auto use_sessions =
      !XmlaSessionPoolingDisabled() && !request.xmla_server.empty();

  for (int attempt = 0; attempt < 2; attempt++) {
    auto session_state = AcquireXmlaSession(request);
    bool begin_session = use_sessions && session_state.session_id.empty();
    auto envelope = BuildXmlaExecuteEnvelopeForTransport(
        request.catalog, request.statement, request.effective_user_name,
        transport_mode, false, begin_session, session_state.session_id);
    auto streaming_sx_response =
        PbiSupportsSxStreamingExecution() && EnableStreamingSxParser() &&
        EnableSsasFastRowParser() && known_columns &&
        (transport_mode == XmlaTransportMode::SX ||
         transport_mode == XmlaTransportMode::SX_XPRESS);
    auto buffer_response =
        transport_mode != XmlaTransportMode::PLAIN && !streaming_sx_response;
    std::string buffered_response;
    bool emitted_any_row = false;
    auto tracked_on_row = [&](const std::vector<Value> &row) {
      emitted_any_row = true;
      return on_row ? on_row(row) : true;
    };
    XmlaStreamParser parser(false, on_schema, tracked_on_row, known_columns);
#if PBI_SUPPORTS_BACKGROUND_THREADS
    unique_ptr<SsasFastRowParser> streaming_parser;
    std::mutex stream_lock;
    std::condition_variable stream_cv;
    std::deque<std::string> stream_blocks;
    std::thread stream_parser_thread;
    std::string stream_error;
    bool stream_done = false;
    bool stream_plain_xml_fallback = false;
    std::string stream_prefix;
    static constexpr idx_t MAX_STREAM_BLOCKS = 64;
    struct StreamThreadGuard {
      std::mutex &lock;
      std::condition_variable &cv;
      bool &done;
      std::thread &worker;
      void Join() {
        {
          std::lock_guard<std::mutex> guard(lock);
          done = true;
        }
        cv.notify_all();
        if (worker.joinable()) {
          worker.join();
        }
      }
      ~StreamThreadGuard() { Join(); }
    } stream_thread_guard{stream_lock, stream_cv, stream_done,
                          stream_parser_thread};
    if (streaming_sx_response) {
      streaming_parser = make_uniq<SsasFastRowParser>(
          *known_columns, tracked_on_row, should_stop);
      stream_parser_thread = std::thread([&]() {
        try {
          while (true) {
            std::string block;
            {
              std::unique_lock<std::mutex> guard(stream_lock);
              stream_cv.wait(guard, [&]() {
                return stream_done || !stream_blocks.empty() ||
                       (should_stop && should_stop());
              });
              if ((should_stop && should_stop()) ||
                  (!stream_error.empty() && stream_blocks.empty())) {
                return;
              }
              if (stream_blocks.empty()) {
                break;
              }
              block = std::move(stream_blocks.front());
              stream_blocks.pop_front();
            }
            stream_cv.notify_all();
            if (!streaming_parser->Feed(const_data_ptr_cast(block.data()),
                                        block.size())) {
              return;
            }
          }
          streaming_parser->Finish();
        } catch (const Exception &ex) {
          std::lock_guard<std::mutex> guard(stream_lock);
          stream_error = ex.what();
        } catch (const std::exception &ex) {
          std::lock_guard<std::mutex> guard(stream_lock);
          stream_error = ex.what();
        }
        stream_cv.notify_all();
      });
    }
    XpressLz77FrameStream xpress_stream;
    auto push_stream_block = [&](const_data_ptr_t data, idx_t data_length) {
      if (data_length == 0) {
        return true;
      }
      std::string block(reinterpret_cast<const char *>(data), data_length);
      std::unique_lock<std::mutex> guard(stream_lock);
      stream_cv.wait(guard, [&]() {
        return stream_blocks.size() < MAX_STREAM_BLOCKS ||
               !stream_error.empty() || (should_stop && should_stop());
      });
      if (!stream_error.empty() || (should_stop && should_stop())) {
        return false;
      }
      stream_blocks.push_back(std::move(block));
      guard.unlock();
      stream_cv.notify_all();
      return true;
    };
#endif
    auto response = http->PostStream(
        request.url, XmlaHeaders(request, transport_mode, &session_state),
        envelope, "text/xml",
        [&](const_data_ptr_t data, idx_t data_length) -> bool {
          if (should_stop && should_stop()) {
            return false;
          }
#if PBI_SUPPORTS_BACKGROUND_THREADS
          if (streaming_sx_response) {
            try {
              if (stream_plain_xml_fallback) {
                return parser.Feed(data, data_length);
              }
              if (stream_prefix.size() < 5 &&
                  xpress_stream.DecompressedBytes() == 0 &&
                  xpress_stream.BufferedBytes() == 0) {
                stream_prefix.append(reinterpret_cast<const char *>(data),
                                     data_length);
                if (stream_prefix.size() < 5) {
                  return true;
                }
                auto *b =
                    reinterpret_cast<const uint8_t *>(stream_prefix.data());
                idx_t p = 0;
                if (stream_prefix.size() >= 3 && b[0] == 0xEF && b[1] == 0xBB &&
                    b[2] == 0xBF) {
                  p = 3;
                }
                while (p < stream_prefix.size() &&
                       (b[p] == ' ' || b[p] == '\t' || b[p] == '\r' ||
                        b[p] == '\n')) {
                  p++;
                }
                if (p + 1 < stream_prefix.size() && b[p] == '<' &&
                    (b[p + 1] == '?' || b[p + 1] == '!' || b[p + 1] == '/' ||
                     b[p + 1] == '_' || b[p + 1] == ':' ||
                     (b[p + 1] >= 'A' && b[p + 1] <= 'Z') ||
                     (b[p + 1] >= 'a' && b[p + 1] <= 'z'))) {
                  stream_plain_xml_fallback = true;
                  auto ok =
                      parser.Feed(const_data_ptr_cast(stream_prefix.data()),
                                  stream_prefix.size());
                  stream_prefix.clear();
                  return ok;
                }
                auto init_data = const_data_ptr_cast(stream_prefix.data());
                auto init_len = stream_prefix.size();
                bool ok = true;
                if (transport_mode == XmlaTransportMode::SX_XPRESS) {
                  ok = xpress_stream.Feed(
                      init_data, init_len,
                      [&](const_data_ptr_t decompressed_data,
                          idx_t decompressed_length) {
                        return push_stream_block(decompressed_data,
                                                 decompressed_length);
                      });
                } else {
                  ok = push_stream_block(init_data, init_len);
                }
                stream_prefix.clear();
                return ok;
              }
              if (transport_mode == XmlaTransportMode::SX_XPRESS) {
                return xpress_stream.Feed(
                    data, data_length,
                    [&](const_data_ptr_t decompressed_data,
                        idx_t decompressed_length) {
                      return push_stream_block(decompressed_data,
                                               decompressed_length);
                    });
              }
              return push_stream_block(data, data_length);
            } catch (const Exception &ex) {
              std::lock_guard<std::mutex> guard(stream_lock);
              if (stream_error.empty()) {
                stream_error = ex.what();
              }
              stream_cv.notify_all();
              return false;
            } catch (const std::exception &ex) {
              std::lock_guard<std::mutex> guard(stream_lock);
              if (stream_error.empty()) {
                stream_error = ex.what();
              }
              stream_cv.notify_all();
              return false;
            }
          }
#endif
          if (buffer_response) {
            buffered_response.append(reinterpret_cast<const char *>(data),
                                     data_length);
            return true;
          }
          return parser.Feed(data, data_length);
        },
        false);
    bool decoded_response = streaming_sx_response;
#if PBI_SUPPORTS_BACKGROUND_THREADS
    if (streaming_sx_response) {
      if (!stream_prefix.empty()) {
        stream_plain_xml_fallback = true;
        parser.Feed(const_data_ptr_cast(stream_prefix.data()),
                    stream_prefix.size());
        stream_prefix.clear();
      }
      if (stream_plain_xml_fallback) {
        decoded_response = false;
      } else if (!(should_stop && should_stop()) &&
                 !response.HasRequestError() &&
                 transport_mode == XmlaTransportMode::SX_XPRESS) {
        try {
          xpress_stream.Finish();
        } catch (const Exception &ex) {
          std::lock_guard<std::mutex> guard(stream_lock);
          if (stream_error.empty()) {
            stream_error = ex.what();
          }
        }
      }
      stream_thread_guard.Join();
      if (!stream_error.empty()) {
        ReleaseXmlaSession(request, std::move(session_state), false);
        throw IOException("%s", stream_error.c_str());
      }
      if (!stream_plain_xml_fallback && DebugTimingsEnabled()) {
        std::fprintf(
            stderr,
            "[pbi_scanner] SX streaming execution rows: %llu "
            "(decompressed %llu bytes, pending compressed %llu bytes)\n",
            static_cast<unsigned long long>(streaming_parser->ProducedRows()),
            static_cast<unsigned long long>(xpress_stream.DecompressedBytes()),
            static_cast<unsigned long long>(xpress_stream.BufferedBytes()));
      }
    }
#endif
    if (buffer_response && !(should_stop && should_stop())) {
      try {
        std::function<bool(const std::vector<Value> &row)> row_cb =
            tracked_on_row;
        decoded_response = DecodeBufferedXmlaResponse(
            response, buffered_response, parser, "execution", known_columns,
            &row_cb, &should_stop);
      } catch (const Exception &ex) {
        ReleaseXmlaSession(request, std::move(session_state), false);
        if ((transport_mode == XmlaTransportMode::SX ||
             transport_mode == XmlaTransportMode::SX_XPRESS) &&
            IsUnsupportedSsasTokenError(ex)) {
          throw IOException(
              "%s. Retry with PBI_SCANNER_XMLA_TRANSPORT=xpress for this query "
              "shape while sx_xpress Date token coverage is expanded.",
              ex.what());
        }
        throw;
      }
    }
    parser.Finish();
    if (should_stop && should_stop() && response.HasRequestError()) {
      ReleaseXmlaSession(request, std::move(session_state), false);
      return;
    }
    if (parser.HasFault() && !emitted_any_row && !begin_session &&
        !session_state.session_id.empty() && attempt == 0 &&
        IsSessionInvalidFault(parser.GetFaultMessage())) {
      ReleaseXmlaSession(request, std::move(session_state), false);
      continue;
    }
    UpdateSessionFromResponse(response, parser.SessionId(), session_state);
    bool session_ok = !(should_stop && should_stop()) && !parser.HasFault() &&
                      !response.HasRequestError() && response.status >= 200 &&
                      response.status < 300;
    ReleaseXmlaSession(request, std::move(session_state), session_ok);
    ValidateHttpResponse(response, parser, "XMLA execution", false,
                         decoded_response);
    return;
  }
}

void XmlaExecutor::Stop() { http->Stop(); }

} // namespace duckdb
