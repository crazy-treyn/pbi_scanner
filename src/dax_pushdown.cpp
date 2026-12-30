#include "dax_pushdown.hpp"

#include "dax_column_names.hpp"
#include "pbi_scanner_util.hpp"

#include "duckdb/common/constants.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

#include <cctype>
#include <cmath>
#include <cstdio>
#include <unordered_set>

namespace duckdb {

namespace {

static constexpr int64_t kMaxExactDaxInt = 9007199254740992LL; // 2^53

static bool IsDaxIdChar(char ch) {
  return std::isalnum(static_cast<unsigned char>(ch)) || ch == '_';
}

static bool KeywordMatchAt(const std::string &stmt, idx_t pos,
                           const std::string &kw) {
  if (pos + kw.size() > stmt.size()) {
    return false;
  }
  idx_t end = pos;
  for (char ch : kw) {
    if (end >= stmt.size()) {
      return false;
    }
    if (ch == ' ') {
      if (!std::isspace(static_cast<unsigned char>(stmt[end]))) {
        return false;
      }
      while (end < stmt.size() &&
             std::isspace(static_cast<unsigned char>(stmt[end]))) {
        end++;
      }
    } else if (std::toupper(static_cast<unsigned char>(stmt[end++])) != ch) {
      return false;
    }
  }
  if (pos > 0 && IsDaxIdChar(stmt[pos - 1])) {
    return false;
  }
  return end >= stmt.size() || !IsDaxIdChar(stmt[end]);
}

static idx_t FindDaxKeyword(const std::string &stmt, const std::string &kw,
                            idx_t start_pos, bool top_level_only) {
  bool in_single = false;
  bool in_double = false;
  bool in_bracket = false;
  idx_t paren_depth = 0;

  for (idx_t i = start_pos; i < stmt.size(); i++) {
    char ch = stmt[i];
    if (in_single) {
      if (ch == '\'' && i + 1 < stmt.size() && stmt[i + 1] == '\'') {
        i++;
      } else if (ch == '\'') {
        in_single = false;
      }
      continue;
    }
    if (in_double) {
      if (ch == '"' && i + 1 < stmt.size() && stmt[i + 1] == '"') {
        i++;
      } else if (ch == '"') {
        in_double = false;
      }
      continue;
    }
    if (in_bracket) {
      if (ch == ']' && i + 1 < stmt.size() && stmt[i + 1] == ']') {
        i++;
      } else if (ch == ']') {
        in_bracket = false;
      }
      continue;
    }
    if (ch == '\'') {
      in_single = true;
      continue;
    }
    if (ch == '"') {
      in_double = true;
      continue;
    }
    if (ch == '[') {
      in_bracket = true;
      continue;
    }
    if (ch == '/' && i + 1 < stmt.size() && stmt[i + 1] == '/') {
      while (i < stmt.size() && stmt[i] != '\n') {
        i++;
      }
      continue;
    }
    if (ch == '-' && i + 1 < stmt.size() && stmt[i + 1] == '-') {
      while (i < stmt.size() && stmt[i] != '\n') {
        i++;
      }
      continue;
    }
    if (ch == '/' && i + 1 < stmt.size() && stmt[i + 1] == '*') {
      i += 2;
      while (i + 1 < stmt.size() && !(stmt[i] == '*' && stmt[i + 1] == '/')) {
        i++;
      }
      if (i + 1 < stmt.size()) {
        i++;
      }
      continue;
    }
    if (ch == '(') {
      paren_depth++;
      continue;
    }
    if (ch == ')' && paren_depth > 0) {
      paren_depth--;
      continue;
    }
    if ((!top_level_only || paren_depth == 0) && KeywordMatchAt(stmt, i, kw)) {
      return i;
    }
  }
  return DConstants::INVALID_INDEX;
}

static std::string StripLeadingTrailingDaxComments(const std::string &expr) {
  // Scan outside quotes/brackets to drop leading/trailing comments and spaces.
  std::string out;
  out.reserve(expr.size());
  bool in_single = false;
  bool in_double = false;
  bool in_bracket = false;
  for (idx_t i = 0; i < expr.size(); i++) {
    char ch = expr[i];
    if (in_single) {
      out.push_back(ch);
      if (ch == '\'' && i + 1 < expr.size() && expr[i + 1] == '\'') {
        out.push_back(expr[++i]);
      } else if (ch == '\'') {
        in_single = false;
      }
      continue;
    }
    if (in_double) {
      out.push_back(ch);
      if (ch == '"' && i + 1 < expr.size() && expr[i + 1] == '"') {
        out.push_back(expr[++i]);
      } else if (ch == '"') {
        in_double = false;
      }
      continue;
    }
    if (in_bracket) {
      out.push_back(ch);
      if (ch == ']' && i + 1 < expr.size() && expr[i + 1] == ']') {
        out.push_back(expr[++i]);
      } else if (ch == ']') {
        in_bracket = false;
      }
      continue;
    }
    if (ch == '\'') {
      in_single = true;
      out.push_back(ch);
      continue;
    }
    if (ch == '"') {
      in_double = true;
      out.push_back(ch);
      continue;
    }
    if (ch == '[') {
      in_bracket = true;
      out.push_back(ch);
      continue;
    }
    if ((ch == '/' && i + 1 < expr.size() && expr[i + 1] == '/') ||
        (ch == '-' && i + 1 < expr.size() && expr[i + 1] == '-')) {
      while (i < expr.size() && expr[i] != '\n') {
        i++;
      }
      continue;
    }
    if (ch == '/' && i + 1 < expr.size() && expr[i + 1] == '*') {
      i += 2;
      while (i + 1 < expr.size() && !(expr[i] == '*' && expr[i + 1] == '/')) {
        i++;
      }
      if (i + 1 < expr.size()) {
        i++;
      }
      continue;
    }
    out.push_back(ch);
  }
  return Trimmed(out);
}

static bool TryExtractSimpleBaseTable(const std::string &expr,
                                      std::string &table_name_out) {
  auto t = StripLeadingTrailingDaxComments(expr);
  if (t.empty()) {
    return false;
  }
  if (t.size() >= 2 && t.front() == '\'' && t.back() == '\'') {
    std::string unescaped;
    unescaped.reserve(t.size() - 2);
    for (idx_t i = 1; i + 1 < t.size(); i++) {
      if (t[i] == '\'') {
        if (i + 2 < t.size() && t[i + 1] == '\'') {
          unescaped.push_back('\'');
          i++;
        } else {
          return false; // unescaped single quote in middle -> not single table
        }
      } else {
        unescaped.push_back(t[i]);
      }
    }
    if (unescaped.empty()) {
      return false;
    }
    table_name_out = std::move(unescaped);
    return true;
  }
  // Unquoted identifier: [A-Za-z_][A-Za-z0-9_]*
  if (!std::isalpha(static_cast<unsigned char>(t[0])) && t[0] != '_') {
    return false;
  }
  for (idx_t i = 1; i < t.size(); i++) {
    if (!IsDaxIdChar(t[i])) {
      return false;
    }
  }
  table_name_out = t;
  return true;
}

static std::string WrapWithNewlineIfComment(const std::string &expr) {
  if (expr.find("//") != std::string::npos ||
      expr.find("--") != std::string::npos) {
    return expr + "\n";
  }
  return expr;
}

static bool IsNumericLogicalType(const LogicalType &type) {
  switch (type.id()) {
  case LogicalTypeId::TINYINT:
  case LogicalTypeId::SMALLINT:
  case LogicalTypeId::INTEGER:
  case LogicalTypeId::BIGINT:
  case LogicalTypeId::UTINYINT:
  case LogicalTypeId::USMALLINT:
  case LogicalTypeId::UINTEGER:
  case LogicalTypeId::UBIGINT:
  case LogicalTypeId::FLOAT:
  case LogicalTypeId::DOUBLE:
  case LogicalTypeId::DECIMAL:
    return true;
  default:
    return false;
  }
}

static bool IsComparisonOp(ExpressionType t) {
  switch (t) {
  case ExpressionType::COMPARE_EQUAL:
  case ExpressionType::COMPARE_NOTEQUAL:
  case ExpressionType::COMPARE_LESSTHAN:
  case ExpressionType::COMPARE_LESSTHANOREQUALTO:
  case ExpressionType::COMPARE_GREATERTHAN:
  case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
    return true;
  default:
    return false;
  }
}

static ExpressionType FlipComparison(ExpressionType t) {
  switch (t) {
  case ExpressionType::COMPARE_LESSTHAN:
    return ExpressionType::COMPARE_GREATERTHAN;
  case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    return ExpressionType::COMPARE_GREATERTHANOREQUALTO;
  case ExpressionType::COMPARE_GREATERTHAN:
    return ExpressionType::COMPARE_LESSTHAN;
  case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
    return ExpressionType::COMPARE_LESSTHANOREQUALTO;
  default:
    return t;
  }
}

static const char *DaxComparisonOpStr(ExpressionType t) {
  switch (t) {
  case ExpressionType::COMPARE_EQUAL:
    return "=";
  case ExpressionType::COMPARE_NOTEQUAL:
    return "<>";
  case ExpressionType::COMPARE_LESSTHAN:
    return "<";
  case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    return "<=";
  case ExpressionType::COMPARE_GREATERTHAN:
    return ">";
  case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
    return ">=";
  default:
    return nullptr;
  }
}

static bool IsBoundRef(const Expression &expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_REF;
}

static bool TryGetConstantValue(const Expression &expr, Value &val_out) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    val_out = expr.Cast<BoundConstantExpression>().GetValue();
    return true;
  }
  return false;
}

} // namespace

std::string EscapeDaxTableName(const std::string &name) {
  std::string out;
  out.reserve(name.size() + 2);
  out.push_back('\'');
  for (char ch : name) {
    if (ch == '\'') {
      out.push_back('\'');
    }
    out.push_back(ch);
  }
  out.push_back('\'');
  return out;
}

std::string EscapeDaxColumnName(const std::string &name) {
  std::string out;
  out.reserve(name.size() + 2);
  out.push_back('[');
  for (char ch : name) {
    if (ch == ']') {
      out.push_back(']');
    }
    out.push_back(ch);
  }
  out.push_back(']');
  return out;
}

std::string EscapeDaxStringLiteral(const std::string &value) {
  std::string out;
  out.reserve(value.size() + 2);
  out.push_back('"');
  for (char ch : value) {
    if (ch == '"') {
      out.push_back('"');
    }
    out.push_back(ch);
  }
  out.push_back('"');
  return out;
}

bool TryFormatDaxLiteral(const Value &value, const LogicalType &col_type,
                         std::string &out_literal) {
  if (value.IsNull()) {
    return false;
  }
  auto vid = value.type().id();
  if (col_type.id() == LogicalTypeId::VARCHAR ||
      vid == LogicalTypeId::VARCHAR) {
    auto s = value.ToString();
    // Skip empty string because DAX "" / BLANK() semantics differ from SQL.
    if (s.empty()) {
      return false;
    }
    out_literal = EscapeDaxStringLiteral(s);
    return true;
  }
  if (vid == LogicalTypeId::BOOLEAN) {
    out_literal = value.GetValue<bool>() ? "TRUE()" : "FALSE()";
    return true;
  }
  if (vid == LogicalTypeId::TINYINT || vid == LogicalTypeId::SMALLINT ||
      vid == LogicalTypeId::INTEGER || vid == LogicalTypeId::BIGINT) {
    int64_t v = value.GetValue<int64_t>();
    if (v > kMaxExactDaxInt || v < -kMaxExactDaxInt) {
      return false;
    }
    out_literal = std::to_string(v);
    return true;
  }
  if (vid == LogicalTypeId::UTINYINT || vid == LogicalTypeId::USMALLINT ||
      vid == LogicalTypeId::UINTEGER || vid == LogicalTypeId::UBIGINT) {
    uint64_t v = value.GetValue<uint64_t>();
    if (v > static_cast<uint64_t>(kMaxExactDaxInt)) {
      return false;
    }
    out_literal = std::to_string(v);
    return true;
  }
  if (vid == LogicalTypeId::FLOAT || vid == LogicalTypeId::DOUBLE) {
    double v = value.GetValue<double>();
    if (!std::isfinite(v)) {
      return false;
    }
    char buf[48];
    std::snprintf(buf, sizeof(buf), "%.17g", v);
    out_literal = buf;
    return true;
  }
  if (vid == LogicalTypeId::DECIMAL) {
    // Reject high-precision DECIMAL values whose unscaled integer exceeds 2^53,
    // since DAX numeric literals parse as IEEE-754 double (~53 bits).
    auto width = DecimalType::GetWidth(value.type());
    auto phys = value.type().InternalType();
    if (width > 18 || phys == PhysicalType::INT128) {
      auto h = Hugeint::Cast<double>(value.GetValueUnsafe<hugeint_t>());
      if (!std::isfinite(h) ||
          std::abs(h) > static_cast<double>(kMaxExactDaxInt)) {
        return false;
      }
      hugeint_t raw = value.GetValueUnsafe<hugeint_t>();
      if (raw > hugeint_t(kMaxExactDaxInt) ||
          raw < hugeint_t(-kMaxExactDaxInt)) {
        return false;
      }
    } else if (phys == PhysicalType::INT64) {
      int64_t raw = value.GetValueUnsafe<int64_t>();
      if (raw > kMaxExactDaxInt || raw < -kMaxExactDaxInt) {
        return false;
      }
    }
    out_literal = value.ToString();
    return true;
  }
  if (vid == LogicalTypeId::DATE) {
    auto d = value.GetValue<date_t>();
    if (!d.IsFinite()) {
      return false;
    }
    int32_t y = 0, m = 0, day = 0;
    Date::Convert(d, y, m, day);
    char buf[48];
    std::snprintf(buf, sizeof(buf), "DATE(%d, %d, %d)", y, m, day);
    out_literal = buf;
    return true;
  }
  if (vid == LogicalTypeId::TIMESTAMP) {
    auto ts = value.GetValue<timestamp_t>();
    if (!ts.IsFinite()) {
      return false;
    }
    date_t d;
    dtime_t tm;
    Timestamp::Convert(ts, d, tm);
    int32_t y = 0, m = 0, day = 0, h = 0, min = 0, s = 0, micros = 0;
    Date::Convert(d, y, m, day);
    Time::Convert(tm, h, min, s, micros);
    if (micros != 0) {
      return false; // sub-second precision: skip exact literal
    }
    char buf[80];
    if (h == 0 && min == 0 && s == 0) {
      std::snprintf(buf, sizeof(buf), "DATE(%d, %d, %d)", y, m, day);
    } else {
      std::snprintf(buf, sizeof(buf), "(DATE(%d, %d, %d) + TIME(%d, %d, %d))",
                    y, m, day, h, min, s);
    }
    out_literal = buf;
    return true;
  }
  return false;
}

bool TryBuildDaxColumnRef(const std::string &raw_col_name,
                          const ParsedDaxStatement &parsed,
                          std::string &out_ref) {
  auto trimmed = Trimmed(raw_col_name);
  if (trimmed.empty()) {
    return false;
  }
  // Parse Table[Column] vs [Column] vs bare Column
  auto lbrack = trimmed.find('[');
  if (lbrack != std::string::npos && trimmed.back() == ']') {
    auto table_part = Trimmed(trimmed.substr(0, lbrack));
    auto raw_col_part = trimmed.substr(lbrack + 1, trimmed.size() - lbrack - 2);
    if (raw_col_part.empty()) {
      return false;
    }
    // Unescape DAX doubled closing brackets `]]` -> `]` once before
    // re-escaping so `[a]]b]` never becomes `[a]]]]b]`.
    std::string col_part;
    col_part.reserve(raw_col_part.size());
    for (idx_t i = 0; i < raw_col_part.size(); i++) {
      col_part.push_back(raw_col_part[i]);
      if (raw_col_part[i] == ']' && i + 1 < raw_col_part.size() &&
          raw_col_part[i + 1] == ']') {
        i++;
      }
    }
    if (!table_part.empty()) {
      // Strip optional surrounding single quotes on table_part before
      // re-escaping
      if (table_part.size() >= 2 && table_part.front() == '\'' &&
          table_part.back() == '\'') {
        std::string inner;
        TryExtractSimpleBaseTable(table_part, inner);
        if (!inner.empty()) {
          table_part = inner;
        }
      }
      out_ref = EscapeDaxTableName(table_part) + EscapeDaxColumnName(col_part);
      return true;
    }
    if (parsed.is_base_table && !parsed.base_table_name.empty()) {
      out_ref = EscapeDaxTableName(parsed.base_table_name) +
                EscapeDaxColumnName(col_part);
      return true;
    }
    out_ref = EscapeDaxColumnName(col_part);
    return true;
  }
  if (parsed.is_base_table && !parsed.base_table_name.empty()) {
    out_ref = EscapeDaxTableName(parsed.base_table_name) +
              EscapeDaxColumnName(trimmed);
    return true;
  }
  out_ref = EscapeDaxColumnName(trimmed);
  return true;
}

ParsedDaxStatement ParseSingleEvaluateDax(const std::string &dax_text) {
  ParsedDaxStatement res;
  auto eval_pos = FindDaxKeyword(dax_text, "EVALUATE", 0, false);
  if (eval_pos == DConstants::INVALID_INDEX) {
    return res;
  }
  auto expr_start = eval_pos + std::string("EVALUATE").size();
  auto second_eval = FindDaxKeyword(dax_text, "EVALUATE", expr_start, false);
  if (second_eval != DConstants::INVALID_INDEX) {
    return res;
  }
  auto start_at = FindDaxKeyword(dax_text, "START AT", expr_start, true);
  if (start_at != DConstants::INVALID_INDEX) {
    return res;
  }
  auto order_by = FindDaxKeyword(dax_text, "ORDER BY", expr_start, true);
  idx_t expr_end = dax_text.size();
  if (order_by != DConstants::INVALID_INDEX) {
    res.has_order_by = true;
    expr_end = order_by;
  }
  auto expr = Trimmed(dax_text.substr(expr_start, expr_end - expr_start));
  if (expr.empty() || KeywordMatchAt(expr, 0, "VAR")) {
    return res;
  }
  res.rewritable = true;
  res.prefix = dax_text.substr(0, eval_pos);
  res.table_expr = expr;
  res.is_base_table = TryExtractSimpleBaseTable(expr, res.base_table_name);
  return res;
}

std::string TryTranslateFilterExprToDax(const Expression &expr,
                                        const std::string &col_dax_ref,
                                        const LogicalType &col_type,
                                        bool &is_exact_out) {
  is_exact_out = false;

  // Conjunction AND / OR
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
    auto &conj = expr.Cast<BoundConjunctionExpression>();
    if (conj.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
      std::vector<std::string> parts;
      bool all_exact = true;
      for (const auto &child : conj.GetChildren()) {
        bool child_exact = false;
        auto sub = TryTranslateFilterExprToDax(*child, col_dax_ref, col_type,
                                               child_exact);
        if (!sub.empty()) {
          parts.push_back("(" + sub + ")");
          all_exact = all_exact && child_exact;
        } else {
          all_exact = false;
        }
      }
      if (parts.empty()) {
        return std::string();
      }
      is_exact_out = all_exact;
      std::string joined;
      for (idx_t i = 0; i < parts.size(); i++) {
        if (i > 0) {
          joined += " && ";
        }
        joined += parts[i];
      }
      return joined;
    }
    if (conj.GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
      std::vector<std::string> parts;
      bool all_exact = true;
      for (const auto &child : conj.GetChildren()) {
        bool child_exact = false;
        auto sub = TryTranslateFilterExprToDax(*child, col_dax_ref, col_type,
                                               child_exact);
        if (sub.empty()) {
          // Every branch of OR must be pushable to remain a valid superset.
          return std::string();
        }
        parts.push_back("(" + sub + ")");
        all_exact = all_exact && child_exact;
      }
      if (parts.empty()) {
        return std::string();
      }
      is_exact_out = all_exact;
      std::string joined;
      for (idx_t i = 0; i < parts.size(); i++) {
        if (i > 0) {
          joined += " || ";
        }
        joined += parts[i];
      }
      return joined;
    }
  }

  // Operator IS NULL / IS NOT NULL / IN
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
    auto &op = expr.Cast<BoundOperatorExpression>();
    const auto &children = op.GetChildren();
    auto et = op.GetExpressionType();
    if (et == ExpressionType::OPERATOR_IS_NULL && children.size() == 1 &&
        IsBoundRef(*children[0])) {
      if (col_type.id() == LogicalTypeId::VARCHAR) {
        return std::string(); // blank vs "" ambiguity
      }
      is_exact_out = true;
      return "ISBLANK(" + col_dax_ref + ")";
    }
    if (et == ExpressionType::OPERATOR_IS_NOT_NULL && children.size() == 1 &&
        IsBoundRef(*children[0])) {
      if (col_type.id() == LogicalTypeId::VARCHAR) {
        return std::string();
      }
      is_exact_out = true;
      return "NOT ISBLANK(" + col_dax_ref + ")";
    }
    if (et == ExpressionType::COMPARE_IN && children.size() >= 2 &&
        IsBoundRef(*children[0])) {
      std::string list = "{";
      for (idx_t i = 1; i < children.size(); i++) {
        Value cval;
        std::string lit;
        if (!TryGetConstantValue(*children[i], cval) ||
            !TryFormatDaxLiteral(cval, col_type, lit)) {
          return std::string();
        }
        if (i > 1) {
          list += ", ";
        }
        list += lit;
      }
      list += "}";
      if (col_type.id() == LogicalTypeId::VARCHAR) {
        is_exact_out = false;
        return col_dax_ref + " IN " + list;
      }
      // Guard against DAX BLANK() == 0 / FALSE coercion!
      is_exact_out = (col_type.id() != LogicalTypeId::DECIMAL);
      return "NOT ISBLANK(" + col_dax_ref + ") && (" + col_dax_ref + " IN " +
             list + ")";
    }
  }

  // Comparison (BoundComparisonExpression or function-backed comparison in
  // DuckDB v2)
  if (BoundComparisonExpression::IsComparison(expr) &&
      expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto &fn = expr.Cast<BoundFunctionExpression>();
    auto et = expr.GetExpressionType();
    if (!IsComparisonOp(et)) {
      return std::string();
    }
    const auto &left = BoundComparisonExpression::Left(fn);
    const auto &right = BoundComparisonExpression::Right(fn);
    Value cval;
    ExpressionType cmp = et;
    if (IsBoundRef(left) && TryGetConstantValue(right, cval)) {
      cmp = et;
    } else if (IsBoundRef(right) && TryGetConstantValue(left, cval)) {
      cmp = FlipComparison(et);
    } else {
      return std::string();
    }

    if (col_type.id() == LogicalTypeId::VARCHAR) {
      // Only push VARCHAR equality as a case-insensitive superset prefilter.
      if (cmp != ExpressionType::COMPARE_EQUAL) {
        return std::string();
      }
      std::string lit;
      if (!TryFormatDaxLiteral(cval, col_type, lit)) {
        return std::string();
      }
      is_exact_out =
          false; // DAX is case-insensitive; local filter enforces case
      return col_dax_ref + " = " + lit;
    }

    if (!IsNumericLogicalType(col_type) &&
        col_type.id() != LogicalTypeId::BOOLEAN &&
        col_type.id() != LogicalTypeId::DATE &&
        col_type.id() != LogicalTypeId::TIMESTAMP) {
      return std::string();
    }

    std::string lit;
    if (!TryFormatDaxLiteral(cval, col_type, lit)) {
      return std::string();
    }
    const char *op_str = DaxComparisonOpStr(cmp);
    if (!op_str) {
      return std::string();
    }
    // Guard against DAX BLANK() == 0 / FALSE coercion so SQL NULL rows are
    // never returned by pushed comparisons!
    is_exact_out = (col_type.id() != LogicalTypeId::DECIMAL);
    return "NOT ISBLANK(" + col_dax_ref + ") && (" + col_dax_ref + " " +
           op_str + " " + lit + ")";
  }

  // BETWEEN (function-backed in DuckDB v2)
  if (expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN &&
      expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto &fn = expr.Cast<BoundFunctionExpression>();
    if (!BoundBetweenExpression::HasValidBindData(fn)) {
      return std::string();
    }
    const auto &input = BoundBetweenExpression::Input(fn);
    const auto &lower = BoundBetweenExpression::LowerBound(fn);
    const auto &upper = BoundBetweenExpression::UpperBound(fn);
    Value lo_val, hi_val;
    if (!IsBoundRef(input) || !TryGetConstantValue(lower, lo_val) ||
        !TryGetConstantValue(upper, hi_val) ||
        col_type.id() == LogicalTypeId::VARCHAR) {
      return std::string();
    }
    std::string lo_lit, hi_lit;
    if (!TryFormatDaxLiteral(lo_val, col_type, lo_lit) ||
        !TryFormatDaxLiteral(hi_val, col_type, hi_lit)) {
      return std::string();
    }
    auto lo_op = BoundBetweenExpression::LowerInclusive(fn) ? ">=" : ">";
    auto hi_op = BoundBetweenExpression::UpperInclusive(fn) ? "<=" : "<";
    is_exact_out = (col_type.id() != LogicalTypeId::DECIMAL);
    return "NOT ISBLANK(" + col_dax_ref + ") && (" + col_dax_ref + " " + lo_op +
           " " + lo_lit + " && " + col_dax_ref + " " + hi_op + " " + hi_lit +
           ")";
  }

  return std::string();
}

DaxPushdownPlan BuildDaxPushdownPlan(
    const std::string &original_dax,
    const std::vector<XmlaColumn> &bound_columns,
    const vector<column_t> &column_ids, const vector<idx_t> &projection_ids,
    const std::vector<std::string> &dax_predicates,
    bool all_required_filters_exact, int64_t pushed_limit, bool scalar_count) {
  DaxPushdownPlan plan;
  plan.effective_dax = original_dax;
  plan.fetch_columns = bound_columns;
  plan.col_id_to_fetch_idx.resize(column_ids.size());
  for (idx_t i = 0; i < column_ids.size(); i++) {
    plan.col_id_to_fetch_idx[i] = (column_ids[i] < bound_columns.size())
                                      ? column_ids[i]
                                      : DConstants::INVALID_INDEX;
  }

  auto parsed = ParseSingleEvaluateDax(original_dax);
  if (!parsed.rewritable) {
    return plan;
  }

  // 1. Scalar COUNT(*) pushdown -> EVALUATE ROW("__pbi_count", COUNTROWS(...))
  if (scalar_count) {
    std::string inner = parsed.table_expr;
    if (!dax_predicates.empty()) {
      if (parsed.is_base_table) {
        inner = "CALCULATETABLE(" + WrapWithNewlineIfComment(inner);
        for (const auto &pred : dax_predicates) {
          inner += ", " + pred;
        }
        inner += ")";
      } else {
        std::string combined;
        for (idx_t i = 0; i < dax_predicates.size(); i++) {
          if (i > 0) {
            combined += " && ";
          }
          combined += "(" + dax_predicates[i] + ")";
        }
        inner =
            "FILTER(" + WrapWithNewlineIfComment(inner) + ", " + combined + ")";
      }
      plan.filter_pushed = true;
      plan.pushed_predicates = dax_predicates;
    }
    std::string dax = parsed.prefix;
    if (!dax.empty() && dax.back() != '\n' && dax.back() != '\r') {
      dax += "\n";
    }
    dax += "EVALUATE ROW(\"__pbi_count\", COUNTROWS(" +
           WrapWithNewlineIfComment(inner) + "))";
    plan.effective_dax = std::move(dax);
    plan.rewrote_dax = true;
    plan.scalar_count_pushed = true;
    XmlaColumn count_col;
    count_col.name = "[__pbi_count]";
    count_col.source_type = "xsd:long";
    count_col.duckdb_type = LogicalType::BIGINT;
    count_col.coercion_kind = XmlaCoercionKind::BIGINT;
    plan.fetch_columns = {count_col};
    plan.col_id_to_fetch_idx.assign(column_ids.size(), 0);
    return plan;
  }

  // Skip projection/filter/limit rewrite if top-level ORDER BY is present.
  if (parsed.has_order_by) {
    return plan;
  }

  // Determine which original column indices we actually need to fetch.
  std::vector<idx_t> needed_bound_cols;
  std::unordered_set<idx_t> seen_cols;
  auto add_needed = [&](column_t cid) {
    if (cid < bound_columns.size() && seen_cols.insert(cid).second) {
      needed_bound_cols.push_back(cid);
    }
  };
  if (all_required_filters_exact && !projection_ids.empty()) {
    // Filter-only columns can be dropped from the wire!
    for (auto p : projection_ids) {
      if (p < column_ids.size()) {
        add_needed(column_ids[p]);
      }
    }
  } else {
    for (auto cid : column_ids) {
      add_needed(cid);
    }
  }
  // Never project zero columns in DAX SELECTCOLUMNS
  if (needed_bound_cols.empty() && !bound_columns.empty()) {
    needed_bound_cols.push_back(0);
  }

  bool want_projection = !needed_bound_cols.empty() &&
                         needed_bound_cols.size() < bound_columns.size();

  // Verify unambiguous DAX refs for all projected columns before rewriting.
  std::vector<std::string> proj_refs;
  if (want_projection) {
    std::unordered_set<std::string> seen_unqualified;
    proj_refs.reserve(needed_bound_cols.size());
    for (auto bidx : needed_bound_cols) {
      std::string ref;
      if (!TryBuildDaxColumnRef(bound_columns[bidx].name, parsed, ref)) {
        want_projection = false;
        break;
      }
      // If unqualified [Col] collides across two projected columns, decline.
      if (ref.front() == '[') {
        auto low = StringUtil::Lower(ref);
        if (!seen_unqualified.insert(low).second) {
          want_projection = false;
          break;
        }
      }
      proj_refs.push_back(std::move(ref));
    }
  }

  bool want_filter = !dax_predicates.empty();
  bool want_limit = pushed_limit > 0;
  if (!want_projection && !want_filter && !want_limit) {
    return plan;
  }

  std::string inner = parsed.table_expr;
  if (want_filter) {
    if (parsed.is_base_table) {
      inner = "CALCULATETABLE(" + WrapWithNewlineIfComment(inner);
      for (const auto &pred : dax_predicates) {
        inner += ", " + pred;
      }
      inner += ")";
    } else {
      std::string combined;
      for (idx_t i = 0; i < dax_predicates.size(); i++) {
        if (i > 0) {
          combined += " && ";
        }
        combined += "(" + dax_predicates[i] + ")";
      }
      inner =
          "FILTER(" + WrapWithNewlineIfComment(inner) + ", " + combined + ")";
    }
    plan.filter_pushed = true;
    plan.pushed_predicates = dax_predicates;
  }

  if (want_projection) {
    std::vector<XmlaColumn> new_fetch_cols;
    new_fetch_cols.reserve(needed_bound_cols.size());
    std::unordered_map<idx_t, idx_t> bound_to_fetch;
    std::unordered_set<std::string> used_aliases;
    std::string sel = "SELECTCOLUMNS(" + WrapWithNewlineIfComment(inner);
    for (idx_t i = 0; i < needed_bound_cols.size(); i++) {
      auto bidx = needed_bound_cols[i];
      auto col = bound_columns[bidx];
      std::string alias = col.name;
      if (alias.empty() ||
          !used_aliases.insert(StringUtil::Lower(alias)).second) {
        alias = "__pbi_col_" + std::to_string(i);
        col.name = "[" + alias + "]";
      }
      sel += ", " + EscapeDaxStringLiteral(alias) + ", " + proj_refs[i];
      bound_to_fetch[bidx] = i;
      new_fetch_cols.push_back(std::move(col));
    }
    sel += ")";
    inner = std::move(sel);
    plan.fetch_columns = std::move(new_fetch_cols);
    for (idx_t i = 0; i < column_ids.size(); i++) {
      auto it = bound_to_fetch.find(column_ids[i]);
      plan.col_id_to_fetch_idx[i] =
          (it != bound_to_fetch.end()) ? it->second : DConstants::INVALID_INDEX;
    }
    plan.projection_pushed = true;
  }

  if (want_limit) {
    inner = "TOPN(" + std::to_string(pushed_limit) + ", " +
            WrapWithNewlineIfComment(inner) + ")";
    plan.limit_pushed = true;
  }

  std::string dax = parsed.prefix;
  if (!dax.empty() && dax.back() != '\n' && dax.back() != '\r') {
    dax += "\n";
  }
  dax += "EVALUATE " + inner;
  plan.effective_dax = std::move(dax);
  plan.rewrote_dax = true;
  return plan;
}

std::string BuildPartitionedSliceDax(const std::string &dax_text,
                                     const std::string &slice_predicate,
                                     bool use_calculatetable) {
  auto parsed = ParseSingleEvaluateDax(dax_text);
  if (!parsed.rewritable || parsed.has_order_by) {
    return std::string();
  }
  std::string dax = parsed.prefix;
  if (!dax.empty() && dax.back() != '\n' && dax.back() != '\r') {
    dax += "\n";
  }
  if (use_calculatetable) {
    dax += "EVALUATE CALCULATETABLE(" +
           WrapWithNewlineIfComment(parsed.table_expr) + ", " +
           slice_predicate + ")";
  } else {
    dax += "EVALUATE FILTER(" + WrapWithNewlineIfComment(parsed.table_expr) +
           ", " + slice_predicate + ")";
  }
  return dax;
}

bool ColumnTypeSupportsRangePartition(const LogicalType &type) {
  switch (type.id()) {
  case LogicalTypeId::TINYINT:
  case LogicalTypeId::SMALLINT:
  case LogicalTypeId::INTEGER:
  case LogicalTypeId::BIGINT:
  case LogicalTypeId::UTINYINT:
  case LogicalTypeId::USMALLINT:
  case LogicalTypeId::UINTEGER:
  case LogicalTypeId::UBIGINT:
  case LogicalTypeId::FLOAT:
  case LogicalTypeId::DOUBLE:
  case LogicalTypeId::DATE:
  case LogicalTypeId::TIMESTAMP:
    return true;
  case LogicalTypeId::DECIMAL:
    return DecimalType::GetWidth(type) <= 15;
  default:
    return false;
  }
}

bool ColumnTypeSupportsCategoricalPartition(const LogicalType &type) {
  return type.id() == LogicalTypeId::VARCHAR;
}

idx_t FindPartitionColumnIndex(const std::vector<XmlaColumn> &columns,
                               const std::string &requested_name) {
  auto req = Trimmed(requested_name);
  auto req_lower = StringUtil::Lower(req);
  if (!req.empty() && req_lower != "auto") {
    std::vector<std::string> raw_names;
    raw_names.reserve(columns.size());
    for (const auto &c : columns) {
      raw_names.push_back(c.name);
    }
    auto norm_names = FormatDaxColumnNamesForDuckDB(raw_names, true);

    // Strip optional outer quotes / brackets on requested_name for flexible
    // match
    auto strip_req = req_lower;
    if (strip_req.size() >= 2 && strip_req.front() == '[' &&
        strip_req.back() == ']') {
      strip_req = strip_req.substr(1, strip_req.size() - 2);
    }

    for (idx_t i = 0; i < columns.size(); i++) {
      auto raw_low = StringUtil::Lower(Trimmed(columns[i].name));
      auto norm_low = StringUtil::Lower(Trimmed(norm_names[i]));
      if (raw_low == req_lower || norm_low == req_lower ||
          norm_low == strip_req) {
        return i;
      }
      // Also compare normalized "'Table'[Col]" form against raw "Table[Col]"
      std::string unquoted_req;
      for (char ch : req_lower) {
        if (ch != '\'') {
          unquoted_req.push_back(ch);
        }
      }
      std::string unquoted_raw;
      for (char ch : raw_low) {
        if (ch != '\'') {
          unquoted_raw.push_back(ch);
        }
      }
      if (!unquoted_req.empty() && unquoted_req == unquoted_raw) {
        return i;
      }
    }
    throw InvalidInputException(
        "pbi_scanner_partition_column \"%s\" was not found in the DAX query "
        "result schema",
        req);
  }

  // Auto selection: prefer integer ID/key column -> any integer -> date/ts ->
  // varchar
  idx_t first_int = DConstants::INVALID_INDEX;
  idx_t first_date = DConstants::INVALID_INDEX;
  idx_t first_str = DConstants::INVALID_INDEX;
  for (idx_t i = 0; i < columns.size(); i++) {
    auto id = columns[i].duckdb_type.id();
    auto low = StringUtil::Lower(columns[i].name);
    if (id == LogicalTypeId::BIGINT || id == LogicalTypeId::INTEGER ||
        id == LogicalTypeId::SMALLINT || id == LogicalTypeId::TINYINT) {
      if (low.find("id") != std::string::npos ||
          low.find("key") != std::string::npos ||
          low.find("row") != std::string::npos) {
        return i;
      }
      if (first_int == DConstants::INVALID_INDEX) {
        first_int = i;
      }
    } else if (id == LogicalTypeId::DATE || id == LogicalTypeId::TIMESTAMP) {
      if (first_date == DConstants::INVALID_INDEX) {
        first_date = i;
      }
    } else if (id == LogicalTypeId::VARCHAR) {
      if (first_str == DConstants::INVALID_INDEX) {
        first_str = i;
      }
    }
  }
  if (first_int != DConstants::INVALID_INDEX) {
    return first_int;
  }
  if (first_date != DConstants::INVALID_INDEX) {
    return first_date;
  }
  return first_str;
}

std::string BuildPartitionProbeDax(const std::string &dax_text,
                                   const std::string &col_ref, bool is_range,
                                   bool col_is_qualified_model_col) {
  auto parsed = ParseSingleEvaluateDax(dax_text);
  if (!parsed.rewritable || parsed.has_order_by) {
    return std::string();
  }
  if (is_range) {
    if (col_is_qualified_model_col) {
      return "EVALUATE ROW(\"__pbi_min\", MIN(" + col_ref +
             "), \"__pbi_max\", MAX(" + col_ref +
             "), \"__pbi_blanks\", COUNTBLANK(" + col_ref + "))";
    }
    std::string dax = parsed.prefix;
    if (!dax.empty() && dax.back() != '\n' && dax.back() != '\r') {
      dax += "\n";
    }
    auto wrapped = WrapWithNewlineIfComment(parsed.table_expr);
    dax += "EVALUATE ROW(\"__pbi_min\", MINX(" + wrapped + ", " + col_ref +
           "), \"__pbi_max\", MAXX(" + wrapped + ", " + col_ref +
           "), \"__pbi_blanks\", COUNTROWS(FILTER(" + wrapped + ", ISBLANK(" +
           col_ref + "))))";
    return dax;
  }

  // Categorical probe
  if (col_is_qualified_model_col) {
    return "EVALUATE VALUES(" + col_ref + ")";
  }
  std::string dax = parsed.prefix;
  if (!dax.empty() && dax.back() != '\n' && dax.back() != '\r') {
    dax += "\n";
  }
  dax += "EVALUATE DISTINCT(SELECTCOLUMNS(" +
         WrapWithNewlineIfComment(parsed.table_expr) + ", \"__pbi_k\", " +
         col_ref + "))";
  return dax;
}

std::vector<std::string>
BuildNumericRangePredicates(const std::string &col_ref,
                            const LogicalType &col_type, const Value &min_val,
                            const Value &max_val, int64_t blank_count,
                            idx_t num_partitions) {
  std::vector<std::string> preds;
  if (num_partitions <= 1) {
    return preds;
  }
  if (min_val.IsNull() || max_val.IsNull()) {
    if (blank_count > 0) {
      preds.push_back("ISBLANK(" + col_ref + ")");
    }
    return preds;
  }

  const std::string not_blank = "NOT ISBLANK(" + col_ref + ") && ";
  auto tid = col_type.id();
  if (tid == LogicalTypeId::TINYINT || tid == LogicalTypeId::SMALLINT ||
      tid == LogicalTypeId::INTEGER || tid == LogicalTypeId::BIGINT) {
    int64_t lo = min_val.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
    int64_t hi = max_val.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
    if (lo > hi || lo < -kMaxExactDaxInt || hi > kMaxExactDaxInt) {
      return preds;
    }
    if (lo == hi) {
      preds.push_back(not_blank + col_ref + " = " + std::to_string(lo));
    } else {
      uint64_t span = static_cast<uint64_t>(hi - lo) + 1;
      idx_t parts = MinValue<idx_t>(num_partitions, static_cast<idx_t>(span));
      for (idx_t i = 0; i < parts; i++) {
        int64_t a = lo + static_cast<int64_t>((span * i) / parts);
        if (i + 1 < parts) {
          int64_t b = lo + static_cast<int64_t>((span * (i + 1)) / parts);
          preds.push_back(not_blank + col_ref + " >= " + std::to_string(a) +
                          " && " + col_ref + " < " + std::to_string(b));
        } else {
          preds.push_back(not_blank + col_ref + " >= " + std::to_string(a) +
                          " && " + col_ref + " <= " + std::to_string(hi));
        }
      }
    }
  } else if (tid == LogicalTypeId::UTINYINT ||
             tid == LogicalTypeId::USMALLINT ||
             tid == LogicalTypeId::UINTEGER || tid == LogicalTypeId::UBIGINT) {
    uint64_t lo =
        min_val.DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>();
    uint64_t hi =
        max_val.DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>();
    if (lo > hi || hi > static_cast<uint64_t>(kMaxExactDaxInt)) {
      return preds;
    }
    if (lo == hi) {
      preds.push_back(not_blank + col_ref + " = " + std::to_string(lo));
    } else {
      uint64_t span = (hi - lo) + 1;
      idx_t parts = MinValue<idx_t>(num_partitions, static_cast<idx_t>(span));
      for (idx_t i = 0; i < parts; i++) {
        uint64_t a = lo + ((span * i) / parts);
        if (i + 1 < parts) {
          uint64_t b = lo + ((span * (i + 1)) / parts);
          preds.push_back(not_blank + col_ref + " >= " + std::to_string(a) +
                          " && " + col_ref + " < " + std::to_string(b));
        } else {
          preds.push_back(not_blank + col_ref + " >= " + std::to_string(a) +
                          " && " + col_ref + " <= " + std::to_string(hi));
        }
      }
    }
  } else if (tid == LogicalTypeId::DATE || tid == LogicalTypeId::TIMESTAMP) {
    date_t d_lo, d_hi;
    if (tid == LogicalTypeId::DATE) {
      d_lo = min_val.DefaultCastAs(LogicalType::DATE).GetValue<date_t>();
      d_hi = max_val.DefaultCastAs(LogicalType::DATE).GetValue<date_t>();
    } else {
      auto ts_lo =
          min_val.DefaultCastAs(LogicalType::TIMESTAMP).GetValue<timestamp_t>();
      auto ts_hi =
          max_val.DefaultCastAs(LogicalType::TIMESTAMP).GetValue<timestamp_t>();
      if (!ts_lo.IsFinite() || !ts_hi.IsFinite()) {
        return preds;
      }
      d_lo = Timestamp::GetDate(ts_lo);
      d_hi = Timestamp::GetDate(ts_hi);
    }
    if (!d_lo.IsFinite() || !d_hi.IsFinite()) {
      return preds;
    }
    int64_t lo_days = d_lo.days;
    int64_t hi_days = d_hi.days;
    if (lo_days > hi_days || hi_days >= NumericLimits<int32_t>::Maximum() - 1) {
      return preds;
    }
    uint64_t span = static_cast<uint64_t>(hi_days - lo_days) + 1;
    idx_t parts = MinValue<idx_t>(num_partitions, static_cast<idx_t>(span));
    auto fmt_day = [&](int64_t day_num, std::string &lit_out) {
      return TryFormatDaxLiteral(
          Value::DATE(date_t(static_cast<int32_t>(day_num))), LogicalType::DATE,
          lit_out);
    };
    for (idx_t i = 0; i < parts; i++) {
      int64_t a = lo_days + static_cast<int64_t>((span * i) / parts);
      int64_t b = lo_days + static_cast<int64_t>((span * (i + 1)) / parts);
      std::string lit_a, lit_b;
      if (i + 1 < parts) {
        if (!fmt_day(a, lit_a) || !fmt_day(b, lit_b)) {
          preds.clear();
          return preds;
        }
        preds.push_back(not_blank + col_ref + " >= " + lit_a + " && " +
                        col_ref + " < " + lit_b);
      } else {
        // Use `< (hi_days + 1)` so TIMESTAMP rows on the final day with
        // non-zero time-of-day are all included!
        if (!fmt_day(a, lit_a) || !fmt_day(hi_days + 1, lit_b)) {
          preds.clear();
          return preds;
        }
        preds.push_back(not_blank + col_ref + " >= " + lit_a + " && " +
                        col_ref + " < " + lit_b);
      }
    }
  } else {
    if (tid == LogicalTypeId::DECIMAL && DecimalType::GetWidth(col_type) > 15) {
      return preds;
    }
    double lo = min_val.DefaultCastAs(LogicalType::DOUBLE).GetValue<double>();
    double hi = max_val.DefaultCastAs(LogicalType::DOUBLE).GetValue<double>();
    if (!std::isfinite(lo) || !std::isfinite(hi) || lo > hi) {
      return preds;
    }
    auto fmt_dbl = [&](double v, std::string &lit_out) {
      return TryFormatDaxLiteral(Value::DOUBLE(v), LogicalType::DOUBLE,
                                 lit_out);
    };
    if (lo == hi) {
      std::string lit_lo;
      if (!fmt_dbl(lo, lit_lo)) {
        return preds;
      }
      preds.push_back(not_blank + col_ref + " = " + lit_lo);
    } else {
      // Avoid (hi - lo) overflow for extreme finite doubles like [-1e308,
      // 1e308]
      double half_span = (hi * 0.5) - (lo * 0.5);
      double step = (half_span / static_cast<double>(num_partitions)) * 2.0;
      if (!std::isfinite(step) || step <= 0.0) {
        return preds;
      }
      for (idx_t i = 0; i < num_partitions; i++) {
        double a = lo + step * static_cast<double>(i);
        std::string lit_a, lit_b;
        if (i + 1 < num_partitions) {
          double b = lo + step * static_cast<double>(i + 1);
          if (!std::isfinite(a) || !std::isfinite(b) || !fmt_dbl(a, lit_a) ||
              !fmt_dbl(b, lit_b)) {
            preds.clear();
            return preds;
          }
          preds.push_back(not_blank + col_ref + " >= " + lit_a + " && " +
                          col_ref + " < " + lit_b);
        } else {
          if (!std::isfinite(a) || !fmt_dbl(a, lit_a) || !fmt_dbl(hi, lit_b)) {
            preds.clear();
            return preds;
          }
          preds.push_back(not_blank + col_ref + " >= " + lit_a + " && " +
                          col_ref + " <= " + lit_b);
        }
      }
    }
  }

  if (blank_count > 0) {
    preds.push_back("ISBLANK(" + col_ref + ")");
  }
  return preds;
}

std::vector<std::string> BuildCategoricalSlicePredicates(
    const std::string &col_ref,
    const std::vector<std::string> &distinct_non_empty_values,
    bool has_blank_or_empty, idx_t num_partitions) {
  std::vector<std::string> preds;
  if (num_partitions <= 1) {
    return preds;
  }
  // Deduplicate case-insensitively because DAX string comparison is
  // case-insensitive (preventing duplicate rows across two buckets!).
  std::vector<std::string> unique_vals;
  std::unordered_set<std::string> seen_lower;
  unique_vals.reserve(distinct_non_empty_values.size());
  for (const auto &v : distinct_non_empty_values) {
    if (v.empty()) {
      has_blank_or_empty = true;
      continue;
    }
    if (seen_lower.insert(StringUtil::Lower(v)).second) {
      unique_vals.push_back(v);
    }
  }
  if (!unique_vals.empty()) {
    idx_t buckets = MinValue<idx_t>(num_partitions, unique_vals.size());
    std::vector<std::vector<std::string>> grouped(buckets);
    for (idx_t i = 0; i < unique_vals.size(); i++) {
      grouped[i % buckets].push_back(unique_vals[i]);
    }
    for (const auto &grp : grouped) {
      if (grp.empty()) {
        continue;
      }
      if (grp.size() == 1) {
        preds.push_back(col_ref + " = " + EscapeDaxStringLiteral(grp[0]));
      } else {
        std::string expr = col_ref + " IN {";
        for (idx_t j = 0; j < grp.size(); j++) {
          if (j > 0) {
            expr += ", ";
          }
          expr += EscapeDaxStringLiteral(grp[j]);
        }
        expr += "}";
        preds.push_back(std::move(expr));
      }
    }
  }
  if (has_blank_or_empty) {
    // In DAX, `col = ""` matches BOTH BLANK() and empty string "" without
    // overlapping any non-empty string bucket.
    preds.push_back(col_ref + " = \"\"");
  }
  return preds;
}

} // namespace duckdb
