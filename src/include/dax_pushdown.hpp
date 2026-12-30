#pragma once

#include "xmla.hpp"

#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/table_filter_set.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace duckdb {

struct ParsedDaxStatement {
  bool rewritable = false;
  std::string prefix;
  std::string table_expr;
  bool has_order_by = false;
  bool is_base_table = false;
  std::string base_table_name;
};

struct DaxPushdownPlan {
  std::string effective_dax;
  std::vector<XmlaColumn> fetch_columns;
  //! Maps each position in DuckDB's scanned column_ids -> index inside
  //! fetch_columns
  std::vector<idx_t> col_id_to_fetch_idx;
  std::vector<std::string> pushed_predicates;
  bool rewrote_dax = false;
  bool projection_pushed = false;
  bool filter_pushed = false;
  bool limit_pushed = false;
  bool scalar_count_pushed = false;
};

std::string EscapeDaxTableName(const std::string &name);
std::string EscapeDaxColumnName(const std::string &name);
std::string EscapeDaxStringLiteral(const std::string &value);

//! Formats a single DuckDB constant Value as a DAX literal. Returns false if
//! the value cannot be represented safely as an exact/superset DAX literal
//! (e.g. NULL, NaN/Inf, integer |v| > 2^53).
bool TryFormatDaxLiteral(const Value &value, const LogicalType &col_type,
                         std::string &out_literal);

//! Builds an unambiguous DAX column reference (`'Table'[Col]` or `[Col]`) from
//! a bound raw XMLA/Arrow column name.
bool TryBuildDaxColumnRef(const std::string &raw_col_name,
                          const ParsedDaxStatement &parsed,
                          std::string &out_ref);

//! Parses a single-EVALUATE DAX statement safely (respecting comments, quotes,
//! brackets, and parenthesis nesting).
ParsedDaxStatement ParseSingleEvaluateDax(const std::string &dax_text);

//! Attempts to translate a DuckDB Expression (from ExpressionFilter) into a
//! provably-superset DAX boolean predicate string. Returns empty string if
//! not safely pushable.
std::string TryTranslateFilterExprToDax(const Expression &expr,
                                        const std::string &col_dax_ref,
                                        const LogicalType &col_type,
                                        bool &is_exact_out);

//! Builds the rewritten DAX query and fetch column mapping for projection,
//! filter, LIMIT, and COUNT(*) pushdown.
DaxPushdownPlan BuildDaxPushdownPlan(
    const std::string &original_dax,
    const std::vector<XmlaColumn> &bound_columns,
    const vector<column_t> &column_ids, const vector<idx_t> &projection_ids,
    const std::vector<std::string> &dax_predicates,
    bool all_required_filters_exact, int64_t pushed_limit, bool scalar_count);

//! Wraps a single-EVALUATE DAX query (preserving any DEFINE block) with an
//! additional partition slice predicate (e.g. `'Sales'[Id] >= 1 && 'Sales'[Id]
//! < 1000` or `'Account'[Region] = "East"`).
std::string BuildPartitionedSliceDax(const std::string &dax_text,
                                     const std::string &slice_predicate,
                                     bool use_calculatetable);

//! Resolves a partition column name (or "auto"/empty) against bound columns.
//! Throws InvalidInputException if an explicit non-empty name is not found.
idx_t FindPartitionColumnIndex(const std::vector<XmlaColumn> &columns,
                               const std::string &requested_name);

bool ColumnTypeSupportsRangePartition(const LogicalType &type);
bool ColumnTypeSupportsCategoricalPartition(const LogicalType &type);

//! Builds a lightweight metadata probe DAX query to discover min/max/blanks
//! (for range partitioning) or distinct values (for categorical slicing).
std::string BuildPartitionProbeDax(const std::string &dax_text,
                                   const std::string &col_ref, bool is_range,
                                   bool col_is_qualified_model_col);

//! Builds disjoint half-open DAX range predicates covering [min_val, max_val]
//! plus an optional ISBLANK slice.
std::vector<std::string>
BuildNumericRangePredicates(const std::string &col_ref,
                            const LogicalType &col_type, const Value &min_val,
                            const Value &max_val, int64_t blank_count,
                            idx_t num_partitions);

//! Builds disjoint DAX IN / equality predicates covering distinct non-empty
//! string values plus an optional blank/empty slice.
std::vector<std::string> BuildCategoricalSlicePredicates(
    const std::string &col_ref,
    const std::vector<std::string> &distinct_non_empty_values,
    bool has_blank_or_empty, idx_t num_partitions);

} // namespace duckdb
