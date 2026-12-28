#pragma once

#include "connection_string.hpp"
#include "xmla.hpp"

namespace duckdb {

// A null bound schema requests metadata only. Each call owns its COM session.
std::vector<XmlaColumn>
QueryDesktop(const PowerBIConnectionConfig &config, const string &statement,
             int64_t timeout_ms, const std::vector<XmlaColumn> *bound,
             const std::function<bool(const std::vector<Value> &)> &on_row,
             const std::function<bool()> &stopped,
             const string *original_dax = nullptr);

} // namespace duckdb
