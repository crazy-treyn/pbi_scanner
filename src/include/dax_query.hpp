#pragma once

#include "duckdb/function/table_function.hpp"

#include <string>

namespace duckdb {

struct DBConfig;

TableFunction CreateDaxQueryFunction();
TableFunction CreatePbiTablesFunction();
TableFunction CreatePbiColumnsFunction();
TableFunction CreatePbiMeasuresFunction();
TableFunction CreatePbiRelationshipsFunction();

void RegisterDaxQueryOptimizer(DBConfig &config);

} // namespace duckdb
