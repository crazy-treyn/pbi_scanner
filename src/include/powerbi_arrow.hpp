#pragma once

#include "arrow_ipc.hpp"
#include "http_client.hpp"
#include "xmla.hpp"

#include "duckdb/common/types/data_chunk.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace duckdb {

struct PowerBIArrowRequest {
  std::string host;
  std::string workspace_id;
  std::string dataset_id;
  std::string aad_token;
  std::string statement;
  std::string effective_user_name;
  int64_t timeout_ms = 300000;
  int64_t row_count_limit = 100000000;
};

enum class PowerBIArrowResult : uint8_t { OK, FALLBACK_TO_XMLA };

//! Returns true if the DAX statement can be sent to Power BI's
//! executeDaxQueries Arrow REST endpoint (excludes $SYSTEM.* DMVs and non-DAX
//! SELECT queries).
bool StatementEligibleForArrowRest(const std::string &statement);

//! Executes a DAX query against Power BI's executeDaxQueries Arrow REST API,
//! streaming Arrow IPC messages directly into DuckDB
//! DataChunks/DictionaryVectors. Returns FALLBACK_TO_XMLA (before emitting any
//! chunks) if the workspace/model/ tenant does not support the Arrow REST API
//! or throttles with HTTP 429.
PowerBIArrowResult ExecutePowerBIArrowStreaming(
    HttpClient &http, const PowerBIArrowRequest &request,
    bool single_pass_schema,
    const std::function<void(const std::vector<XmlaColumn> &columns)>
        &on_schema,
    const std::function<bool(unique_ptr<DataChunk> chunk)> &on_chunk,
    const std::function<bool()> &should_stop, std::string &fallback_reason_out,
    const std::vector<XmlaColumn> *expected_columns = nullptr);

} // namespace duckdb
