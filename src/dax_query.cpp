#include "dax_query.hpp"

#include "auth.hpp"
#include "pbi_platform.hpp"
#include "connection_string.hpp"
#include "dax_column_names.hpp"
#include "dax_probe.hpp"
#include "dax_pushdown.hpp"
#include "desktop.hpp"
#include "metadata_cache.hpp"
#include "pbi_scanner_util.hpp"
#include "powerbi_arrow.hpp"
#include "powerbi_resolver.hpp"
#include "vector_writer.hpp"
#include "xmla.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/execution/expression_executor.hpp"
#if __has_include("duckdb/function/table_function_input.hpp")
#include "duckdb/function/table_function_input.hpp"
#endif
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

#include <atomic>
#include <condition_variable>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>

namespace duckdb {

namespace {

static constexpr int64_t DEFAULT_SCHEMA_PROBE_ROWS = 100;

static bool SinglePassSchemaDisabled() {
  auto *value = std::getenv("PBI_SCANNER_DISABLE_SINGLE_PASS");
  if (!value || !*value) {
    return false;
  }
  auto normalized = StringUtil::Lower(Trimmed(value));
  return normalized == "1" || normalized == "true" || normalized == "yes" ||
         normalized == "on";
}

static string ResolveConfiguredTransport(ClientContext &context) {
  Value setting;
  if (context.TryGetCurrentSetting("pbi_scanner_transport", setting) &&
      !setting.IsNull()) {
    auto s = StringUtil::Lower(Trimmed(setting.ToString()));
    if (!s.empty()) {
      return s;
    }
  }
  auto *env_transport = std::getenv("PBI_SCANNER_TRANSPORT");
  if (env_transport && *env_transport) {
    auto s = StringUtil::Lower(Trimmed(env_transport));
    if (s == "arrow") {
      return s;
    }
  }
  return "xmla";
}

static bool ShouldUseArrowRest(const PowerBIConnectionConfig &config,
                               const string &dax_text,
                               const string &transport_setting) {
  if (config.is_direct_xmla || config.desktop_port || PbiIsBrowserPlatform()) {
    return false;
  }
  if (!StatementEligibleForArrowRest(dax_text)) {
    return false;
  }
  return transport_setting == "arrow";
}

static bool ResolveDaxPushdownEnabled(ClientContext &context) {
  auto *env = std::getenv("PBI_SCANNER_DAX_PUSHDOWN");
  if (env && *env) {
    auto low = StringUtil::Lower(Trimmed(env));
    if (low == "0" || low == "false" || low == "no" || low == "off") {
      return false;
    }
    if (low == "1" || low == "true" || low == "yes" || low == "on") {
      return true;
    }
  }
  Value setting;
  if (context.TryGetCurrentSetting("pbi_scanner_dax_pushdown", setting) &&
      !setting.IsNull()) {
    return setting.GetValue<bool>();
  }
  return true;
}

static int64_t ResolveParallelPartitions(ClientContext &context) {
  Value setting;
  if (context.TryGetCurrentSetting("pbi_scanner_parallel_partitions",
                                   setting) &&
      !setting.IsNull()) {
    auto val = setting.GetValue<int64_t>();
    if (val > 1) {
      return MinValue<int64_t>(val, 32);
    }
  }
  auto *env = std::getenv("PBI_SCANNER_PARALLEL_PARTITIONS");
  if (env && *env) {
    try {
      auto val = std::stoll(Trimmed(env));
      if (val > 1) {
        return MinValue<int64_t>(val, 32);
      }
    } catch (const std::exception &) {
    }
  }
  return 1;
}

static string ResolvePartitionColumn(ClientContext &context) {
  Value setting;
  if (context.TryGetCurrentSetting("pbi_scanner_partition_column", setting) &&
      !setting.IsNull()) {
    auto val = Trimmed(setting.ToString());
    if (!val.empty()) {
      return val;
    }
  }
  auto *env = std::getenv("PBI_SCANNER_PARTITION_COLUMN");
  if (env && *env) {
    return Trimmed(env);
  }
  return string();
}

static bool IsDaxPushdownFallbackError(const string &msg) {
  auto low = StringUtil::Lower(msg);
  if (low.find("http 401") != string::npos ||
      low.find("http 403") != string::npos ||
      low.find("http 429") != string::npos ||
      low.find("request failed") != string::npos ||
      low.find("timed out") != string::npos ||
      low.find("timeout") != string::npos) {
    return false;
  }
  return low.find("soap fault") != string::npos ||
         low.find("xmla") != string::npos ||
         low.find("arrow dax error") != string::npos ||
         low.find("query (") != string::npos ||
         low.find("cannot be found") != string::npos ||
         low.find("syntax") != string::npos;
}

} // namespace

static bool IsMwcXmlaUnauthorized(const string &xmla_auth_scheme,
                                  const string &message);
static void ApplyXmlaAuthForResolvedPowerBiTarget(
    const PowerBIConnectionConfig &config, PowerBIResolvedTarget &target,
    const string &access_token, const string &principal_scope,
    int64_t timeout_ms, string &xmla_catalog, string &xmla_auth_scheme,
    string &xmla_access_token, const string &prefetched_mwc_token);

class DaxStreamSession {
public:
  DaxStreamSession(PowerBIConnectionConfig bind_config_p,
                   PowerBIResolvedTarget bind_target_p,
                   string power_bi_aad_token_p, string principal_scope_p,
                   XmlaRequest request_p,
                   std::vector<XmlaColumn> known_columns_p,
                   bool single_pass_schema_p, bool use_arrow_rest_p = false)
      : bind_config(std::move(bind_config_p)),
        bind_target(std::move(bind_target_p)),
        power_bi_aad_token(std::move(power_bi_aad_token_p)),
        principal_scope(std::move(principal_scope_p)),
        request(std::move(request_p)), columns(std::move(known_columns_p)),
        single_pass_schema(single_pass_schema_p),
        use_arrow_rest(use_arrow_rest_p) {
    for (const auto &col : columns) {
      column_types.push_back(col.duckdb_type);
    }
    if (!bind_config.desktop_port) {
      // Each session gets its own HttpClient so Stop() cancellation is strictly
      // per-session while TCP/TLS keep-alive sockets stay pooled globally.
      arrow_http = std::make_shared<HttpClient>(request.timeout_ms);
      executor = make_uniq<XmlaExecutor>(request.timeout_ms);
    }
  }

  ~DaxStreamSession() { Stop(); }

  void Start() {
#if PBI_SUPPORTS_BACKGROUND_THREADS
    worker = std::thread([this]() { RunWorker(); });
#endif
  }

  void Stop() {
    bool stop_executor = false;
    {
      std::lock_guard<std::mutex> guard(lock);
      stop_requested.store(true, std::memory_order_release);
      stop_executor = !finished;
    }
#if PBI_SUPPORTS_BACKGROUND_THREADS
    condition.notify_all();
#endif
    if (stop_executor) {
      std::lock_guard<std::mutex> exec_guard(executor_lock);
      if (executor) {
        executor->Stop();
      }
      if (arrow_http) {
        arrow_http->Stop();
      }
    }
#if PBI_SUPPORTS_BACKGROUND_THREADS
    if (worker.joinable() && worker.get_id() != std::this_thread::get_id()) {
      worker.join();
    }
#endif
  }

  //! Blocks during Bind until schema is discovered or the stream errors/ends.
  std::vector<XmlaColumn> WaitForSchema(ClientContext &context) {
#if !PBI_SUPPORTS_BACKGROUND_THREADS
    if (!finished && !schema_ready && error.empty()) {
      RunWorker();
    }
    if (!error.empty()) {
      throw IOException("%s", error);
    }
    return columns;
#else
    std::unique_lock<std::mutex> guard(lock);
    while (!schema_ready && !finished && error.empty() &&
           !stop_requested.load(std::memory_order_acquire)) {
      if (context.IsInterrupted()) {
        guard.unlock();
        Stop();
        throw InterruptException();
      }
      condition.wait_for(guard, std::chrono::milliseconds(10));
    }
    if (context.IsInterrupted()) {
      guard.unlock();
      Stop();
      throw InterruptException();
    }
    if (!error.empty()) {
      auto err = error;
      guard.unlock();
      Stop();
      throw IOException("%s", err);
    }
    return columns;
#endif
  }

  //! Claims a single-pass session once for execution; unblocks the producer.
  bool TryClaim() {
    std::lock_guard<std::mutex> guard(lock);
    if (!single_pass_schema || claimed || expired_before_claim ||
        stop_requested.load(std::memory_order_acquire)) {
      return false;
    }
    claimed = true;
    claimed_at = std::chrono::steady_clock::now();
    init_started_at = claimed_at;
#if PBI_SUPPORTS_BACKGROUND_THREADS
    condition.notify_all();
#endif
    return true;
  }

  bool PopChunk(unique_ptr<DataChunk> &chunk, ClientContext &context) {
#if !PBI_SUPPORTS_BACKGROUND_THREADS
    if (context.IsInterrupted()) {
      stop_requested.store(true, std::memory_order_release);
      {
        std::lock_guard<std::mutex> exec_guard(executor_lock);
        if (executor) {
          executor->Stop();
        }
        if (arrow_http) {
          arrow_http->Stop();
        }
      }
      throw InterruptException();
    }
    if (!finished && chunks.empty() && error.empty()) {
      RunWorker();
    }
    if (!error.empty()) {
      throw IOException("%s", error);
    }
    if (chunks.empty()) {
      return false;
    }
    chunk = std::move(chunks.front());
    chunks.pop_front();
    return true;
#else
    std::unique_lock<std::mutex> guard(lock);
    while (chunks.empty() && !finished && error.empty() &&
           !stop_requested.load(std::memory_order_acquire) &&
           !context.IsInterrupted()) {
      condition.wait_for(guard, std::chrono::milliseconds(25));
    }
    if (context.IsInterrupted()) {
      stop_requested.store(true, std::memory_order_release);
      guard.unlock();
      condition.notify_all();
      {
        std::lock_guard<std::mutex> exec_guard(executor_lock);
        if (executor) {
          executor->Stop();
        }
        if (arrow_http) {
          arrow_http->Stop();
        }
      }
      throw InterruptException();
    }
    if (!error.empty()) {
      throw IOException("%s", error);
    }
    if (chunks.empty()) {
      return false;
    }
    chunk = std::move(chunks.front());
    chunks.pop_front();
    guard.unlock();
    condition.notify_all();
    return true;
#endif
  }

  PowerBIResolvedTarget EffectiveTarget() {
    std::lock_guard<std::mutex> guard(lock);
    return bind_target;
  }
  string EffectiveCatalog() {
    std::lock_guard<std::mutex> guard(lock);
    return request.catalog;
  }
  string EffectiveAuthScheme() {
    std::lock_guard<std::mutex> guard(lock);
    return request.auth_scheme;
  }
  string EffectiveAccessToken() {
    std::lock_guard<std::mutex> guard(lock);
    return request.access_token;
  }
  bool EffectiveUsedArrowRest() {
    std::lock_guard<std::mutex> guard(lock);
    return use_arrow_rest;
  }

  std::chrono::steady_clock::time_point init_started_at =
      std::chrono::steady_clock::now();
  std::chrono::steady_clock::time_point claimed_at =
      std::chrono::steady_clock::now();
  bool execute_started = false;

private:
  unique_ptr<DataChunk> CreateChunk() const {
    auto chunk = make_uniq<DataChunk>();
    chunk->Initialize(Allocator::DefaultAllocator(), column_types,
                      STANDARD_VECTOR_SIZE);
    return chunk;
  }

  bool EnqueueChunk(unique_ptr<DataChunk> chunk) {
    if (!chunk || chunk->size() == 0) {
      return true;
    }
    produced_rows += chunk->size();
#if !PBI_SUPPORTS_BACKGROUND_THREADS
    if (stop_requested.load(std::memory_order_acquire)) {
      return false;
    }
    chunks.push_back(std::move(chunk));
    return true;
#else
    std::unique_lock<std::mutex> guard(lock);
    condition.wait(guard, [&]() {
      return stop_requested.load(std::memory_order_acquire) ||
             chunks.size() < max_buffered_chunks;
    });
    if (stop_requested.load(std::memory_order_acquire)) {
      return false;
    }
    chunks.push_back(std::move(chunk));
    guard.unlock();
    condition.notify_all();
    return true;
#endif
  }

  void RunWorker() {
    auto worker_start = std::chrono::steady_clock::now();
    bool first_chunk_logged = false;
    bool retried_mwc_execute = false;
    bool retried_legacy_bearer_execute = false;
    bool finish_worker = false;
    bool published_schema = false;

    while (!finish_worker) {
      if (stop_requested.load(std::memory_order_acquire)) {
        break;
      }
      try {
        auto stopped = [&]() {
          return stop_requested.load(std::memory_order_relaxed);
        };
        if (bind_config.desktop_port) {
          auto current_chunk = CreateChunk();
          idx_t current_chunk_size = 0;
          QueryDesktop(
              bind_config, request.statement, request.timeout_ms, &columns,
              [&](const std::vector<Value> &row) {
                if (DebugTimingsEnabled() && !first_chunk_logged) {
                  DebugTiming("ExecuteStreaming first row", worker_start);
                  first_chunk_logged = true;
                }
                if (current_chunk_size >= STANDARD_VECTOR_SIZE) {
                  current_chunk->SetChildCardinality(current_chunk_size);
                  current_chunk_size = 0;
                  if (!EnqueueChunk(std::move(current_chunk))) {
                    return false;
                  }
                  current_chunk = CreateChunk();
                }
                if (row.size() != columns.size()) {
                  throw IOException(
                      "XMLA row column count (%llu) does not match bound "
                      "schema (%llu)",
                      row.size(), columns.size());
                }
                for (idx_t col_idx = 0; col_idx < row.size(); col_idx++) {
                  auto &vector = current_chunk->data[col_idx];
                  if (!TrySetFlatVectorValue(vector, current_chunk_size,
                                             row[col_idx],
                                             column_types[col_idx])) {
                    vector.SetValue(current_chunk_size, row[col_idx]);
                  }
                }
                current_chunk_size++;
                return true;
              },
              stopped);
          if (current_chunk_size > 0) {
            current_chunk->SetChildCardinality(current_chunk_size);
            EnqueueChunk(std::move(current_chunk));
          }
          finish_worker = true;
          continue;
        }

        auto on_schema_cb = [&](const std::vector<XmlaColumn> &discovered) {
          if (!single_pass_schema) {
            return;
          }
          published_schema = true;
          {
            std::lock_guard<std::mutex> guard(lock);
            columns = discovered;
            column_types.clear();
            column_types.reserve(columns.size());
            for (const auto &c : columns) {
              column_types.push_back(c.duckdb_type);
            }
            schema_ready = true;
          }
#if PBI_SUPPORTS_BACKGROUND_THREADS
          // Return immediately so the HTTP stream never blocks waiting for
          // TryClaim() (preventing cold-bind chunk stalls and EXPLAIN hangs);
          // EnqueueChunk's 32-chunk queue provides backpressure and Stop()
          // cancels unclaimed streams cleanly.
          condition.notify_all();
#endif
        };

        auto on_chunk_cb = [&](unique_ptr<DataChunk> chunk) -> bool {
          if (DebugTimingsEnabled() && !first_chunk_logged) {
            DebugTiming("ExecuteStreaming first row", worker_start);
            first_chunk_logged = true;
          }
          return EnqueueChunk(std::move(chunk));
        };

        if (use_arrow_rest) {
          PowerBIArrowRequest arrow_req;
          arrow_req.host = bind_config.endpoint.host;
          arrow_req.workspace_id = bind_target.workspace_id;
          arrow_req.dataset_id = bind_target.dataset_id;
          arrow_req.aad_token = power_bi_aad_token;
          arrow_req.statement = request.statement;
          arrow_req.effective_user_name = request.effective_user_name;
          arrow_req.timeout_ms = request.timeout_ms;
          string fallback_reason;
          const std::vector<XmlaColumn> *expected_ptr =
              single_pass_schema ? nullptr : &columns;
          auto arrow_res = ExecutePowerBIArrowStreaming(
              *arrow_http, arrow_req, single_pass_schema, on_schema_cb,
              on_chunk_cb, stopped, fallback_reason, expected_ptr);
          if (arrow_res == PowerBIArrowResult::OK) {
            finish_worker = true;
            continue;
          }
          if (stop_requested.load(std::memory_order_acquire)) {
            finish_worker = true;
            continue;
          }
          if (DebugTimingsEnabled()) {
            std::fprintf(stderr,
                         "[pbi_scanner] Arrow REST unavailable (%s); falling "
                         "back to XMLA sx_xpress\n",
                         fallback_reason.c_str());
          }
          // Lazily resolve XMLA cluster + MWC token for fallback.
          string prefetched_mwc;
          PowerBIResolvedTarget full_target = bind_target;
          if (full_target.aixl_url.empty()) {
            full_target = ResolvePowerBITarget(
                bind_config.endpoint, bind_config.initial_catalog,
                power_bi_aad_token, request.timeout_ms, &prefetched_mwc, false);
            StoreCachedTarget(bind_config, full_target, principal_scope);
          }
          string x_cat;
          string x_scheme = "Bearer";
          string x_tok = power_bi_aad_token;
          ApplyXmlaAuthForResolvedPowerBiTarget(
              bind_config, full_target, power_bi_aad_token, principal_scope,
              request.timeout_ms, x_cat, x_scheme, x_tok, prefetched_mwc);
          if (x_cat.empty()) {
            x_cat = full_target.internal_catalog;
          }
          {
            std::lock_guard<std::mutex> guard(lock);
            bind_target = full_target;
            request.url = full_target.aixl_url;
            request.catalog = x_cat;
            request.auth_scheme = x_scheme;
            request.access_token = x_tok;
            request.xmla_server = full_target.core_server_name;
            request.xmla_workspace_id = full_target.workspace_id;
            use_arrow_rest = false;
          }
          continue;
        }

        const std::vector<XmlaColumn> *known_ptr =
            single_pass_schema ? nullptr : &columns;
        executor->ExecuteStreamingDirect(request, known_ptr, single_pass_schema,
                                         on_schema_cb, on_chunk_cb, stopped);
        finish_worker = true;
      } catch (const Exception &ex) {
        if (bind_config.desktop_port) {
          std::lock_guard<std::mutex> guard(lock);
          error = ErrorData(ex).RawMessage();
          break;
        }
        if (!published_schema && produced_rows == 0 && !retried_mwc_execute &&
            IsMwcXmlaUnauthorized(request.auth_scheme, ex.what()) &&
            !power_bi_aad_token.empty() &&
            !bind_target.capacity_object_id.empty()) {
          retried_mwc_execute = true;
          if (DebugTimingsEnabled()) {
            std::fprintf(stderr, "[pbi_scanner] MWC XMLA execute returned 401; "
                                 "refreshing AS token and retrying once\n");
          }
          auto fresh_token = GeneratePowerBIXmlaToken(
              bind_config.endpoint, bind_target, power_bi_aad_token,
              request.timeout_ms, true);
          {
            std::lock_guard<std::mutex> guard(lock);
            request.access_token = std::move(fresh_token);
          }
          {
            std::lock_guard<std::mutex> exec_guard(executor_lock);
            executor = make_uniq<XmlaExecutor>(request.timeout_ms);
          }
          continue;
        }
        if (!published_schema && produced_rows == 0 &&
            !retried_legacy_bearer_execute &&
            IsMwcXmlaUnauthorized(request.auth_scheme, ex.what()) &&
            !power_bi_aad_token.empty() &&
            !bind_target.capacity_object_id.empty()) {
          retried_legacy_bearer_execute = true;
          try {
            if (DebugTimingsEnabled()) {
              std::fprintf(stderr,
                           "[pbi_scanner] MWC XMLA execute returned 401; "
                           "retrying legacy Bearer XMLA path\n");
            }
            auto legacy_url = ResolveLegacyPowerBIXmlaUrl(
                bind_config.endpoint, bind_target, power_bi_aad_token,
                request.timeout_ms);
            {
              std::lock_guard<std::mutex> guard(lock);
              bind_target.aixl_url = legacy_url;
              bind_target.core_server_name.clear();
              request.url = legacy_url;
              request.catalog = bind_target.internal_catalog;
              request.auth_scheme = "Bearer";
              request.access_token = power_bi_aad_token;
              request.xmla_server.clear();
            }
            {
              std::lock_guard<std::mutex> exec_guard(executor_lock);
              executor = make_uniq<XmlaExecutor>(request.timeout_ms);
            }
            continue;
          } catch (const Exception &retry_ex) {
            std::lock_guard<std::mutex> guard(lock);
            error = retry_ex.what();
          } catch (const std::exception &retry_ex) {
            std::lock_guard<std::mutex> guard(lock);
            error = retry_ex.what();
          }
          InvalidateCachedSchema(bind_target, request.statement,
                                 request.effective_user_name, false,
                                 principal_scope, request.read_only);
          if (!bind_config.is_direct_xmla) {
            InvalidateCachedTarget(bind_config, principal_scope);
          }
          finish_worker = true;
          continue;
        }
        bool is_http_401 =
            StringUtil::Lower(ex.what()).find("http 401") != string::npos;
        if (!is_http_401) {
          InvalidateCachedSchema(bind_target, request.statement,
                                 request.effective_user_name, use_arrow_rest,
                                 principal_scope, request.read_only);
          if (!bind_config.is_direct_xmla) {
            InvalidateCachedTarget(bind_config, principal_scope);
          }
        }
        std::lock_guard<std::mutex> guard(lock);
        error = ex.what();
        finish_worker = true;
      } catch (const std::exception &ex) {
        if (!bind_config.desktop_port) {
          bool is_http_401 =
              StringUtil::Lower(ex.what()).find("http 401") != string::npos;
          if (!is_http_401) {
            InvalidateCachedSchema(bind_target, request.statement,
                                   request.effective_user_name, use_arrow_rest,
                                   principal_scope, request.read_only);
            if (!bind_config.is_direct_xmla) {
              InvalidateCachedTarget(bind_config, principal_scope);
            }
          }
        }
        std::lock_guard<std::mutex> guard(lock);
        error = ex.what();
        finish_worker = true;
      }
    }
    if (DebugTimingsEnabled()) {
      auto exec_origin =
          (single_pass_schema && claimed) ? claimed_at : worker_start;
      DebugTiming("ExecuteStreaming total", exec_origin);
      std::fprintf(stderr, "[pbi_scanner] dax_query rows: %llu\n",
                   static_cast<unsigned long long>(produced_rows));
    }
    {
      std::lock_guard<std::mutex> guard(lock);
      finished = true;
    }
#if PBI_SUPPORTS_BACKGROUND_THREADS
    condition.notify_all();
#endif
  }

  PowerBIConnectionConfig bind_config;
  PowerBIResolvedTarget bind_target;
  string power_bi_aad_token;
  string principal_scope;
  XmlaRequest request;
  std::vector<XmlaColumn> columns;
  vector<LogicalType> column_types;
  bool single_pass_schema = false;
  bool use_arrow_rest = false;

  std::mutex executor_lock;
  std::unique_ptr<XmlaExecutor> executor;
  std::shared_ptr<HttpClient> arrow_http;
  std::mutex lock;
  std::condition_variable condition;
  std::deque<unique_ptr<DataChunk>> chunks;
#if PBI_SUPPORTS_BACKGROUND_THREADS
  std::thread worker;
#endif
  string error;
  bool schema_ready = false;
  bool claimed = false;
  bool expired_before_claim = false;
  bool finished = false;
  std::atomic<bool> stop_requested{false};
  idx_t max_buffered_chunks = 32;
  idx_t produced_rows = 0;
};

struct DaxQueryBindData : public TableFunctionData {
  DaxQueryBindData(PowerBIConnectionConfig config_p,
                   std::vector<XmlaColumn> columns_p, string dax_text_p,
                   int64_t timeout_ms_p)
      : config(std::move(config_p)), columns(std::move(columns_p)),
        dax_text(std::move(dax_text_p)), timeout_ms(timeout_ms_p) {}

  DaxQueryBindData(const DaxQueryBindData &other)
      : config(other.config), target(other.target), columns(other.columns),
        dax_text(other.dax_text), xmla_catalog(other.xmla_catalog),
        xmla_auth_scheme(other.xmla_auth_scheme),
        access_token(other.access_token),
        power_bi_aad_token(other.power_bi_aad_token),
        principal_scope(other.principal_scope),
        effective_user_name(other.effective_user_name),
        timeout_ms(other.timeout_ms), use_arrow_rest(other.use_arrow_rest),
        dax_pushdown_enabled(other.dax_pushdown_enabled),
        pushed_limit(other.pushed_limit), scalar_count(other.scalar_count),
        scalar_count_predicates(other.scalar_count_predicates),
        parallel_partitions(other.parallel_partitions),
        partition_column(other.partition_column) {
    // Never share a live single-pass stream across plan copies (CTE/etc.);
    // copies use the cached schema and open a fresh Content=Data stream.
  }

  ~DaxQueryBindData() override {
    if (single_pass_session) {
      // If Init never claimed this session (EXPLAIN / DESCRIBE / aborted bind),
      // stop the pre-opened stream immediately.
      if (single_pass_session.use_count() == 1) {
        single_pass_session->Stop();
      }
    }
  }

  unique_ptr<FunctionData> Copy() const override {
    return make_uniq<DaxQueryBindData>(*this);
  }

  bool Equals(const FunctionData &other_p) const override {
    auto &other = other_p.Cast<DaxQueryBindData>();
    return config.raw == other.config.raw &&
           target.aixl_url == other.target.aixl_url &&
           dax_text == other.dax_text && xmla_catalog == other.xmla_catalog &&
           xmla_auth_scheme == other.xmla_auth_scheme &&
           access_token == other.access_token &&
           power_bi_aad_token == other.power_bi_aad_token &&
           effective_user_name == other.effective_user_name &&
           timeout_ms == other.timeout_ms &&
           use_arrow_rest == other.use_arrow_rest &&
           dax_pushdown_enabled == other.dax_pushdown_enabled &&
           pushed_limit == other.pushed_limit &&
           scalar_count == other.scalar_count &&
           scalar_count_predicates == other.scalar_count_predicates &&
           parallel_partitions == other.parallel_partitions &&
           partition_column == other.partition_column;
  }

  bool SupportStatementCache() const override { return false; }

  PowerBIConnectionConfig config;
  PowerBIResolvedTarget target;
  std::vector<XmlaColumn> columns;
  string dax_text;
  string xmla_catalog;
  string xmla_auth_scheme;
  //! XMLA Authorization token (MWC AS token or Azure AD Bearer).
  string access_token;
  //! Azure AD token used for Power BI REST + generateastoken (MWC refresh).
  string power_bi_aad_token;
  //! Hashed principal scope used for isolating metadata/schema caches.
  string principal_scope;
  string effective_user_name;
  int64_t timeout_ms;
  bool use_arrow_rest = false;
  bool dax_pushdown_enabled = true;
  int64_t pushed_limit = -1;
  bool scalar_count = false;
  std::vector<std::string> scalar_count_predicates;
  int64_t parallel_partitions = 1;
  string partition_column;
  //! Populated on cold native single-pass Content=SchemaData bind; claimed once
  //! by DaxQueryInit so zero second XMLA Execute round-trip is needed.
  mutable std::shared_ptr<DaxStreamSession> single_pass_session;
};

struct LocalFilterSpec {
  vector<idx_t> scan_col_indexes;
  unique_ptr<Expression> expr;
  bool only_for_fallback = false;
};

static std::shared_ptr<DaxStreamSession> CreateStreamSessionForStatement(
    const DaxQueryBindData &bind_data, const string &statement,
    const std::vector<XmlaColumn> &fetch_columns, bool single_pass_schema,
    bool force_xmla = false) {
  XmlaRequest request;
  request.url = bind_data.target.aixl_url;
  request.catalog = bind_data.xmla_catalog;
  request.auth_scheme = bind_data.xmla_auth_scheme;
  request.access_token = bind_data.access_token;
  request.xmla_server = bind_data.target.core_server_name;
  request.xmla_workspace_id = bind_data.target.workspace_id;
  request.statement = statement;
  request.effective_user_name = bind_data.effective_user_name;
  request.timeout_ms = bind_data.timeout_ms;
  request.read_only = bind_data.config.endpoint.read_only;

  bool use_arrow = bind_data.use_arrow_rest && !force_xmla;
  if (force_xmla && request.url.empty() && !bind_data.config.is_direct_xmla &&
      !bind_data.config.desktop_port) {
    // Arrow-only bind without XMLA cluster resolved yet: stay on Arrow REST.
    use_arrow = bind_data.use_arrow_rest;
  }

  auto sess = std::make_shared<DaxStreamSession>(
      bind_data.config, bind_data.target, bind_data.power_bi_aad_token,
      bind_data.principal_scope, std::move(request), fetch_columns,
      single_pass_schema, use_arrow);
  sess->Start();
  return sess;
}

static std::vector<std::vector<Value>>
RunTinyDaxProbeSync(ClientContext &context, const DaxQueryBindData &bind_data,
                    const string &probe_dax, bool &truncated_out,
                    idx_t max_rows = 4096) {
  truncated_out = false;
  auto probe_start = std::chrono::steady_clock::now();
  bool prefer_xmla = !bind_data.use_arrow_rest;
  auto sess = CreateStreamSessionForStatement(
      bind_data, probe_dax, std::vector<XmlaColumn>(), true, prefer_xmla);
  auto cols = sess->WaitForSchema(context);
  sess->TryClaim();
  std::vector<std::vector<Value>> rows;
  unique_ptr<DataChunk> chunk;
  while (sess->PopChunk(chunk, context)) {
    if (!chunk || chunk->size() == 0) {
      continue;
    }
    for (idx_t r = 0; r < chunk->size(); r++) {
      if (rows.size() >= max_rows) {
        truncated_out = true;
        sess->Stop();
        DebugTiming("ParallelPartitionProbe", probe_start);
        return rows;
      }
      std::vector<Value> row;
      row.reserve(chunk->ColumnCount());
      for (idx_t c = 0; c < chunk->ColumnCount(); c++) {
        row.push_back(chunk->GetValue(c, r));
      }
      rows.push_back(std::move(row));
    }
  }
  sess->Stop();
  DebugTiming("ParallelPartitionProbe", probe_start);
  return rows;
}

template <typename FilterSet, typename Fn>
auto ForEachColumnFilterImpl(const FilterSet &filters, Fn &&fn, int)
    -> decltype(filters.ColumnFilters(), void()) {
  for (const auto &entry : filters.ColumnFilters()) {
    if (!fn(entry.GetIndex(), entry.Filter())) {
      return;
    }
  }
}

template <typename FilterSet, typename Fn>
void ForEachColumnFilterImpl(const FilterSet &filters, Fn &&fn, long) {
  for (const auto &entry : filters) {
    if (!fn(entry.GetIndex(), entry.Filter())) {
      return;
    }
  }
}

template <typename Filter>
auto GetFilterColumnIndexesImpl(const Filter &filter, int)
    -> decltype(filter.GetColumnIndexes()) {
  return filter.GetColumnIndexes();
}

template <typename Filter>
const vector<ProjectionIndex> &GetFilterColumnIndexesImpl(const Filter &filter,
                                                          long) {
  return filter.column_indexes;
}

template <typename BindDataPtr>
auto GetMutableFunctionDataImpl(BindDataPtr &ptr, int)
    -> decltype(&ptr.write()) {
  return ptr ? &ptr.write() : nullptr;
}

template <typename BindDataPtr>
FunctionData *GetMutableFunctionDataImpl(BindDataPtr &ptr, long) {
  return ptr.get();
}

static void ExtractTableFiltersForDax(
    const TableFilterSet &filters, const vector<column_t> &column_ids,
    const std::vector<XmlaColumn> &bound_columns,
    const ParsedDaxStatement &parsed, bool pushdown_enabled,
    std::vector<std::string> &dax_predicates_out,
    std::vector<LocalFilterSpec> &local_filters_out,
    bool &all_required_exact_out) {
  all_required_exact_out = true;

  ForEachColumnFilterImpl(
      filters,
      [&](ProjectionIndex scan_col_pidx, const TableFilter &tf) -> bool {
        idx_t scan_col_idx = scan_col_pidx;
        if (scan_col_idx >= column_ids.size()) {
          return true;
        }
        if (tf.filter_type == TableFilterType::LEGACY_OPTIONAL_FILTER) {
          return true;
        }
        column_t bidx = column_ids[scan_col_idx];
        if (bidx >= bound_columns.size()) {
          return true;
        }
        const auto &col = bound_columns[bidx];
        unique_ptr<Expression> expr;
        if (tf.filter_type == TableFilterType::EXPRESSION_FILTER) {
          auto &ef = tf.Cast<ExpressionFilter>();
          if (!ef.expr) {
            return true;
          }
          expr = ef.expr->Copy();
        } else {
          auto converted =
              ExpressionFilter::FromTableFilter(tf, col.duckdb_type);
          if (!converted || !converted->expr) {
            return true;
          }
          expr = std::move(converted->expr);
        }
        if (ExpressionFilter::IsOptionalExpression(*expr)) {
          return true;
        }

        bool is_exact = false;
        std::string dax_pred;
        if (pushdown_enabled && parsed.rewritable && !parsed.has_order_by) {
          std::string col_ref;
          if (TryBuildDaxColumnRef(col.name, parsed, col_ref)) {
            dax_pred = TryTranslateFilterExprToDax(*expr, col_ref,
                                                   col.duckdb_type, is_exact);
          }
        }
        if (!dax_pred.empty()) {
          dax_predicates_out.push_back(std::move(dax_pred));
        }
        if (!is_exact) {
          all_required_exact_out = false;
        }
        LocalFilterSpec spec;
        spec.scan_col_indexes = {scan_col_idx};
        spec.expr = std::move(expr);
        spec.only_for_fallback = is_exact;
        local_filters_out.push_back(std::move(spec));
        return true;
      },
      0);

  for (const auto &mf : filters.GetMultiColumnFilters()) {
    if (!mf || mf->filter_type != TableFilterType::EXPRESSION_FILTER) {
      continue;
    }
    auto &ef = mf->Cast<ExpressionFilter>();
    if (!ef.expr || ExpressionFilter::IsOptionalExpression(*ef.expr)) {
      continue;
    }
    all_required_exact_out = false;
    LocalFilterSpec spec;
    const auto &ef_col_indexes = GetFilterColumnIndexesImpl(ef, 0);
    spec.scan_col_indexes.reserve(ef_col_indexes.size());
    for (auto pi : ef_col_indexes) {
      spec.scan_col_indexes.push_back(pi);
    }
    spec.expr = ef.expr->Copy();
    spec.only_for_fallback = false;
    local_filters_out.push_back(std::move(spec));
  }
}

struct DaxQueryGlobalState : public GlobalTableFunctionState {
  DaxQueryGlobalState(ClientContext &context, const DaxQueryBindData &bind_data,
                      TableFunctionInitInput &input)
      : column_ids(input.column_ids), projection_ids(input.projection_ids) {
    // Output column mapping: each output slot o refers to scan_col_idx in
    // column_ids.
    if (!projection_ids.empty()) {
      output_scan_cols = projection_ids;
    } else {
      output_scan_cols.resize(column_ids.size());
      for (idx_t i = 0; i < column_ids.size(); i++) {
        output_scan_cols[i] = i;
      }
    }

    bool pushdown_allowed =
        bind_data.dax_pushdown_enabled && !bind_data.config.desktop_port;
    auto parsed = ParseSingleEvaluateDax(bind_data.dax_text);

    std::vector<std::string> dax_predicates;
    bool all_required_exact = true;
    if (bind_data.scalar_count) {
      dax_predicates = bind_data.scalar_count_predicates;
    } else if (input.filters && input.filters->HasFilters()) {
      ExtractTableFiltersForDax(*input.filters, column_ids, bind_data.columns,
                                parsed, pushdown_allowed, dax_predicates,
                                local_filters, all_required_exact);
    }

    if (pushdown_allowed) {
      plan = BuildDaxPushdownPlan(bind_data.dax_text, bind_data.columns,
                                  column_ids, projection_ids, dax_predicates,
                                  all_required_exact, bind_data.pushed_limit,
                                  bind_data.scalar_count);
    } else {
      plan.effective_dax = bind_data.dax_text;
      plan.fetch_columns = bind_data.columns;
      plan.col_id_to_fetch_idx.resize(column_ids.size());
      for (idx_t i = 0; i < column_ids.size(); i++) {
        plan.col_id_to_fetch_idx[i] = (column_ids[i] < bind_data.columns.size())
                                          ? column_ids[i]
                                          : DConstants::INVALID_INDEX;
      }
    }

    // If filter pushdown did not rewrite the DAX, all local filters must run.
    if (!plan.filter_pushed) {
      for (auto &lf : local_filters) {
        lf.only_for_fallback = false;
      }
    }

    if (DebugTimingsEnabled() && plan.rewrote_dax) {
      std::fprintf(
          stderr,
          "[pbi_scanner] DAX pushdown active (proj=%d, filter=%d, limit=%d, "
          "count=%d, fetch_cols=%llu/%llu)\n",
          plan.projection_pushed ? 1 : 0, plan.filter_pushed ? 1 : 0,
          plan.limit_pushed ? 1 : 0, plan.scalar_count_pushed ? 1 : 0,
          static_cast<unsigned long long>(plan.fetch_columns.size()),
          static_cast<unsigned long long>(bind_data.columns.size()));
    }

    // Phase 5: Parallel Partitioned / Sliced Execution when configured.
#if PBI_SUPPORTS_BACKGROUND_THREADS
    if (bind_data.parallel_partitions > 1 && !bind_data.scalar_count &&
        bind_data.pushed_limit < 0 && !bind_data.config.desktop_port &&
        parsed.rewritable && !parsed.has_order_by) {
      TryInitializeParallelPartitions(context, bind_data, parsed,
                                      dax_predicates, all_required_exact);
    }
#endif

    if (is_parallel) {
      if (bind_data.single_pass_session) {
        bind_data.single_pass_session->Stop();
      }
      return;
    }

    // Serial execution path: reuse single-pass session ONLY when DAX was not
    // rewritten!
    if (!plan.rewrote_dax && bind_data.single_pass_session &&
        bind_data.single_pass_session->TryClaim()) {
      serial_session = bind_data.single_pass_session;
      return;
    }
    if (bind_data.single_pass_session) {
      bind_data.single_pass_session->Stop();
    }

    // Scalar COUNT(*) returns 1 tiny row: prefer low-latency direct XMLA when
    // already bound for XMLA.
    bool force_xmla = bind_data.scalar_count && !bind_data.use_arrow_rest;
    serial_session = CreateStreamSessionForStatement(
        bind_data, plan.effective_dax, plan.fetch_columns, false, force_xmla);
  }

  ~DaxQueryGlobalState() override {
    if (serial_session) {
      serial_session->Stop();
    }
    for (auto &sess : partition_sessions) {
      if (sess) {
        sess->Stop();
      }
    }
  }

  idx_t MaxThreads() const override {
    return is_parallel ? partition_sessions.size() : 1;
  }

  vector<column_t> column_ids;
  vector<idx_t> projection_ids;
  vector<idx_t> output_scan_cols;
  DaxPushdownPlan plan;
  std::vector<LocalFilterSpec> local_filters;

  std::shared_ptr<DaxStreamSession> serial_session;
  std::atomic<bool> serial_claimed{false};

  bool is_parallel = false;
  std::vector<std::shared_ptr<DaxStreamSession>> partition_sessions;
  std::atomic<idx_t> next_partition{0};

private:
  void TryInitializeParallelPartitions(
      ClientContext &context, const DaxQueryBindData &bind_data,
      const ParsedDaxStatement &parsed,
      const std::vector<std::string> &base_dax_predicates,
      bool all_required_exact) {
    idx_t part_col_idx =
        FindPartitionColumnIndex(bind_data.columns, bind_data.partition_column);
    if (part_col_idx == DConstants::INVALID_INDEX ||
        part_col_idx >= bind_data.columns.size()) {
      return;
    }
    const auto &part_col = bind_data.columns[part_col_idx];
    std::string col_ref;
    if (!TryBuildDaxColumnRef(part_col.name, parsed, col_ref)) {
      return;
    }
    bool is_range = ColumnTypeSupportsRangePartition(part_col.duckdb_type);
    bool is_cat = ColumnTypeSupportsCategoricalPartition(part_col.duckdb_type);
    if (!is_range && !is_cat) {
      return;
    }
    bool col_is_qualified = (!col_ref.empty() && col_ref.front() == '\'');

    // Build probe query over the filtered source expression if predicates exist
    string probe_source_dax = bind_data.dax_text;
    if (!base_dax_predicates.empty() && !col_is_qualified) {
      std::string combined;
      for (idx_t i = 0; i < base_dax_predicates.size(); i++) {
        if (i > 0) {
          combined += " && ";
        }
        combined += "(" + base_dax_predicates[i] + ")";
      }
      auto filtered = BuildPartitionedSliceDax(bind_data.dax_text, combined,
                                               parsed.is_base_table);
      if (!filtered.empty()) {
        probe_source_dax = std::move(filtered);
      }
    }

    auto probe_dax = BuildPartitionProbeDax(probe_source_dax, col_ref, is_range,
                                            col_is_qualified);
    if (probe_dax.empty()) {
      return;
    }

    std::vector<std::string> slice_preds;
    try {
      bool probe_truncated = false;
      auto rows =
          RunTinyDaxProbeSync(context, bind_data, probe_dax, probe_truncated);
      if (is_range) {
        if (!rows.empty() && rows[0].size() >= 3) {
          int64_t blanks = rows[0][2].IsNull()
                               ? 0
                               : rows[0][2]
                                     .DefaultCastAs(LogicalType::BIGINT)
                                     .GetValue<int64_t>();
          slice_preds = BuildNumericRangePredicates(
              col_ref, part_col.duckdb_type, rows[0][0], rows[0][1], blanks,
              static_cast<idx_t>(bind_data.parallel_partitions));
        }
      } else {
        if (probe_truncated) {
          if (DebugTimingsEnabled()) {
            std::fprintf(stderr,
                         "[pbi_scanner] categorical partition column has >4096 "
                         "distinct values; falling back to single stream\n");
          }
          return;
        }
        std::vector<std::string> distinct_vals;
        bool has_blank = false;
        distinct_vals.reserve(rows.size());
        for (const auto &r : rows) {
          if (r.empty() || r[0].IsNull()) {
            has_blank = true;
            continue;
          }
          auto s = r[0].ToString();
          if (s.empty()) {
            has_blank = true;
          } else {
            distinct_vals.push_back(std::move(s));
          }
        }
        slice_preds = BuildCategoricalSlicePredicates(
            col_ref, distinct_vals, has_blank,
            static_cast<idx_t>(bind_data.parallel_partitions));
      }
    } catch (const InterruptException &) {
      throw;
    } catch (const Exception &ex) {
      if (DebugTimingsEnabled()) {
        std::fprintf(stderr,
                     "[pbi_scanner] parallel partition probe failed (%s); "
                     "falling back to single stream\n",
                     ex.what());
      }
      return;
    }

    if (slice_preds.size() <= 1) {
      return;
    }

    // Build per-slice plans (combining projection + WHERE predicates + slice
    // predicate) and eagerly start all slice HTTP streams in parallel!
    std::vector<DaxPushdownPlan> slice_plans;
    slice_plans.reserve(slice_preds.size());
    for (const auto &sp : slice_preds) {
      auto combined_preds = base_dax_predicates;
      combined_preds.push_back(sp);
      DaxPushdownPlan splan;
      if (bind_data.dax_pushdown_enabled) {
        splan = BuildDaxPushdownPlan(bind_data.dax_text, bind_data.columns,
                                     column_ids, projection_ids, combined_preds,
                                     all_required_exact, -1, false);
      } else {
        splan = plan;
        splan.effective_dax = BuildPartitionedSliceDax(bind_data.dax_text, sp,
                                                       parsed.is_base_table);
        splan.rewrote_dax = !splan.effective_dax.empty();
      }
      if (splan.effective_dax.empty()) {
        return;
      }
      slice_plans.push_back(std::move(splan));
    }

    // Every slice shares identical fetch_columns & col_id_to_fetch_idx.
    plan = slice_plans[0];
    partition_sessions.reserve(slice_plans.size());
    for (const auto &sp : slice_plans) {
      partition_sessions.push_back(CreateStreamSessionForStatement(
          bind_data, sp.effective_dax, plan.fetch_columns, false, false));
    }
    is_parallel = true;
    if (DebugTimingsEnabled()) {
      std::fprintf(
          stderr,
          "[pbi_scanner] Parallel execution active: %llu concurrent partitions "
          "on %s (%s)\n",
          static_cast<unsigned long long>(partition_sessions.size()),
          col_ref.c_str(), is_range ? "range" : "categorical");
    }
  }
};

struct CompiledLocalFilter {
  vector<idx_t> scan_col_indexes;
  ExpressionExecutor executor;
  bool only_for_fallback = false;

  CompiledLocalFilter(ClientContext &context, const LocalFilterSpec &spec)
      : scan_col_indexes(spec.scan_col_indexes), executor(context),
        only_for_fallback(spec.only_for_fallback) {
    executor.AddExpression(*spec.expr);
  }
};

struct DaxQueryLocalState : public LocalTableFunctionState {
  DaxQueryLocalState(ClientContext &context,
                     const DaxQueryGlobalState &global_state) {
    compiled_filters.reserve(global_state.local_filters.size());
    for (const auto &spec : global_state.local_filters) {
      compiled_filters.push_back(make_uniq<CompiledLocalFilter>(context, spec));
    }
  }

  ~DaxQueryLocalState() override {
    if (fallback_session) {
      fallback_session->Stop();
    }
  }

  std::shared_ptr<DaxStreamSession> active_session;
  std::shared_ptr<DaxStreamSession> fallback_session;
  std::vector<unique_ptr<CompiledLocalFilter>> compiled_filters;
  bool in_fallback = false;
  bool emitted_any_rows = false;
  bool finished = false;
};

static string
ResolveEffectiveUserName(const PowerBIConnectionConfig &config,
                         const named_argument_map_t &named_parameters) {
  auto value =
      GetOptionalNamedParameter(named_parameters, "effective_user_name");
  if (!value.empty()) {
    return value;
  }
  return Trimmed(config.effective_user_name);
}

static int64_t ResolveTimeoutMs(const PowerBIConnectionConfig &config,
                                const named_argument_map_t &named_parameters) {
  if (HasNonNullNamedParameter(named_parameters, "timeout_ms")) {
    auto entry = named_parameters.find("timeout_ms");
    auto timeout_ms = entry->second.GetValue<int64_t>();
    if (timeout_ms <= 0) {
      throw InvalidInputException("timeout_ms must be greater than zero");
    }
    return timeout_ms;
  }
  if (config.has_timeout_ms) {
    return config.timeout_ms;
  }
  return 300000;
}

static int64_t
ResolveSchemaProbeRows(const named_argument_map_t &named_parameters) {
  if (HasNonNullNamedParameter(named_parameters, "schema_probe_rows")) {
    auto entry = named_parameters.find("schema_probe_rows");
    auto row_limit = entry->second.GetValue<int64_t>();
    if (row_limit < 0) {
      throw InvalidInputException("schema_probe_rows must be zero or greater");
    }
    return row_limit;
  }
  auto *raw_value = std::getenv("PBI_SCANNER_SCHEMA_PROBE_ROWS");
  if (!raw_value || !*raw_value) {
    return DEFAULT_SCHEMA_PROBE_ROWS;
  }
  try {
    auto row_limit = std::stoll(raw_value);
    if (row_limit < 0) {
      return DEFAULT_SCHEMA_PROBE_ROWS;
    }
    return row_limit;
  } catch (const std::exception &) {
    return DEFAULT_SCHEMA_PROBE_ROWS;
  }
}

static void RegisterCommonDaxNamedParameters(TableFunction &function) {
  function.GetSignature().WithTypedKwargs("options", [](TypedKwargs &kwargs) {
    kwargs.Add("auth_mode", LogicalType::VARCHAR);
    kwargs.Add("access_token", LogicalType::VARCHAR);
    kwargs.Add("secret_name", LogicalType::VARCHAR);
    kwargs.Add("tenant_id", LogicalType::VARCHAR);
    kwargs.Add("client_id", LogicalType::VARCHAR);
    kwargs.Add("client_secret", LogicalType::VARCHAR);
    kwargs.Add("effective_user_name", LogicalType::VARCHAR);
    kwargs.Add("timeout_ms", LogicalType::BIGINT);
    kwargs.Add("schema_probe_rows", LogicalType::BIGINT);
    kwargs.Add("normalize_dax_column_names", LogicalType::BOOLEAN);
  });
}

static bool IsMwcXmlaUnauthorized(const string &xmla_auth_scheme,
                                  const string &message) {
  return xmla_auth_scheme == "MwcToken" &&
         StringUtil::Lower(message).find("http 401") != string::npos;
}

static void FallbackToLegacyBearerXmla(const PowerBIConnectionConfig &config,
                                       PowerBIResolvedTarget &target,
                                       const string &access_token,
                                       int64_t timeout_ms, string &xmla_catalog,
                                       string &xmla_auth_scheme,
                                       string &xmla_access_token) {
  target.aixl_url = ResolveLegacyPowerBIXmlaUrl(config.endpoint, target,
                                                access_token, timeout_ms);
  target.core_server_name.clear();
  xmla_catalog = target.internal_catalog;
  xmla_auth_scheme = "Bearer";
  xmla_access_token = access_token;
}

//! Sets catalog, auth scheme, and token for a resolved Power BI target (not
//! direct XMLA). Capacity-backed targets use dataset catalog + MWC token.
static void ApplyXmlaAuthForResolvedPowerBiTarget(
    const PowerBIConnectionConfig &config, PowerBIResolvedTarget &target,
    const string &access_token, const string &principal_scope,
    int64_t timeout_ms, string &xmla_catalog, string &xmla_auth_scheme,
    string &xmla_access_token, const string &prefetched_mwc_token = string()) {
  if (!target.capacity_object_id.empty()) {
    xmla_catalog = target.dataset_name;
    if (!prefetched_mwc_token.empty()) {
      xmla_access_token = prefetched_mwc_token;
    } else {
      auto prev_redirect = target.generate_as_token_url;
      auto xmla_token_start = std::chrono::steady_clock::now();
      xmla_access_token = GeneratePowerBIXmlaToken(config.endpoint, target,
                                                   access_token, timeout_ms);
      DebugTiming("GeneratePowerBIXmlaToken", xmla_token_start);
      if (target.generate_as_token_url != prev_redirect &&
          !target.generate_as_token_url.empty()) {
        StoreCachedTarget(config, target, principal_scope);
      }
    }
    xmla_auth_scheme = "MwcToken";
  } else {
    xmla_catalog = target.internal_catalog;
    xmla_auth_scheme = "Bearer";
    xmla_access_token = access_token;
  }
}

//! Full retry is only for SOAP fault-style probe failures (TOPN may be
//! rejected). Transport, HTTP, and interrupts must not trigger a second probe.
static bool LimitedSchemaProbeFailureAllowsFullRetry(const Exception &ex) {
  auto msg = StringUtil::Lower(string(ex.what()));
  if (msg.find("request failed") != string::npos) {
    return false;
  }
  if (msg.find("xmla schema probe http") != string::npos) {
    return false;
  }
  return msg.find("xmla schema probe failed") != string::npos;
}

static bool TryRecoverFromProbeFailure(
    const string &message, const PowerBIConnectionConfig &config,
    PowerBIResolvedTarget &target, bool &target_from_cache,
    const string &power_bi_aad_token, const string &principal_scope,
    int64_t timeout_ms, string &xmla_catalog, string &xmla_auth_scheme,
    string &xmla_access_token,
    const std::function<std::vector<XmlaColumn>()> &probe_schema_with_fallback,
    std::vector<XmlaColumn> &columns) {
  if (IsMwcXmlaUnauthorized(xmla_auth_scheme, message)) {
    FallbackToLegacyBearerXmla(config, target, power_bi_aad_token, timeout_ms,
                               xmla_catalog, xmla_auth_scheme,
                               xmla_access_token);
    columns = probe_schema_with_fallback();
    return true;
  }
  if (config.is_direct_xmla || !target_from_cache) {
    return false;
  }
  InvalidateCachedTarget(config, principal_scope);
  target_from_cache = false;
  string prefetched_mwc_token;
  auto resolver_start = std::chrono::steady_clock::now();
  target = ResolvePowerBITarget(config.endpoint, config.initial_catalog,
                                power_bi_aad_token, timeout_ms,
                                &prefetched_mwc_token);
  DebugTiming("ResolvePowerBITarget retry", resolver_start);
  StoreCachedTarget(config, target, principal_scope);
  ApplyXmlaAuthForResolvedPowerBiTarget(
      config, target, power_bi_aad_token, principal_scope, timeout_ms,
      xmla_catalog, xmla_auth_scheme, xmla_access_token, prefetched_mwc_token);
  columns = probe_schema_with_fallback();
  return true;
}

static unique_ptr<DaxQueryBindData>
BindDaxSource(ClientContext &context, PowerBIConnectionConfig config,
              string dax_text, const named_argument_map_t &named_parameters) {
  if (config.desktop_port) {
    Value allowed;
    if (!context.TryGetCurrentSetting("enable_external_access", allowed) ||
        !allowed.GetValue<bool>()) {
      throw PermissionException("Power BI Desktop requires external access");
    }
    if (!config.secret_name.empty() || !config.effective_user_name.empty()) {
      throw InvalidInputException("Power BI Desktop uses the current Windows "
                                  "account; omit Secret and EffectiveUserName");
    }
    for (auto key : {"auth_mode", "access_token", "secret_name", "tenant_id",
                     "client_id", "client_secret", "effective_user_name"}) {
      if (HasNonNullNamedParameter(named_parameters, key)) {
        throw InvalidInputException(
            "Power BI Desktop uses the current Windows account; omit %s", key);
      }
    }
    auto timeout = ResolveTimeoutMs(config, named_parameters);
    auto probe = BuildLimitedDaxSchemaProbe(
        dax_text, ResolveSchemaProbeRows(named_parameters));
    auto columns = QueryDesktop(
        config, probe, timeout, nullptr, nullptr,
        [&]() { return context.IsInterrupted(); },
        probe == dax_text ? nullptr : &dax_text);
    auto data = make_uniq<DaxQueryBindData>(
        std::move(config), std::move(columns), std::move(dax_text), timeout);
    data->dax_pushdown_enabled = false;
    data->parallel_partitions = 1;
    return data;
  }
  auto bind_start = std::chrono::steady_clock::now();
  auto access_token_start = std::chrono::steady_clock::now();
  auto power_bi_aad_token =
      ResolvePowerBIAccessToken(context, config, named_parameters);
  DebugTiming("ResolvePowerBIAccessToken", access_token_start);
  auto principal_scope = ExtractPrincipalScopeForCache(power_bi_aad_token);
  auto effective_user_name = ResolveEffectiveUserName(config, named_parameters);
  auto timeout_ms = ResolveTimeoutMs(config, named_parameters);
  auto schema_probe_rows = ResolveSchemaProbeRows(named_parameters);
  auto transport_setting = ResolveConfiguredTransport(context);
  bool use_arrow_rest = ShouldUseArrowRest(config, dax_text, transport_setting);

  PowerBIResolvedTarget target;
  bool target_from_cache = false;
  string xmla_catalog;
  string xmla_auth_scheme = "Bearer";
  string xmla_access_token = power_bi_aad_token;
  if (config.is_direct_xmla) {
    target.aixl_url = config.data_source;
    target.internal_catalog = config.initial_catalog;
  } else {
    string prefetched_mwc_token;
    target_from_cache = TryGetCachedTarget(config, target, principal_scope);
    if (!target_from_cache || (!use_arrow_rest && target.aixl_url.empty()) ||
        (use_arrow_rest && target.dataset_id.empty())) {
      auto resolver_start = std::chrono::steady_clock::now();
      target = ResolvePowerBITarget(
          config.endpoint, config.initial_catalog, power_bi_aad_token,
          timeout_ms, use_arrow_rest ? nullptr : &prefetched_mwc_token,
          use_arrow_rest);
      DebugTiming("ResolvePowerBITarget", resolver_start);
      StoreCachedTarget(config, target, principal_scope);
      target_from_cache = false;
    }
    if (!use_arrow_rest) {
      ApplyXmlaAuthForResolvedPowerBiTarget(
          config, target, power_bi_aad_token, principal_scope, timeout_ms,
          xmla_catalog, xmla_auth_scheme, xmla_access_token,
          prefetched_mwc_token);
    }
  }
  if (xmla_catalog.empty()) {
    xmla_catalog = target.internal_catalog;
  }

  std::shared_ptr<DaxStreamSession> single_pass_session;
  std::vector<XmlaColumn> columns;
  if (!TryGetCachedSchema(target, dax_text, effective_user_name, columns,
                          use_arrow_rest, principal_scope,
                          config.endpoint.read_only)) {
#if PBI_SUPPORTS_BACKGROUND_THREADS
    if (use_arrow_rest || !SinglePassSchemaDisabled()) {
      auto start_single_pass = [&]() -> std::vector<XmlaColumn> {
        XmlaRequest req;
        req.url = target.aixl_url;
        req.catalog = xmla_catalog;
        req.auth_scheme = xmla_auth_scheme;
        req.access_token = xmla_access_token;
        req.xmla_server = target.core_server_name;
        req.xmla_workspace_id = target.workspace_id;
        req.statement = dax_text;
        req.effective_user_name = effective_user_name;
        req.timeout_ms = timeout_ms;
        req.read_only = config.endpoint.read_only;

        auto sp_start = std::chrono::steady_clock::now();
        single_pass_session = std::make_shared<DaxStreamSession>(
            config, target, power_bi_aad_token, principal_scope, std::move(req),
            std::vector<XmlaColumn>(), true, use_arrow_rest);
        single_pass_session->Start();
        auto discovered = single_pass_session->WaitForSchema(context);
        DebugTiming("SinglePassSchemaBind", sp_start);
        target = single_pass_session->EffectiveTarget();
        xmla_catalog = single_pass_session->EffectiveCatalog();
        xmla_auth_scheme = single_pass_session->EffectiveAuthScheme();
        xmla_access_token = single_pass_session->EffectiveAccessToken();
        use_arrow_rest = single_pass_session->EffectiveUsedArrowRest();
        return discovered;
      };
      try {
        columns = start_single_pass();
      } catch (const InterruptException &) {
        throw;
      } catch (const Exception &ex) {
        single_pass_session.reset();
        bool is_http_401 =
            StringUtil::Lower(ex.what()).find("http 401") != string::npos;
        if (!is_http_401 && !config.is_direct_xmla && target_from_cache) {
          InvalidateCachedTarget(config, principal_scope);
          target_from_cache = false;
          string prefetched_mwc_token;
          auto resolver_start = std::chrono::steady_clock::now();
          target = ResolvePowerBITarget(
              config.endpoint, config.initial_catalog, power_bi_aad_token,
              timeout_ms, use_arrow_rest ? nullptr : &prefetched_mwc_token,
              use_arrow_rest);
          DebugTiming("ResolvePowerBITarget retry", resolver_start);
          StoreCachedTarget(config, target, principal_scope);
          if (!use_arrow_rest) {
            ApplyXmlaAuthForResolvedPowerBiTarget(
                config, target, power_bi_aad_token, principal_scope, timeout_ms,
                xmla_catalog, xmla_auth_scheme, xmla_access_token,
                prefetched_mwc_token);
          }
          columns = start_single_pass();
        } else {
          throw;
        }
      }
      StoreCachedSchema(target, dax_text, effective_user_name, columns,
                        use_arrow_rest, principal_scope,
                        config.endpoint.read_only);
    } else
#endif
    {
      auto full_probe_statement = dax_text;
      auto limited_probe_statement =
          BuildLimitedDaxSchemaProbe(dax_text, schema_probe_rows);
      auto limited_probe_available =
          limited_probe_statement != full_probe_statement;
      auto probe_schema = [&](const string &probe_statement) {
        XmlaExecutor executor(timeout_ms);
        XmlaRequest request;
        request.url = target.aixl_url;
        request.catalog = xmla_catalog;
        request.auth_scheme = xmla_auth_scheme;
        request.access_token = xmla_access_token;
        request.xmla_server = target.core_server_name;
        request.xmla_workspace_id = target.workspace_id;
        request.statement = probe_statement;
        request.effective_user_name = effective_user_name;
        request.timeout_ms = timeout_ms;
        request.read_only = config.endpoint.read_only;
        auto probe_start = std::chrono::steady_clock::now();
        auto probed_columns = executor.ProbeSchema(request);
        DebugTiming("ProbeSchema", probe_start);
        return probed_columns;
      };
      auto probe_schema_with_fallback = [&]() {
        if (!limited_probe_available) {
          return probe_schema(full_probe_statement);
        }
        try {
          if (DebugTimingsEnabled()) {
            std::fprintf(stderr,
                         "[pbi_scanner] limited schema probe rows: %lld\n",
                         static_cast<long long>(schema_probe_rows));
          }
          return probe_schema(limited_probe_statement);
        } catch (const InterruptException &) {
          throw;
        } catch (const Exception &ex) {
          if (!LimitedSchemaProbeFailureAllowsFullRetry(ex)) {
            throw;
          }
          if (DebugTimingsEnabled()) {
            std::fprintf(stderr,
                         "[pbi_scanner] limited schema probe failed, retrying "
                         "full probe: %s\n",
                         ex.what());
          }
          return probe_schema(full_probe_statement);
        }
      };
      try {
        columns = probe_schema_with_fallback();
      } catch (const Exception &ex) {
        if (!TryRecoverFromProbeFailure(
                ex.what(), config, target, target_from_cache,
                power_bi_aad_token, principal_scope, timeout_ms, xmla_catalog,
                xmla_auth_scheme, xmla_access_token, probe_schema_with_fallback,
                columns)) {
          throw;
        }
      } catch (const std::exception &ex) {
        if (!TryRecoverFromProbeFailure(
                ex.what(), config, target, target_from_cache,
                power_bi_aad_token, principal_scope, timeout_ms, xmla_catalog,
                xmla_auth_scheme, xmla_access_token, probe_schema_with_fallback,
                columns)) {
          throw;
        }
      }
      StoreCachedSchema(target, dax_text, effective_user_name, columns, false,
                        principal_scope, config.endpoint.read_only);
    }
  }
  DebugTiming("DaxQueryBind total", bind_start);
  auto data = make_uniq<DaxQueryBindData>(std::move(config), std::move(columns),
                                          std::move(dax_text), timeout_ms);
  data->target = std::move(target);
  data->xmla_catalog = std::move(xmla_catalog);
  data->xmla_auth_scheme = std::move(xmla_auth_scheme);
  data->access_token = std::move(xmla_access_token);
  data->power_bi_aad_token = std::move(power_bi_aad_token);
  data->principal_scope = std::move(principal_scope);
  data->effective_user_name = std::move(effective_user_name);
  data->use_arrow_rest = use_arrow_rest;
  data->dax_pushdown_enabled = ResolveDaxPushdownEnabled(context);
  data->parallel_partitions = ResolveParallelPartitions(context);
  data->partition_column = ResolvePartitionColumn(context);
  data->single_pass_session = std::move(single_pass_session);
  return data;
}

static unique_ptr<FunctionData> DaxQueryBind(ClientContext &context,
                                             TableFunctionBindInput &input,
                                             vector<LogicalType> &return_types,
                                             vector<Identifier> &names) {
  auto connection_string = input.inputs[0].GetValue<string>();
  auto dax_text = input.table_function.GetExtraInfo();
  if (dax_text.empty()) {
    dax_text = input.inputs[1].GetValue<string>();
  }
  const auto &named_parameters = input.named_parameters;

  auto config = ParsePowerBIConnectionString(connection_string);
  if (PbiIsBrowserPlatform() && !config.is_direct_xmla) {
    throw InvalidInputException(
        "powerbi:// locators are not supported directly in DuckDB-Wasm because "
        "Power BI REST calls require CORS or a backend proxy; use a direct "
        "https:// or loopback http:// XMLA connection string instead");
  }
  if (Trimmed(dax_text).empty()) {
    throw InvalidInputException("dax_text is required");
  }
  auto data = BindDaxSource(context, std::move(config), std::move(dax_text),
                            named_parameters);
  const auto &columns = data->columns;
  if (columns.empty()) {
    throw IOException("DAX query returned no columns");
  }

  auto normalize_dax_column_names =
      ResolveNormalizeDaxColumnNames(context, named_parameters);
  std::vector<string> raw_column_names;
  raw_column_names.reserve(columns.size());
  for (const auto &column : columns) {
    raw_column_names.push_back(column.name);
    return_types.push_back(column.duckdb_type);
  }
  auto formatted_names = FormatDaxColumnNamesForDuckDB(
      raw_column_names, normalize_dax_column_names);
  for (auto &name : formatted_names) {
    names.emplace_back(std::move(name));
  }

  return data;
}

static unique_ptr<GlobalTableFunctionState>
DaxQueryInit(ClientContext &context, TableFunctionInitInput &input) {
  auto &bind_data = input.bind_data->Cast<DaxQueryBindData>();
  return make_uniq<DaxQueryGlobalState>(context, bind_data, input);
}

static unique_ptr<LocalTableFunctionState>
DaxQueryInitLocal(ExecutionContext &context, TableFunctionInitInput &,
                  GlobalTableFunctionState *global_state_p) {
  auto &global_state = global_state_p->Cast<DaxQueryGlobalState>();
  return make_uniq<DaxQueryLocalState>(context.client, global_state);
}

static bool ApplyLocalFiltersToChunk(const DaxQueryGlobalState &global_state,
                                     DaxQueryLocalState &local_state,
                                     DataChunk &raw_chunk) {
  for (auto &flt : local_state.compiled_filters) {
    if (flt->only_for_fallback && !local_state.in_fallback) {
      continue;
    }
    idx_t row_count = raw_chunk.size();
    if (row_count == 0) {
      return false;
    }
    vector<LogicalType> input_types;
    input_types.reserve(flt->scan_col_indexes.size());
    std::vector<idx_t> fetch_indices;
    fetch_indices.reserve(flt->scan_col_indexes.size());
    for (auto scan_idx : flt->scan_col_indexes) {
      idx_t fidx = DConstants::INVALID_INDEX;
      if (local_state.in_fallback) {
        if (scan_idx < global_state.column_ids.size()) {
          fidx = global_state.column_ids[scan_idx];
        }
      } else {
        if (scan_idx < global_state.plan.col_id_to_fetch_idx.size()) {
          fidx = global_state.plan.col_id_to_fetch_idx[scan_idx];
        }
      }
      if (fidx == DConstants::INVALID_INDEX ||
          fidx >= raw_chunk.ColumnCount()) {
        throw InternalException(
            "pbi_scanner local filter referenced unmapped scan column %llu",
            static_cast<unsigned long long>(scan_idx));
      }
      fetch_indices.push_back(fidx);
      input_types.push_back(raw_chunk.data[fidx].GetType());
    }
    DataChunk filter_input;
    filter_input.InitializeEmpty(input_types);
    for (idx_t k = 0; k < fetch_indices.size(); k++) {
      filter_input.data[k].Reference(raw_chunk.data[fetch_indices[k]]);
    }
    filter_input.SetChildCardinality(row_count);
    SelectionVector sel(row_count);
    idx_t matched = flt->executor.SelectExpression(filter_input, sel);
    if (matched == 0) {
      return false;
    }
    if (matched < row_count) {
      raw_chunk.Slice(sel, matched);
    }
  }
  return raw_chunk.size() > 0;
}

static void DaxQueryExecute(ClientContext &context, TableFunctionInput &input,
                            DataChunk &output) {
  auto &bind_data = input.bind_data->Cast<DaxQueryBindData>();
  auto &global_state = input.global_state->Cast<DaxQueryGlobalState>();
  auto &local_state = input.local_state->Cast<DaxQueryLocalState>();

  while (!local_state.finished) {
    // Acquire active session if needed
    if (!local_state.active_session) {
      if (global_state.is_parallel) {
        idx_t p = global_state.next_partition.fetch_add(1);
        if (p >= global_state.partition_sessions.size()) {
          local_state.finished = true;
          break;
        }
        local_state.active_session = global_state.partition_sessions[p];
      } else {
        bool expected = false;
        if (global_state.serial_claimed.compare_exchange_strong(expected,
                                                                true)) {
          local_state.active_session = global_state.serial_session;
        } else {
          local_state.finished = true;
          break;
        }
      }
    }

    if (DebugTimingsEnabled() && !local_state.active_session->execute_started) {
      local_state.active_session->execute_started = true;
      DebugTiming("DaxQueryExecute first call",
                  local_state.active_session->init_started_at);
    }

    unique_ptr<DataChunk> chunk;
    bool got_chunk = false;
    try {
      got_chunk = local_state.active_session->PopChunk(chunk, context);
    } catch (const IOException &ex) {
      if (!global_state.is_parallel && !local_state.in_fallback &&
          !local_state.emitted_any_rows && global_state.plan.rewrote_dax &&
          bind_data.scalar_count && bind_data.scalar_count_predicates.empty() &&
          IsDaxPushdownFallbackError(ex.what())) {
        if (DebugTimingsEnabled()) {
          std::fprintf(stderr,
                       "[pbi_scanner] DAX COUNTROWS pushdown rejected (%s); "
                       "falling back to counting original DAX rows\n",
                       ex.what());
        }
        local_state.active_session->Stop();
        local_state.in_fallback = true;
        local_state.fallback_session = CreateStreamSessionForStatement(
            bind_data, bind_data.dax_text, bind_data.columns, false, false);
        int64_t total_rows = 0;
        unique_ptr<DataChunk> count_chunk;
        while (local_state.fallback_session->PopChunk(count_chunk, context)) {
          if (count_chunk) {
            total_rows += static_cast<int64_t>(count_chunk->size());
          }
        }
        local_state.fallback_session->Stop();
        output.Reset();
        output.data[0].SetValue(0, Value::BIGINT(total_rows));
        output.SetChildCardinality(1);
        local_state.emitted_any_rows = true;
        local_state.finished = true;
        return;
      }
      if (!global_state.is_parallel && !local_state.in_fallback &&
          !local_state.emitted_any_rows && global_state.plan.rewrote_dax &&
          !bind_data.scalar_count && IsDaxPushdownFallbackError(ex.what())) {
        if (DebugTimingsEnabled()) {
          std::fprintf(stderr,
                       "[pbi_scanner] DAX pushdown query rejected (%s); "
                       "falling back to original DAX\n",
                       ex.what());
        }
        local_state.active_session->Stop();
        local_state.in_fallback = true;
        local_state.fallback_session = CreateStreamSessionForStatement(
            bind_data, bind_data.dax_text, bind_data.columns, false, false);
        local_state.active_session = local_state.fallback_session;
        continue;
      }
      throw;
    }

    if (!got_chunk) {
      local_state.active_session.reset();
      if (!global_state.is_parallel) {
        local_state.finished = true;
        break;
      }
      continue;
    }

    if (!chunk || chunk->size() == 0) {
      continue;
    }

    if (!ApplyLocalFiltersToChunk(global_state, local_state, *chunk)) {
      continue;
    }

    idx_t out_count = chunk->size();
    output.Reset();
    if (bind_data.scalar_count) {
      output.data[0].Reference(chunk->data[0]);
      output.SetChildCardinality(out_count);
    } else {
      for (idx_t o = 0;
           o < global_state.output_scan_cols.size() && o < output.ColumnCount();
           o++) {
        idx_t scan_idx = global_state.output_scan_cols[o];
        idx_t fidx = DConstants::INVALID_INDEX;
        if (local_state.in_fallback) {
          if (scan_idx < global_state.column_ids.size()) {
            fidx = global_state.column_ids[scan_idx];
          }
        } else {
          if (scan_idx < global_state.plan.col_id_to_fetch_idx.size()) {
            fidx = global_state.plan.col_id_to_fetch_idx[scan_idx];
          }
        }
        if (fidx == DConstants::INVALID_INDEX || fidx >= chunk->ColumnCount()) {
          output.data[o].SetVectorType(VectorType::CONSTANT_VECTOR);
          ConstantVector::SetNull(output.data[o], true);
        } else {
          output.data[o].Reference(chunk->data[fidx]);
        }
      }
      output.SetChildCardinality(out_count);
    }
    local_state.emitted_any_rows = true;
    return;
  }

  output.Reset();
  output.SetChildCardinality(0);
}

static InsertionOrderPreservingMap<string>
DaxQueryToString(TableFunctionToStringInput &input) {
  InsertionOrderPreservingMap<string> result;
  if (!input.bind_data) {
    return result;
  }
  auto &bind_data = input.bind_data->Cast<DaxQueryBindData>();
  result["Transport"] = bind_data.use_arrow_rest ? "arrow" : "xmla";
  if (bind_data.scalar_count) {
    result["DAX Pushdown"] = "COUNTROWS";
  } else if (bind_data.pushed_limit > 0) {
    result["Pushed Limit"] = std::to_string(bind_data.pushed_limit);
  }
  if (bind_data.parallel_partitions > 1) {
    result["Parallel Partitions"] =
        std::to_string(bind_data.parallel_partitions);
    if (!bind_data.partition_column.empty()) {
      result["Partition Column"] = bind_data.partition_column;
    }
  }
  return result;
}

static bool IsPbiScannerGet(const LogicalGet &get) {
  if (!get.bind_data) {
    return false;
  }
  const auto &fname = get.function.GetName();
  return fname == Identifier("dax_query") ||
         fname == Identifier("pbi_tables") ||
         fname == Identifier("pbi_columns") ||
         fname == Identifier("pbi_measures") ||
         fname == Identifier("pbi_relationships");
}

static bool TryCollectExactFiltersFromLogicalGet(
    const LogicalGet &get, const DaxQueryBindData &bind_data,
    const ParsedDaxStatement &parsed,
    std::vector<std::string> &exact_preds_out) {
  exact_preds_out.clear();
  if (!get.table_filters.HasFilters()) {
    return true;
  }
  if (get.table_filters.HasMultiColumnFilters()) {
    return false;
  }
  const auto &col_indexes = get.GetColumnIds();
  bool all_exact = true;
  ForEachColumnFilterImpl(
      get.table_filters,
      [&](ProjectionIndex scan_pidx, const TableFilter &tf) -> bool {
        idx_t scan_idx = scan_pidx;
        if (scan_idx >= col_indexes.size()) {
          all_exact = false;
          return false;
        }
        if (tf.filter_type == TableFilterType::LEGACY_OPTIONAL_FILTER) {
          return true;
        }
        column_t bidx = col_indexes[scan_idx].GetPrimaryIndex();
        if (bidx >= bind_data.columns.size()) {
          all_exact = false;
          return false;
        }
        const auto &col = bind_data.columns[bidx];
        unique_ptr<Expression> expr;
        if (tf.filter_type == TableFilterType::EXPRESSION_FILTER) {
          auto &ef = tf.Cast<ExpressionFilter>();
          if (!ef.expr) {
            return true;
          }
          expr = ef.expr->Copy();
        } else {
          auto converted =
              ExpressionFilter::FromTableFilter(tf, col.duckdb_type);
          if (!converted || !converted->expr) {
            all_exact = false;
            return false;
          }
          expr = std::move(converted->expr);
        }
        if (ExpressionFilter::IsOptionalExpression(*expr)) {
          return true;
        }
        std::string col_ref;
        if (!TryBuildDaxColumnRef(col.name, parsed, col_ref)) {
          all_exact = false;
          return false;
        }
        bool is_exact = false;
        auto pred = TryTranslateFilterExprToDax(*expr, col_ref, col.duckdb_type,
                                                is_exact);
        if (pred.empty() || !is_exact) {
          all_exact = false;
          return false;
        }
        exact_preds_out.push_back(std::move(pred));
        return true;
      },
      0);
  return all_exact;
}

static void OptimizeDaxQueryNode(unique_ptr<LogicalOperator> &op) {
  if (!op) {
    return;
  }
  for (auto &child : op->children) {
    OptimizeDaxQueryNode(child);
  }

  // Rule 1: SELECT COUNT(*) FROM dax_query(...) [WHERE <exact filters>]
  // -> EVALUATE ROW("__pbi_count", COUNTROWS(...))
  if (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
      op->children.size() == 1 &&
      op->children[0]->type == LogicalOperatorType::LOGICAL_GET) {
    auto &agg = op->Cast<LogicalAggregate>();
    auto &get = op->children[0]->Cast<LogicalGet>();
    if (agg.groups.empty() && agg.grouping_sets.size() <= 1 &&
        agg.expressions.size() == 1 && IsPbiScannerGet(get)) {
      auto &agg_expr_base = *agg.expressions[0];
      if (agg_expr_base.GetExpressionClass() ==
          ExpressionClass::BOUND_AGGREGATE) {
        auto &agg_expr = agg_expr_base.Cast<BoundAggregateExpression>();
        const auto &ro_bind_data = get.bind_data->Cast<DaxQueryBindData>();
        if (agg_expr.Function().GetName() == Identifier("count_star") &&
            !agg_expr.IsDistinct() && !agg_expr.GetFilter() &&
            agg_expr.GetChildren().empty() &&
            ro_bind_data.dax_pushdown_enabled &&
            !ro_bind_data.config.desktop_port && !ro_bind_data.scalar_count &&
            ro_bind_data.pushed_limit < 0) {
          auto parsed = ParseSingleEvaluateDax(ro_bind_data.dax_text);
          std::vector<std::string> exact_preds;
          if (parsed.rewritable &&
              TryCollectExactFiltersFromLogicalGet(get, ro_bind_data, parsed,
                                                   exact_preds)) {
            auto &bind_data = GetMutableFunctionDataImpl(get.bind_data, 0)
                                  ->Cast<DaxQueryBindData>();
            if (bind_data.single_pass_session) {
              bind_data.single_pass_session->Stop();
              bind_data.single_pass_session.reset();
            }
            bind_data.scalar_count = true;
            bind_data.scalar_count_predicates = std::move(exact_preds);
            get.returned_types = {LogicalType::BIGINT};
            get.names = {Identifier("__pbi_count")};
            get.SetColumnIds({ColumnIndex(0)});
            get.projection_ids.clear();
            get.table_filters.ClearFilters();
            get.types.clear();

            vector<unique_ptr<Expression>> proj_exprs;
            proj_exprs.push_back(make_uniq<BoundColumnRefExpression>(
                LogicalType::BIGINT,
                ColumnBinding(get.table_index, ProjectionIndex(0))));
            auto proj = make_uniq<LogicalProjection>(agg.aggregate_index,
                                                     std::move(proj_exprs));
            proj->children.push_back(std::move(op->children[0]));
            op = std::move(proj);
            return;
          }
        }
      }
    }
  }

  // Rule 2: SELECT ... FROM dax_query(...) [WHERE <exact filters>] LIMIT N
  // -> TOPN(N, ...)
  if (op->type == LogicalOperatorType::LOGICAL_LIMIT &&
      op->children.size() == 1) {
    auto &lim = op->Cast<LogicalLimit>();
    bool const_limit = lim.limit_val.Type() == LimitNodeType::CONSTANT_VALUE;
    bool zero_offset =
        lim.offset_val.Type() == LimitNodeType::UNSET ||
        (lim.offset_val.Type() == LimitNodeType::CONSTANT_VALUE &&
         lim.offset_val.GetConstantValue() == 0);
    if (const_limit && zero_offset) {
      idx_t n = lim.limit_val.GetConstantValue();
      if (n > 0 && n <= 100000000ULL) {
        LogicalGet *target_get = nullptr;
        if (op->children[0]->type == LogicalOperatorType::LOGICAL_GET) {
          target_get = &op->children[0]->Cast<LogicalGet>();
        } else if (op->children[0]->type ==
                       LogicalOperatorType::LOGICAL_PROJECTION &&
                   op->children[0]->children.size() == 1 &&
                   op->children[0]->children[0]->type ==
                       LogicalOperatorType::LOGICAL_GET) {
          target_get = &op->children[0]->children[0]->Cast<LogicalGet>();
        }
        if (target_get && IsPbiScannerGet(*target_get)) {
          const auto &ro_bind_data =
              target_get->bind_data->Cast<DaxQueryBindData>();
          if (ro_bind_data.dax_pushdown_enabled &&
              !ro_bind_data.config.desktop_port && !ro_bind_data.scalar_count) {
            auto parsed = ParseSingleEvaluateDax(ro_bind_data.dax_text);
            std::vector<std::string> exact_preds;
            if (parsed.rewritable && !parsed.has_order_by &&
                TryCollectExactFiltersFromLogicalGet(*target_get, ro_bind_data,
                                                     parsed, exact_preds)) {
              int64_t lim_i64 = static_cast<int64_t>(n);
              if (ro_bind_data.pushed_limit < 0 ||
                  lim_i64 < ro_bind_data.pushed_limit) {
                auto &bind_data =
                    GetMutableFunctionDataImpl(target_get->bind_data, 0)
                        ->Cast<DaxQueryBindData>();
                bind_data.pushed_limit = lim_i64;
              }
            }
          }
        }
      }
    }
  }
}

static void OptimizeDaxQueryPlan(OptimizerExtensionInput &,
                                 unique_ptr<LogicalOperator> &plan) {
  OptimizeDaxQueryNode(plan);
}

void RegisterDaxQueryOptimizer(DBConfig &config) {
  OptimizerExtension ext;
  ext.optimize_function = OptimizeDaxQueryPlan;
  OptimizerExtension::Register(config, std::move(ext));
}

static void ConfigureDaxTableFunctionPushdowns(TableFunction &function) {
  function.projection_pushdown = true;
  function.filter_pushdown = true;
  function.filter_prune = true;
  function.order_preservation_type = OrderPreservationType::NO_ORDER;
  function.to_string = DaxQueryToString;
}

TableFunction CreateDaxQueryFunction() {
  TableFunction function(
      "dax_query", {LogicalType::VARCHAR, LogicalType::VARCHAR},
      DaxQueryExecute, DaxQueryBind, DaxQueryInit, DaxQueryInitLocal);
  ConfigureDaxTableFunctionPushdowns(function);
  RegisterCommonDaxNamedParameters(function);
  auto &signature = function.GetSignature();
  signature.GetParameter(0).SetName(Identifier("connection_string"));
  signature.GetParameter(1).SetName(Identifier("dax_text"));
  return function;
}

static TableFunction CreateFixedDaxFunction(const string &name,
                                            const string &dax_text) {
  TableFunction function(name.c_str(), {LogicalType::VARCHAR}, DaxQueryExecute,
                         DaxQueryBind, DaxQueryInit, DaxQueryInitLocal);
  function.extra_info = dax_text;
  ConfigureDaxTableFunctionPushdowns(function);
  RegisterCommonDaxNamedParameters(function);
  function.GetSignature().GetParameter(0).SetName(
      Identifier("connection_string"));
  return function;
}

TableFunction CreatePbiTablesFunction() {
  return CreateFixedDaxFunction("pbi_tables", "EVALUATE INFO.VIEW.TABLES()");
}

TableFunction CreatePbiColumnsFunction() {
  return CreateFixedDaxFunction("pbi_columns", "EVALUATE INFO.VIEW.COLUMNS()");
}

TableFunction CreatePbiMeasuresFunction() {
  return CreateFixedDaxFunction("pbi_measures",
                                "EVALUATE INFO.VIEW.MEASURES()");
}

TableFunction CreatePbiRelationshipsFunction() {
  return CreateFixedDaxFunction("pbi_relationships",
                                "EVALUATE INFO.VIEW.RELATIONSHIPS()");
}

} // namespace duckdb
