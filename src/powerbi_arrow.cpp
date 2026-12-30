#include "powerbi_arrow.hpp"

#include "pbi_scanner_util.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "yyjson.hpp"

#include <chrono>
#include <cstdio>
#include <cstdlib>

namespace duckdb {

namespace {

static std::string BuildArrowExecuteJsonBody(const PowerBIArrowRequest &request,
                                             bool schema_only) {
  auto *doc = duckdb_yyjson::yyjson_mut_doc_new(nullptr);
  auto *root = duckdb_yyjson::yyjson_mut_obj(doc);
  duckdb_yyjson::yyjson_mut_doc_set_root(doc, root);

  duckdb_yyjson::yyjson_mut_obj_add_strn(
      doc, root, "query", request.statement.data(), request.statement.size());
  int64_t timeout_sec =
      request.timeout_ms > 0 ? (request.timeout_ms / 1000) : 300;
  if (timeout_sec <= 0) {
    timeout_sec = 1;
  }
  duckdb_yyjson::yyjson_mut_obj_add_sint(doc, root, "queryTimeout",
                                         timeout_sec);
  if (!schema_only && request.row_count_limit > 0) {
    duckdb_yyjson::yyjson_mut_obj_add_sint(doc, root, "resultSetRowCountLimit",
                                           request.row_count_limit);
  }
  duckdb_yyjson::yyjson_mut_obj_add_bool(doc, root, "schemaOnly", schema_only);
  auto eff_user = Trimmed(request.effective_user_name);
  if (!eff_user.empty()) {
    duckdb_yyjson::yyjson_mut_obj_add_strn(doc, root, "effectiveUsername",
                                           eff_user.data(), eff_user.size());
  }

  size_t json_len = 0;
  char *written = duckdb_yyjson::yyjson_mut_write(doc, 0, &json_len);
  std::string body;
  if (written) {
    body.assign(written, json_len);
    std::free(written);
  }
  duckdb_yyjson::yyjson_mut_doc_free(doc);
  return body;
}

static bool ShouldFallbackToXmlaOnHttpStatus(int status,
                                             const std::string &detail) {
  if (status == 404 || status == 405 || status == 429 || status == 501) {
    return true;
  }
  if (status == 400 || status == 403) {
    auto lower = StringUtil::Lower(detail);
    if (lower.find("dataset execute queries") != std::string::npos ||
        lower.find("not supported") != std::string::npos ||
        lower.find("premium") != std::string::npos ||
        lower.find("capacity") != std::string::npos ||
        lower.find("feature is disabled") != std::string::npos ||
        lower.find("powerbiendpointnotfound") != std::string::npos) {
      return true;
    }
  }
  return false;
}

static std::string ExtractJsonErrorMessage(const std::string &body) {
  auto *doc = duckdb_yyjson::yyjson_read(body.data(), body.size(), 0);
  if (!doc) {
    return body;
  }
  std::string msg;
  auto *root = duckdb_yyjson::yyjson_doc_get_root(doc);
  if (root && duckdb_yyjson::yyjson_is_obj(root)) {
    auto *err = duckdb_yyjson::yyjson_obj_get(root, "error");
    if (err && duckdb_yyjson::yyjson_is_obj(err)) {
      auto *m = duckdb_yyjson::yyjson_obj_get(err, "message");
      if (m && duckdb_yyjson::yyjson_is_str(m)) {
        msg = duckdb_yyjson::yyjson_get_str(m);
      }
      auto *pbi_err = duckdb_yyjson::yyjson_obj_get(err, "pbi.error");
      if (pbi_err && duckdb_yyjson::yyjson_is_obj(pbi_err)) {
        auto *details = duckdb_yyjson::yyjson_obj_get(pbi_err, "details");
        if (details && duckdb_yyjson::yyjson_is_arr(details) &&
            duckdb_yyjson::yyjson_arr_size(details) > 0) {
          auto *d0 = duckdb_yyjson::yyjson_arr_get_first(details);
          auto *det =
              d0 ? duckdb_yyjson::yyjson_obj_get(d0, "detail") : nullptr;
          auto *val =
              det ? duckdb_yyjson::yyjson_obj_get(det, "value") : nullptr;
          if (val && duckdb_yyjson::yyjson_is_str(val)) {
            if (!msg.empty()) {
              msg += ": ";
            }
            msg += duckdb_yyjson::yyjson_get_str(val);
          }
        }
      }
    }
  }
  duckdb_yyjson::yyjson_doc_free(doc);
  return msg.empty() ? body : msg;
}

} // namespace

bool StatementEligibleForArrowRest(const std::string &statement) {
  auto IsIdentChar = [](unsigned char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
           (c >= '0' && c <= '9') || c == '_' || c == '$';
  };
  bool saw_any_token = false;
  idx_t evaluate_count = 0;
  idx_t i = 0;
  idx_t n = statement.size();
  while (i < n) {
    unsigned char c = static_cast<unsigned char>(statement[i]);
    if (StringUtil::CharacterIsSpace(c)) {
      i++;
      continue;
    }
    if (i + 1 < n && ((statement[i] == '-' && statement[i + 1] == '-') ||
                      (statement[i] == '/' && statement[i + 1] == '/'))) {
      i += 2;
      while (i < n && statement[i] != '\n') {
        i++;
      }
      continue;
    }
    if (i + 1 < n && statement[i] == '/' && statement[i + 1] == '*') {
      i += 2;
      while (i + 1 < n && !(statement[i] == '*' && statement[i + 1] == '/')) {
        i++;
      }
      i = (i + 1 < n) ? (i + 2) : n;
      continue;
    }
    if (statement[i] == '"') {
      saw_any_token = true;
      i++;
      while (i < n) {
        if (statement[i] == '"') {
          if (i + 1 < n && statement[i + 1] == '"') {
            i += 2;
            continue;
          }
          i++;
          break;
        }
        i++;
      }
      continue;
    }
    if (statement[i] == '\'') {
      saw_any_token = true;
      i++;
      while (i < n) {
        if (statement[i] == '\'') {
          if (i + 1 < n && statement[i + 1] == '\'') {
            i += 2;
            continue;
          }
          i++;
          break;
        }
        i++;
      }
      continue;
    }
    if (statement[i] == '[') {
      saw_any_token = true;
      i++;
      while (i < n) {
        if (statement[i] == ']') {
          if (i + 1 < n && statement[i + 1] == ']') {
            i += 2;
            continue;
          }
          i++;
          break;
        }
        i++;
      }
      continue;
    }
    if (!saw_any_token && statement[i] == '(') {
      // Parenthesized SQL query like "(SELECT ...)" is XMLA-only.
      return false;
    }
    if (IsIdentChar(c)) {
      idx_t start = i;
      while (i < n && IsIdentChar(static_cast<unsigned char>(statement[i]))) {
        i++;
      }
      auto word = StringUtil::Upper(statement.substr(start, i - start));
      if (!saw_any_token) {
        saw_any_token = true;
        if (word == "SELECT") {
          return false;
        }
      }
      if (word == "$SYSTEM" && i < n && statement[i] == '.') {
        return false;
      }
      if (word == "EVALUATE") {
        evaluate_count++;
        if (evaluate_count > 1) {
          // Multi-EVALUATE returns multiple concatenated Arrow result sets.
          return false;
        }
      }
      continue;
    }
    saw_any_token = true;
    i++;
  }
  return saw_any_token;
}

PowerBIArrowResult ExecutePowerBIArrowStreaming(
    HttpClient &http, const PowerBIArrowRequest &request,
    bool single_pass_schema,
    const std::function<void(const std::vector<XmlaColumn> &columns)>
        &on_schema,
    const std::function<bool(unique_ptr<DataChunk> chunk)> &on_chunk,
    const std::function<bool()> &should_stop, std::string &fallback_reason_out,
    const std::vector<XmlaColumn> *expected_columns) {
  fallback_reason_out.clear();
  if (request.host.empty() || request.dataset_id.empty() ||
      request.aad_token.empty()) {
    fallback_reason_out = "missing Power BI REST dataset metadata";
    return PowerBIArrowResult::FALLBACK_TO_XMLA;
  }
  if (!StatementEligibleForArrowRest(request.statement)) {
    fallback_reason_out = "statement requires XMLA";
    return PowerBIArrowResult::FALLBACK_TO_XMLA;
  }

  std::string url = "https://" + request.host + "/v1.0/myorg/";
  if (!request.workspace_id.empty()) {
    url += "groups/" + request.workspace_id + "/";
  }
  url += "datasets/" + request.dataset_id + "/executeDaxQueries";

  auto body = BuildArrowExecuteJsonBody(request, false);
  HttpHeaders headers = {
      {"Authorization", "Bearer " + request.aad_token},
      {"Content-Type", "application/json"},
      {"Accept", "application/vnd.apache.arrow.stream"},
      {"Accept-Encoding", "identity"},
  };

  auto start_time = std::chrono::steady_clock::now();
  std::string raw_excerpt;
  std::string decode_error;
  bool emitted_schema = false;
  bool emitted_chunk = false;
  bool saw_non_arrow_prefix = false;
  std::string prefix_probe;

  ArrowIpcStreamDecoder decoder(
      [&](const std::vector<XmlaColumn> &cols) {
        emitted_schema = true;
        if (single_pass_schema && on_schema) {
          on_schema(cols);
        }
      },
      [&](unique_ptr<DataChunk> chunk) -> bool {
        emitted_chunk = true;
        return on_chunk ? on_chunk(std::move(chunk)) : true;
      },
      should_stop, false, expected_columns);

  auto is_non_arrow_text_prefix = [](const uint8_t *b, idx_t n) -> bool {
    idx_t pos = 0;
    if (n >= 3 && b[0] == 0xEF && b[1] == 0xBB && b[2] == 0xBF) {
      return true;
    }
    unsigned char ch = b[pos];
    return ch == '{' || ch == '<' || ch == '[' || ch == '"' || ch == '\'' ||
           ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' || ch == '\f' ||
           ch == '\v';
  };

  auto response = http.PostStream(
      url, headers, body, "application/json",
      [&](const_data_ptr_t data, idx_t len) -> bool {
        if (should_stop && should_stop()) {
          return false;
        }
        if (raw_excerpt.size() < 16384) {
          auto take = MinValue<idx_t>(16384 - raw_excerpt.size(), len);
          raw_excerpt.append(reinterpret_cast<const char *>(data), take);
        }
        if (saw_non_arrow_prefix) {
          // Always return true while draining error responses so httplib
          // preserves HTTP status/headers (stopping only excerpt buffering at
          // 16 KiB).
          return true;
        }
        if (!decode_error.empty()) {
          return false;
        }
        if (!emitted_schema && prefix_probe.size() < 4) {
          prefix_probe.append(reinterpret_cast<const char *>(data), len);
          if (prefix_probe.size() < 4) {
            return true;
          }
          auto *b = reinterpret_cast<const uint8_t *>(prefix_probe.data());
          if (is_non_arrow_text_prefix(b, prefix_probe.size())) {
            saw_non_arrow_prefix = true;
            return true;
          }
          try {
            auto ok = decoder.Feed(const_data_ptr_cast(prefix_probe.data()),
                                   prefix_probe.size());
            prefix_probe.clear();
            return ok;
          } catch (const Exception &ex) {
            decode_error = ex.what();
            prefix_probe.clear();
            return false;
          } catch (const std::exception &ex) {
            decode_error = ex.what();
            prefix_probe.clear();
            return false;
          }
        }
        try {
          return decoder.Feed(data, len);
        } catch (const Exception &ex) {
          decode_error = ex.what();
          return false;
        } catch (const std::exception &ex) {
          decode_error = ex.what();
          return false;
        }
      },
      false);

  if (response.status >= 400) {
    auto detail =
        !raw_excerpt.empty()
            ? ExtractJsonErrorMessage(raw_excerpt)
            : (!response.body.empty() ? ExtractJsonErrorMessage(response.body)
                                      : response.reason);
    if (!emitted_schema && !emitted_chunk &&
        ShouldFallbackToXmlaOnHttpStatus(response.status, detail)) {
      fallback_reason_out =
          "HTTP " + std::to_string(response.status) + ": " + detail;
      return PowerBIArrowResult::FALLBACK_TO_XMLA;
    }
    throw IOException("Power BI Arrow REST http %d: %s", response.status,
                      detail.c_str());
  }

  if (!decode_error.empty()) {
    throw IOException("%s", decode_error.c_str());
  }

  if (should_stop && should_stop()) {
    return PowerBIArrowResult::OK;
  }

  if (response.HasRequestError()) {
    throw IOException("Power BI Arrow REST request failed: %s",
                      response.request_error.c_str());
  }

  if (response.status != 200) {
    throw IOException("Power BI Arrow REST returned unexpected HTTP status %d",
                      response.status);
  }

  if (!prefix_probe.empty() && !saw_non_arrow_prefix) {
    auto *b = reinterpret_cast<const uint8_t *>(prefix_probe.data());
    if (is_non_arrow_text_prefix(b, prefix_probe.size())) {
      saw_non_arrow_prefix = true;
    } else {
      decoder.Feed(const_data_ptr_cast(prefix_probe.data()),
                   prefix_probe.size());
    }
    prefix_probe.clear();
  }

  if (saw_non_arrow_prefix) {
    auto detail = ExtractJsonErrorMessage(raw_excerpt);
    if (!emitted_schema && !emitted_chunk) {
      fallback_reason_out = "non-Arrow response: " + detail;
      return PowerBIArrowResult::FALLBACK_TO_XMLA;
    }
    throw IOException("Power BI Arrow REST returned non-Arrow payload: %s",
                      detail.c_str());
  }

  decoder.Finish();
  if (!decoder.HasSchema() && !decoder.StoppedEarly()) {
    auto ct = StringUtil::Lower(response.GetHeader("Content-Type"));
    if (ct.find("json") != std::string::npos ||
        ct.find("html") != std::string::npos) {
      auto detail = ExtractJsonErrorMessage(raw_excerpt);
      if (!emitted_schema && !emitted_chunk) {
        fallback_reason_out = "non-Arrow content-type " + ct + ": " + detail;
        return PowerBIArrowResult::FALLBACK_TO_XMLA;
      }
    }
    throw IOException(
        "Power BI Arrow REST returned an empty response with no Arrow schema");
  }

  if (DebugTimingsEnabled()) {
    DebugTiming("Arrow REST streaming total", start_time);
    std::fprintf(stderr,
                 "[pbi_scanner] Arrow REST streaming: %llu rows, %llu chunks "
                 "(%llu wire bytes)\n",
                 static_cast<unsigned long long>(decoder.ProducedRows()),
                 static_cast<unsigned long long>(decoder.PublishedChunks()),
                 static_cast<unsigned long long>(response.streamed_bytes));
  }
  return PowerBIArrowResult::OK;
}

} // namespace duckdb
