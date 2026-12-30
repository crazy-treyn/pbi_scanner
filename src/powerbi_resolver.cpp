#include "powerbi_resolver.hpp"

#include "http_client.hpp"
#include "pbi_platform.hpp"
#include "pbi_scanner_util.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"

#include "yyjson.hpp"

#include <cstdio>
#include <cstdlib>
#include <future>
#include <mutex>
#include <unordered_map>

namespace duckdb {
using namespace duckdb_yyjson; // NOLINT

namespace {

static constexpr const char *WORKSPACES_PATH =
    "/powerbi/databases/v201606/workspaces?includeMyWorkspace=true";
static constexpr const char *CLUSTER_PATH =
    "/spglobalservice/GetOrInsertClusterUrisByTenantLocation";
static constexpr const char *GENERATE_AS_TOKEN_PATH =
    "/metadata/v201606/generateastoken?PreferClientRouting=true";
static constexpr const char *CLUSTER_RESOLVE_PATH = "/webapi/clusterResolve";
static constexpr const char *WEBAPI_XMLA_PATH = "/webapi/xmla";
static constexpr int64_t DEFAULT_MWC_TOKEN_CACHE_TTL_SECONDS = 5 * 60;
static constexpr int64_t MAX_MWC_TOKEN_CACHE_TTL_SECONDS = 60 * 60;
static constexpr int64_t MWC_TOKEN_EXPIRY_SKEW_SECONDS = 5 * 60;
static constexpr int64_t REDIRECT_CACHE_TTL_SECONDS = 60 * 60;

struct CachedMwcToken {
  CachedMwcToken() = default;
  CachedMwcToken(string token_p, int64_t expires_at_unix_seconds_p)
      : token(std::move(token_p)),
        expires_at_unix_seconds(expires_at_unix_seconds_p) {}

  string token;
  int64_t expires_at_unix_seconds = 0;
};

struct CachedRedirectUrl {
  string url;
  int64_t expires_at_unix_seconds = 0;
};

std::mutex mwc_token_cache_lock;
std::unordered_map<string, CachedMwcToken> mwc_token_cache;
std::unordered_map<string, CachedRedirectUrl> generate_token_redirect_cache;

static HttpHeaders PowerBIHeaders(const string &access_token) {
  return HttpHeaders{std::make_pair("Authorization", "Bearer " + access_token)};
}

static HttpHeaders JsonHeaders(const string &access_token) {
  auto headers = PowerBIHeaders(access_token);
  headers.emplace_back("Content-Type", "application/json");
  return headers;
}

static HttpHeaders JsonHeaders() {
  return HttpHeaders{std::make_pair("Content-Type", "application/json")};
}

static string ResponseExcerpt(const string &body) {
  static constexpr idx_t MAX_EXCERPT_LENGTH = 512;
  if (body.size() <= MAX_EXCERPT_LENGTH) {
    return body;
  }
  return body.substr(0, MAX_EXCERPT_LENGTH) + "...";
}

static std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)>
ReadJsonDocument(const HttpResponse &response, const string &operation) {
  if (response.HasRequestError()) {
    throw IOException("%s request failed: %s", operation,
                      response.request_error);
  }
  if (response.status >= 400) {
    throw IOException("%s http %d: %s", operation, response.status,
                      ResponseExcerpt(response.body));
  }

  auto *document = yyjson_read(response.body.c_str(), response.body.size(),
                               YYJSON_READ_NOFLAG);
  if (!document) {
    throw IOException("%s returned invalid JSON", operation);
  }
  return std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)>(document,
                                                             yyjson_doc_free);
}

static string GetRequiredJSONString(yyjson_val *object, const char *key,
                                    const string &operation) {
  auto *value = yyjson_obj_get(object, key);
  if (!value || !yyjson_is_str(value) || !yyjson_get_str(value)) {
    throw IOException("%s response was missing required field \"%s\"",
                      operation, key);
  }
  return yyjson_get_str(value);
}

static string GetOptionalJSONString(yyjson_val *object, const char *key) {
  auto *value = yyjson_obj_get(object, key);
  if (!value || !yyjson_is_str(value) || !yyjson_get_str(value)) {
    return string();
  }
  return yyjson_get_str(value);
}

static string EscapeJSON(const string &value) {
  string result;
  result.reserve(value.size() + 8);
  for (auto ch : value) {
    switch (ch) {
    case '\\':
      result += "\\\\";
      break;
    case '"':
      result += "\\\"";
      break;
    case '\b':
      result += "\\b";
      break;
    case '\f':
      result += "\\f";
      break;
    case '\n':
      result += "\\n";
      break;
    case '\r':
      result += "\\r";
      break;
    case '\t':
      result += "\\t";
      break;
    default:
      result.push_back(ch);
      break;
    }
  }
  return result;
}

static string BuildMwcTokenRequestBody(const PowerBIResolvedTarget &target) {
  string body;
  body.reserve(target.capacity_object_id.size() + target.workspace_id.size() +
               target.dataset_name.size() + 192);
  body += "{\"capacityObjectId\":\"";
  body += EscapeJSON(target.capacity_object_id);
  body += "\",\"workspaceObjectId\":\"";
  body += EscapeJSON(target.workspace_id);
  body += "\",\"datasetName\":\"";
  body += EscapeJSON(target.dataset_name);
  body += "\",\"applyAuxiliaryPermission\":false";
  body += ",\"bypassBuildPermission\":false";
  body += ",\"intendedUsage\":0}";
  return body;
}

static bool IsValidDnsHostname(const string &host) {
  if (host.empty() || host.size() > 253 || host.front() == '.' ||
      host.back() == '.' || host.front() == '-' || host.back() == '-') {
    return false;
  }
  bool prev_dot = false;
  for (unsigned char c : host) {
    bool ok = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' ||
              c == '.';
    if (!ok) {
      return false;
    }
    if (c == '.') {
      if (prev_dot) {
        return false;
      }
      prev_dot = true;
    } else {
      prev_dot = false;
    }
  }
  return true;
}

static bool TryParseStrictHttpsUrl(const string &raw, string &host_out,
                                   string &canonical_url_out) {
  host_out.clear();
  canonical_url_out.clear();
  auto trimmed = Trimmed(raw);
  if (trimmed.size() <= 8) {
    return false;
  }
  auto scheme = StringUtil::Lower(trimmed.substr(0, 8));
  if (scheme != "https://") {
    return false;
  }
  auto rest = trimmed.substr(8);
  auto slash_pos = rest.find('/');
  auto authority = slash_pos == string::npos ? rest : rest.substr(0, slash_pos);
  auto path_and_query =
      slash_pos == string::npos ? string("/") : rest.substr(slash_pos);
  if (authority.empty()) {
    return false;
  }
  for (unsigned char c : authority) {
    if (c <= 0x20 || c >= 0x7F || c == '?' || c == '#' || c == '@' ||
        c == '\\') {
      return false;
    }
  }
  for (unsigned char c : path_and_query) {
    if (c < 0x20 || c == 0x7F) {
      return false;
    }
  }
  string host_part = authority;
  auto colon_pos = authority.find(':');
  if (colon_pos != string::npos) {
    // Reject multiple colons or non-443 ports on HTTPS redirect targets.
    if (authority.find(':', colon_pos + 1) != string::npos) {
      return false;
    }
    auto port_str = authority.substr(colon_pos + 1);
    if (port_str != "443") {
      return false;
    }
    host_part = authority.substr(0, colon_pos);
  }
  host_part = StringUtil::Lower(host_part);
  if (!IsValidDnsHostname(host_part)) {
    return false;
  }
  host_out = host_part;
  canonical_url_out = string("https://") + host_part + path_and_query;
  return true;
}

static string ExtractUrlHost(const string &url) {
  auto trimmed = Trimmed(url);
  auto scheme_pos = trimmed.find("://");
  if (scheme_pos == string::npos || scheme_pos == 0) {
    return string();
  }
  auto rest = trimmed.substr(scheme_pos + 3);
  auto slash_pos = rest.find('/');
  auto authority = slash_pos == string::npos ? rest : rest.substr(0, slash_pos);
  if (authority.empty()) {
    return string();
  }
  for (unsigned char c : authority) {
    if (c <= 0x20 || c >= 0x7F || c == '?' || c == '#' || c == '@' ||
        c == '\\') {
      return string();
    }
  }
  string host_part = authority;
  auto colon_pos = authority.find(':');
  if (colon_pos != string::npos) {
    if (authority.find(':', colon_pos + 1) != string::npos) {
      return string();
    }
    host_part = authority.substr(0, colon_pos);
  }
  host_part = StringUtil::Lower(host_part);
  return IsValidDnsHostname(host_part) ? host_part : string();
}

static bool IsTrustedPowerBIRedirectUrl(const string &url,
                                        const string &original_host,
                                        string *canonical_url_out = nullptr) {
  string host;
  string canonical;
  if (!TryParseStrictHttpsUrl(url, host, canonical)) {
    return false;
  }
  auto orig_lower = StringUtil::Lower(Trimmed(original_host));
  if (!orig_lower.empty() && host == orig_lower) {
    if (canonical_url_out) {
      *canonical_url_out = std::move(canonical);
    }
    return true;
  }
  static constexpr const char *ALLOWED_SUFFIXES[] = {
      ".analysis.windows.net",       ".powerbi.com",
      ".pbidedicated.windows.net",   ".fabric.microsoft.com",
      ".analysis.usgovcloudapi.net", ".powerbigov.us",
      ".analysis.chinacloudapi.cn",  ".powerbi.cn"};
  for (const auto *suffix : ALLOWED_SUFFIXES) {
    string s(suffix);
    if (host.size() > s.size() && StringUtil::EndsWith(host, s)) {
      if (canonical_url_out) {
        *canonical_url_out = std::move(canonical);
      }
      return true;
    }
  }
  return false;
}

static string ExtractFirstUrlPathSegment(const string &url) {
  auto scheme_pos = url.find("://");
  auto host_start = scheme_pos == string::npos ? 0 : scheme_pos + 3;
  auto path_start = url.find('/', host_start);
  if (path_start == string::npos) {
    return string();
  }
  while (path_start < url.size() && url[path_start] == '/') {
    path_start++;
  }
  auto path_end = url.find('/', path_start);
  return url.substr(path_start, path_end == string::npos
                                    ? string::npos
                                    : path_end - path_start);
}

static string
BuildClusterResolveRequestBody(const PowerBIResolvedTarget &target) {
  string body;
  body.reserve(target.capacity_object_id.size() + 96);
  body += "{\"serverName\":\"";
  body += EscapeJSON(target.capacity_object_id);
  body += "\",\"databaseName\":null";
  body += ",\"premiumPublicXmlaEndpoint\":true}";
  return body;
}

static void ResolveCapacityXmlaUrl(const PowerBIResolvedTarget &target,
                                   int64_t timeout_ms, string &aixl_url_out,
                                   string &core_server_name_out) {
  auto capacity_host = ExtractUrlHost(target.capacity_uri);
  if (capacity_host.empty()) {
    aixl_url_out.clear();
    core_server_name_out.clear();
    return;
  }
  HttpClient client(timeout_ms);
  auto response = client.Post(
      string("https://") + capacity_host + CLUSTER_RESOLVE_PATH, JsonHeaders(),
      BuildClusterResolveRequestBody(target), "application/json");
  auto document = ReadJsonDocument(response, "resolve capacity XMLA cluster");
  auto *root = yyjson_doc_get_root(document.get());
  if (!root || !yyjson_is_obj(root)) {
    throw IOException(
        "resolve capacity XMLA cluster response was not a JSON object");
  }
  auto cluster_fqdn = GetRequiredJSONString(root, "clusterFQDN",
                                            "resolve capacity XMLA cluster");
  core_server_name_out = GetRequiredJSONString(root, "coreServerName",
                                               "resolve capacity XMLA cluster");
  aixl_url_out = string("https://") + cluster_fqdn + WEBAPI_XMLA_PATH;
}

static string ResolveDatasetId(const string &base_url,
                               const string &workspace_id,
                               const string &workspace_type,
                               const string &database,
                               const string &access_token, int64_t timeout_ms) {
  HttpClient client(timeout_ms);
  string dataset_lookup_body =
      string("{\"datasetName\":\"") + EscapeJSON(database) +
      "\",\"workspaceType\":\"" + EscapeJSON(workspace_type) + "\"}";
  auto dataset_url = base_url + "/powerbi/databases/v201606/workspaces/" +
                     workspace_id + "/getDatabaseName";
  auto dataset_start = std::chrono::steady_clock::now();
  auto dataset_response = client.Post(dataset_url, JsonHeaders(access_token),
                                      dataset_lookup_body, "application/json");
  DebugTiming("ResolvePowerBITarget dataset POST", dataset_start);
  auto dataset_parse_start = std::chrono::steady_clock::now();
  auto dataset_document = ReadJsonDocument(dataset_response, "resolve dataset");
  DebugTiming("ResolvePowerBITarget dataset JSON parse", dataset_parse_start);
  auto *dataset_root = yyjson_doc_get_root(dataset_document.get());
  if (!dataset_root || !yyjson_is_arr(dataset_root)) {
    throw IOException("resolve dataset response was not a JSON array");
  }

  idx_t dataset_index, dataset_max;
  yyjson_val *dataset_value;
  yyjson_arr_foreach(dataset_root, dataset_index, dataset_max, dataset_value) {
    if (!yyjson_is_obj(dataset_value)) {
      continue;
    }
    auto dataset_name = GetOptionalJSONString(dataset_value, "datasetName");
    if (StringUtil::CIEquals(dataset_name, database)) {
      return GetRequiredJSONString(dataset_value, "databaseName",
                                   "resolve dataset");
    }
  }
  throw IOException("dataset \"%s\" was not found", database);
}

static string MwcTokenCacheKey(const PowerBIEndpoint &endpoint,
                               const PowerBIResolvedTarget &target,
                               const string &access_token) {
  return endpoint.host + "|workspace=" + target.workspace_id +
         "|capacity=" + target.capacity_object_id +
         "|dataset=" + target.dataset_name +
         "|aad_hash=" + HashSensitiveValue(access_token);
}

static string RedirectCacheKey(const PowerBIEndpoint &endpoint,
                               const PowerBIResolvedTarget &target) {
  return endpoint.host + "|capacity=" + target.capacity_object_id;
}

static bool TryGetCachedMwcToken(const string &cache_key, string &token) {
  std::lock_guard<std::mutex> guard(mwc_token_cache_lock);
  auto entry = mwc_token_cache.find(cache_key);
  if (entry == mwc_token_cache.end()) {
    return false;
  }
  if (entry->second.expires_at_unix_seconds <= CurrentUnixSeconds()) {
    mwc_token_cache.erase(entry);
    return false;
  }
  token = entry->second.token;
  if (DebugTimingsEnabled()) {
    std::fprintf(stderr, "[pbi_scanner] MWC token cache hit\n");
  }
  return true;
}

static int64_t ComputeMwcExpiryUnixSeconds(yyjson_val *root) {
  auto now = CurrentUnixSeconds();
  auto *exp_val = yyjson_obj_get(root, "Expiration");
  if (!exp_val) {
    return now + DEFAULT_MWC_TOKEN_CACHE_TTL_SECONDS;
  }
  if (!yyjson_is_str(exp_val) || !yyjson_get_str(exp_val)) {
    return 0; // Expiration field present but invalid -> do not cache
  }
  string expiration = yyjson_get_str(exp_val);
  if (expiration.empty()) {
    return 0;
  }
  try {
    auto ts = Timestamp::FromString(expiration, true);
    auto exp_unix = Timestamp::GetEpochSeconds(ts);
    auto target_exp = exp_unix - MWC_TOKEN_EXPIRY_SKEW_SECONDS;
    if (target_exp <= now) {
      return 0; // Already expired or within skew -> do not cache
    }
    return MinValue<int64_t>(target_exp, now + MAX_MWC_TOKEN_CACHE_TTL_SECONDS);
  } catch (...) {
    return 0; // Unparseable Expiration -> do not extend past unknown expiry
  }
}

static void StoreCachedMwcToken(const string &cache_key, const string &token,
                                int64_t expires_at_unix_seconds) {
  if (expires_at_unix_seconds <= CurrentUnixSeconds()) {
    return;
  }
  std::lock_guard<std::mutex> guard(mwc_token_cache_lock);
  mwc_token_cache[cache_key] = CachedMwcToken{token, expires_at_unix_seconds};
}

static string TryGetCachedRedirectUrl(const string &cache_key) {
  std::lock_guard<std::mutex> guard(mwc_token_cache_lock);
  auto it = generate_token_redirect_cache.find(cache_key);
  if (it == generate_token_redirect_cache.end()) {
    return string();
  }
  if (it->second.expires_at_unix_seconds <= CurrentUnixSeconds()) {
    generate_token_redirect_cache.erase(it);
    return string();
  }
  return it->second.url;
}

static void StoreCachedRedirectUrl(const string &cache_key, const string &url) {
  std::lock_guard<std::mutex> guard(mwc_token_cache_lock);
  generate_token_redirect_cache[cache_key] =
      CachedRedirectUrl{url, CurrentUnixSeconds() + REDIRECT_CACHE_TTL_SECONDS};
}

} // namespace

PowerBIResolvedTarget
ResolvePowerBITarget(const PowerBIEndpoint &endpoint, const string &database,
                     const string &access_token, int64_t timeout_ms,
                     string *prefetched_mwc_token, bool skip_xmla_cluster) {
  if (Trimmed(access_token).empty()) {
    throw InvalidInputException("access_token is required");
  }
  if (Trimmed(database).empty()) {
    throw InvalidInputException("Initial Catalog is required");
  }

  HttpClient client(timeout_ms);
  auto base_url = string("https://") + endpoint.host;

  auto workspace_start = std::chrono::steady_clock::now();
  auto workspace_response =
      client.Get(base_url + WORKSPACES_PATH, PowerBIHeaders(access_token));
  DebugTiming("ResolvePowerBITarget workspace GET", workspace_start);
  auto workspace_parse_start = std::chrono::steady_clock::now();
  auto workspace_document =
      ReadJsonDocument(workspace_response, "resolve workspace");
  DebugTiming("ResolvePowerBITarget workspace JSON parse",
              workspace_parse_start);
  auto *workspace_root = yyjson_doc_get_root(workspace_document.get());
  if (!workspace_root || !yyjson_is_arr(workspace_root)) {
    throw IOException("resolve workspace response was not a JSON array");
  }

  string workspace_id;
  string workspace_type;
  string capacity_object_id;
  string capacity_uri;
  idx_t index, max;
  yyjson_val *workspace_value;
  yyjson_arr_foreach(workspace_root, index, max, workspace_value) {
    if (!yyjson_is_obj(workspace_value)) {
      continue;
    }
    auto workspace_name = GetOptionalJSONString(workspace_value, "name");
    if (StringUtil::CIEquals(workspace_name, endpoint.workspace_name)) {
      workspace_id =
          GetRequiredJSONString(workspace_value, "id", "resolve workspace");
      workspace_type =
          GetRequiredJSONString(workspace_value, "type", "resolve workspace");
      capacity_object_id =
          GetOptionalJSONString(workspace_value, "capacityObjectId");
      capacity_uri = GetOptionalJSONString(workspace_value, "capacityUri");
      auto capacity_id_from_uri = ExtractFirstUrlPathSegment(capacity_uri);
      if (!capacity_id_from_uri.empty()) {
        capacity_object_id = capacity_id_from_uri;
      }
      break;
    }
  }
  if (workspace_id.empty()) {
    throw IOException("workspace \"%s\" was not found",
                      endpoint.workspace_name);
  }

  PowerBIResolvedTarget result;
  result.workspace_name = endpoint.workspace_name;
  result.workspace_id = workspace_id;
  result.workspace_type = workspace_type;
  result.capacity_object_id = capacity_object_id;
  result.capacity_uri = capacity_uri;
  result.dataset_name = database;

  if (skip_xmla_cluster) {
    result.dataset_id = ResolveDatasetId(base_url, workspace_id, workspace_type,
                                         database, access_token, timeout_ms);
    result.internal_catalog = "sobe_wowvirtualserver-" + result.dataset_id;
    return result;
  }

  if (!capacity_object_id.empty() && !capacity_uri.empty()) {
#if PBI_SUPPORTS_BACKGROUND_THREADS
    // After /workspaces, getDatabaseName, clusterResolve, and generateastoken
    // are completely independent — run all three concurrently!
    auto parallel_start = std::chrono::steady_clock::now();
    auto db_future = std::async(std::launch::async, [&]() {
      return ResolveDatasetId(base_url, workspace_id, workspace_type, database,
                              access_token, timeout_ms);
    });
    auto cluster_future = std::async(std::launch::async, [&]() {
      string aixl_url;
      string core_server;
      auto cap_start = std::chrono::steady_clock::now();
      ResolveCapacityXmlaUrl(result, timeout_ms, aixl_url, core_server);
      DebugTiming("ResolvePowerBITarget capacity cluster POST", cap_start);
      return std::make_pair(std::move(aixl_url), std::move(core_server));
    });
    std::future<std::pair<string, string>> mwc_future;
    bool launched_mwc = false;
    if (prefetched_mwc_token) {
      launched_mwc = true;
      auto target_copy = result;
      mwc_future = std::async(std::launch::async, [&, target_copy]() mutable {
        auto tok = GeneratePowerBIXmlaToken(endpoint, target_copy, access_token,
                                            timeout_ms, false);
        return std::make_pair(std::move(tok),
                              std::move(target_copy.generate_as_token_url));
      });
    }

    auto database_name = db_future.get();
    auto cluster_pair = cluster_future.get();
    result.dataset_id = std::move(database_name);
    result.internal_catalog = "sobe_wowvirtualserver-" + result.dataset_id;
    result.aixl_url = std::move(cluster_pair.first);
    result.core_server_name = std::move(cluster_pair.second);
    result.fixed_cluster_uri = result.aixl_url;
    if (launched_mwc) {
      try {
        auto mwc_pair = mwc_future.get();
        *prefetched_mwc_token = std::move(mwc_pair.first);
        result.generate_as_token_url = std::move(mwc_pair.second);
      } catch (...) {
        // Defer token error handling to the normal auth path if needed.
        prefetched_mwc_token->clear();
      }
    }
    DebugTiming("ResolvePowerBITarget parallel post-workspace", parallel_start);
#else
    result.dataset_id = ResolveDatasetId(base_url, workspace_id, workspace_type,
                                         database, access_token, timeout_ms);
    result.internal_catalog = "sobe_wowvirtualserver-" + result.dataset_id;
    auto capacity_cluster_start = std::chrono::steady_clock::now();
    ResolveCapacityXmlaUrl(result, timeout_ms, result.aixl_url,
                           result.core_server_name);
    DebugTiming("ResolvePowerBITarget capacity cluster POST",
                capacity_cluster_start);
    result.fixed_cluster_uri = result.aixl_url;
#endif
  } else {
    // Legacy CLUSTER_PATH branch uses Bearer auth and internal_catalog, not
    // capacity MWC tokens — clear any residual capacity metadata.
    result.capacity_object_id.clear();
    result.capacity_uri.clear();
    result.dataset_id = ResolveDatasetId(base_url, workspace_id, workspace_type,
                                         database, access_token, timeout_ms);
    result.internal_catalog = "sobe_wowvirtualserver-" + result.dataset_id;
    auto cluster_start = std::chrono::steady_clock::now();
    auto cluster_response =
        client.Put(base_url + CLUSTER_PATH, JsonHeaders(access_token), string(),
                   "application/json");
    DebugTiming("ResolvePowerBITarget cluster PUT", cluster_start);
    auto cluster_parse_start = std::chrono::steady_clock::now();
    auto cluster_document =
        ReadJsonDocument(cluster_response, "resolve cluster");
    DebugTiming("ResolvePowerBITarget cluster JSON parse", cluster_parse_start);
    auto *cluster_root = yyjson_doc_get_root(cluster_document.get());
    if (!cluster_root || !yyjson_is_obj(cluster_root)) {
      throw IOException("resolve cluster response was not a JSON object");
    }
    auto fixed_cluster_uri = GetRequiredJSONString(
        cluster_root, "FixedClusterUri", "resolve cluster");
    while (!fixed_cluster_uri.empty() && fixed_cluster_uri.back() == '/') {
      fixed_cluster_uri.pop_back();
    }
    fixed_cluster_uri += "/";
    result.fixed_cluster_uri = fixed_cluster_uri;
    result.aixl_url = fixed_cluster_uri +
                      "xmla?vs=sobe_wowvirtualserver&db=" + result.dataset_id;
  }
  if (DebugTimingsEnabled()) {
    std::fprintf(stderr,
                 "[pbi_scanner] ResolvePowerBITarget direct connection "
                 "string: Data Source=%s;Initial Catalog=%s;\n",
                 result.aixl_url.c_str(), result.internal_catalog.c_str());
  }
  return result;
}

std::string ResolveLegacyPowerBIXmlaUrl(const PowerBIEndpoint &endpoint,
                                        const PowerBIResolvedTarget &target,
                                        const string &access_token,
                                        int64_t timeout_ms) {
  HttpClient client(timeout_ms);
  auto base_url = string("https://") + endpoint.host;
  auto cluster_response =
      client.Put(base_url + CLUSTER_PATH, JsonHeaders(access_token), string(),
                 "application/json");
  auto cluster_document = ReadJsonDocument(cluster_response, "resolve cluster");
  auto *cluster_root = yyjson_doc_get_root(cluster_document.get());
  if (!cluster_root || !yyjson_is_obj(cluster_root)) {
    throw IOException("resolve cluster response was not a JSON object");
  }
  auto fixed_cluster_uri =
      GetRequiredJSONString(cluster_root, "FixedClusterUri", "resolve cluster");
  while (!fixed_cluster_uri.empty() && fixed_cluster_uri.back() == '/') {
    fixed_cluster_uri.pop_back();
  }
  return fixed_cluster_uri +
         "/xmla?vs=sobe_wowvirtualserver&db=" + target.dataset_id;
}

std::string GeneratePowerBIXmlaToken(const PowerBIEndpoint &endpoint,
                                     PowerBIResolvedTarget &target,
                                     const string &access_token,
                                     int64_t timeout_ms,
                                     bool bypass_mwc_cache) {
  if (Trimmed(access_token).empty()) {
    throw InvalidInputException("access_token is required");
  }
  if (Trimmed(target.workspace_id).empty() ||
      Trimmed(target.capacity_object_id).empty() ||
      Trimmed(target.dataset_name).empty()) {
    throw IOException("resolved Power BI target did not include the workspace, "
                      "capacity, and dataset identifiers required for XMLA "
                      "token generation");
  }
  auto cache_key = MwcTokenCacheKey(endpoint, target, access_token);
  string cached_token;
  if (!bypass_mwc_cache && TryGetCachedMwcToken(cache_key, cached_token)) {
    return cached_token;
  }

  HttpClient client(timeout_ms);
  auto token_start = std::chrono::steady_clock::now();
  auto default_token_url =
      string("https://") + endpoint.host + GENERATE_AS_TOKEN_PATH;
  auto redirect_key = RedirectCacheKey(endpoint, target);
  string token_url;
  bool used_cached_redirect = false;
  string canonical_url;
  if (!target.generate_as_token_url.empty() &&
      IsTrustedPowerBIRedirectUrl(target.generate_as_token_url, endpoint.host,
                                  &canonical_url)) {
    token_url = canonical_url;
    used_cached_redirect = true;
  } else {
    auto mem_redirect = TryGetCachedRedirectUrl(redirect_key);
    if (!mem_redirect.empty() &&
        IsTrustedPowerBIRedirectUrl(mem_redirect, endpoint.host,
                                    &canonical_url)) {
      token_url = canonical_url;
      used_cached_redirect = true;
    } else {
      token_url = default_token_url;
    }
  }

  auto token_body = BuildMwcTokenRequestBody(target);
  HttpResponse response;
  for (idx_t redirect_count = 0; redirect_count < 3; redirect_count++) {
    response = client.Post(token_url, JsonHeaders(access_token), token_body,
                           "application/json");
    if (used_cached_redirect &&
        (response.HasRequestError() || response.status >= 400) &&
        token_url != default_token_url) {
      used_cached_redirect = false;
      token_url = default_token_url;
      continue;
    }
    if (response.status != 307) {
      break;
    }
    auto location = response.GetHeader("Location");
    if (location.empty()) {
      break;
    }
    string trusted_location;
    if (!IsTrustedPowerBIRedirectUrl(location, endpoint.host,
                                     &trusted_location)) {
      throw IOException("generate XMLA token redirected to untrusted host");
    }
    token_url = std::move(trusted_location);
  }
  DebugTiming("GeneratePowerBIXmlaToken POST", token_start);
  auto parse_start = std::chrono::steady_clock::now();
  if (response.HasRequestError()) {
    throw IOException("generate XMLA token request failed: %s",
                      response.request_error);
  }
  if (response.status >= 400) {
    throw IOException("generate XMLA token http %d: %s", response.status,
                      ResponseExcerpt(response.body));
  }
  auto *raw_document = yyjson_read(response.body.c_str(), response.body.size(),
                                   YYJSON_READ_NOFLAG);
  if (!raw_document) {
    throw IOException("generate XMLA token returned invalid JSON (http %d, "
                      "Content-Type \"%s\", body: %s)",
                      response.status,
                      response.GetHeader("Content-Type").c_str(),
                      ResponseExcerpt(response.body).c_str());
  }
  std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)> document(raw_document,
                                                               yyjson_doc_free);
  DebugTiming("GeneratePowerBIXmlaToken JSON parse", parse_start);
  auto *root = yyjson_doc_get_root(document.get());
  if (!root || !yyjson_is_obj(root)) {
    throw IOException("generate XMLA token response was not a JSON object");
  }
  auto token = GetRequiredJSONString(root, "Token", "generate XMLA token");
  auto expires_at = ComputeMwcExpiryUnixSeconds(root);
  StoreCachedMwcToken(cache_key, token, expires_at);
  if (token_url != default_token_url &&
      IsTrustedPowerBIRedirectUrl(token_url, endpoint.host, &canonical_url)) {
    StoreCachedRedirectUrl(redirect_key, canonical_url);
    target.generate_as_token_url = canonical_url;
  }
  return token;
}

bool IsTrustedPowerBIRedirectUrlForTesting(const std::string &url,
                                           const std::string &original_host) {
  return IsTrustedPowerBIRedirectUrl(url, original_host);
}

} // namespace duckdb
