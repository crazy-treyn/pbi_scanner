#include "auth.hpp"

#include "connection_string.hpp"
#include "http_client.hpp"
#include "pbi_platform.hpp"
#include "pbi_scanner_util.hpp"

#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

#include "yyjson.hpp"

#include <cstdio>
#include <cstdlib>
#include <algorithm>
#include <fstream>
#include <functional>
#include <mutex>
#include <unordered_map>
#include <utility>

#ifndef _WIN32
#include <sys/stat.h>
#endif

#ifdef _WIN32
#define PBI_XMLA_POPEN _popen
#define PBI_XMLA_PCLOSE _pclose
#else
#define PBI_XMLA_POPEN popen
#define PBI_XMLA_PCLOSE pclose
#endif

namespace duckdb {
using namespace duckdb_yyjson; // NOLINT

namespace {

static constexpr const char *POWER_BI_SCOPE =
    "https://analysis.windows.net/powerbi/api/.default";
static constexpr const char *SUPPORTED_DEFAULT_CHAIN[] = {"env", "cli"};

struct ServicePrincipalCredentials {
  string tenant_id;
  string client_id;
  string client_secret;

  bool IsComplete() const {
    return !tenant_id.empty() && !client_id.empty() && !client_secret.empty();
  }
};

struct CachedAccessToken {
  CachedAccessToken() = default;
  CachedAccessToken(string token_p, int64_t refresh_after_unix_seconds_p)
      : token(std::move(token_p)),
        refresh_after_unix_seconds(refresh_after_unix_seconds_p) {}

  string token;
  int64_t refresh_after_unix_seconds = 0;
};

static constexpr int64_t TOKEN_CACHE_EXPIRY_SKEW_SECONDS = 5 * 60;

std::mutex token_cache_lock;
std::unordered_map<string, CachedAccessToken> token_cache;

static int DecodeBase64UrlChar(char value) {
  if (value >= 'A' && value <= 'Z') {
    return value - 'A';
  }
  if (value >= 'a' && value <= 'z') {
    return value - 'a' + 26;
  }
  if (value >= '0' && value <= '9') {
    return value - '0' + 52;
  }
  if (value == '-' || value == '+') {
    return 62;
  }
  if (value == '_' || value == '/') {
    return 63;
  }
  return -1;
}

static bool DecodeBase64Url(const string &input, string &output) {
  output.clear();
  uint32_t value = 0;
  int bits = -8;
  for (auto ch : input) {
    if (ch == '=') {
      break;
    }
    auto decoded = DecodeBase64UrlChar(ch);
    if (decoded < 0) {
      return false;
    }
    value = (value << 6) | decoded;
    bits += 6;
    if (bits >= 0) {
      output.push_back(static_cast<char>((value >> bits) & 0xFF));
      value &= (1U << bits) - 1;
      bits -= 8;
    }
  }
  return true;
}

static int64_t ExtractJwtExpiryUnixSeconds(const string &token) {
  auto first_dot = token.find('.');
  if (first_dot == string::npos) {
    return 0;
  }
  auto second_dot = token.find('.', first_dot + 1);
  if (second_dot == string::npos || second_dot == first_dot + 1) {
    return 0;
  }
  string payload;
  if (!DecodeBase64Url(token.substr(first_dot + 1, second_dot - first_dot - 1),
                       payload)) {
    return 0;
  }
  auto *document =
      yyjson_read(payload.c_str(), payload.size(), YYJSON_READ_NOFLAG);
  if (!document) {
    return 0;
  }
  std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)> doc_holder(
      document, yyjson_doc_free);
  auto *root = yyjson_doc_get_root(document);
  if (!root || !yyjson_is_obj(root)) {
    return 0;
  }
  auto *exp = yyjson_obj_get(root, "exp");
  if (!exp || !yyjson_is_num(exp)) {
    return 0;
  }
  return yyjson_get_sint(exp);
}

static bool TryGetCachedAccessToken(const string &cache_key, string &token) {
  std::lock_guard<std::mutex> guard(token_cache_lock);
  auto entry = token_cache.find(cache_key);
  if (entry == token_cache.end()) {
    return false;
  }
  if (entry->second.refresh_after_unix_seconds <= CurrentUnixSeconds()) {
    token_cache.erase(entry);
    return false;
  }
  token = entry->second.token;
  if (DebugTimingsEnabled()) {
    std::fprintf(stderr, "[pbi_scanner] auth token cache hit\n");
  }
  return true;
}

static void StoreCachedAccessToken(const string &cache_key,
                                   const string &token) {
  auto expires_at = ExtractJwtExpiryUnixSeconds(token);
  auto refresh_after = expires_at - TOKEN_CACHE_EXPIRY_SKEW_SECONDS;
  if (expires_at <= 0 || refresh_after <= CurrentUnixSeconds()) {
    return;
  }
  std::lock_guard<std::mutex> guard(token_cache_lock);
  token_cache[cache_key] = CachedAccessToken{token, refresh_after};
}

static string ResolveCachedAccessToken(const string &cache_key,
                                       const std::function<string()> &acquire) {
  string token;
  if (TryGetCachedAccessToken(cache_key, token)) {
    return token;
  }
  token = acquire();
  StoreCachedAccessToken(cache_key, token);
  return token;
}

static string
ServicePrincipalCacheKey(const string &prefix,
                         const ServicePrincipalCredentials &credentials) {
  return prefix + "|tenant=" + credentials.tenant_id +
         "|client=" + credentials.client_id +
         "|secret_hash=" + HashSensitiveValue(credentials.client_secret);
}

static string ResolveAzureCliModeUncached();
static string AcquireServicePrincipalTokenUncached(
    const ServicePrincipalCredentials &credentials);

static string GetOptionalEnv(const char *name) {
  auto *value = std::getenv(name);
  if (!value || !*value) {
    return string();
  }
  return Trimmed(value);
}

static string UrlEncode(const string &value) {
  static const char *hex = "0123456789ABCDEF";
  string encoded;
  encoded.reserve(value.size() * 3);
  for (auto ch : value) {
    auto uch = static_cast<unsigned char>(ch);
    if ((uch >= 'A' && uch <= 'Z') || (uch >= 'a' && uch <= 'z') ||
        (uch >= '0' && uch <= '9') || uch == '-' || uch == '_' || uch == '.' ||
        uch == '~') {
      encoded.push_back(static_cast<char>(uch));
    } else {
      encoded.push_back('%');
      encoded.push_back(hex[(uch >> 4) & 0xF]);
      encoded.push_back(hex[uch & 0xF]);
    }
  }
  return encoded;
}

static string GetOptionalSecretValue(const KeyValueSecret &secret,
                                     const char *key) {
  Value value;
  if (!secret.TryGetValue(key, value) || value.IsNull()) {
    return string();
  }
  return Trimmed(value.ToString());
}

static bool HasDirectAuthInputs(const named_argument_map_t &named_parameters) {
  return HasNonNullNamedParameter(named_parameters, "auth_mode") ||
         HasNonNullNamedParameter(named_parameters, "access_token") ||
         HasNonNullNamedParameter(named_parameters, "tenant_id") ||
         HasNonNullNamedParameter(named_parameters, "client_id") ||
         HasNonNullNamedParameter(named_parameters, "client_secret");
}

static string
ResolveSecretReference(const PowerBIConnectionConfig &connection_config,
                       const named_argument_map_t &named_parameters) {
  auto secret_from_parameter =
      GetOptionalNamedParameter(named_parameters, "secret_name");
  auto parameter_was_provided =
      HasNonNullNamedParameter(named_parameters, "secret_name");
  if (parameter_was_provided && secret_from_parameter.empty()) {
    throw InvalidInputException("secret_name must not be empty");
  }

  auto secret_from_connection_string = Trimmed(connection_config.secret_name);
  if (!secret_from_connection_string.empty() &&
      !secret_from_parameter.empty() &&
      !StringUtil::CIEquals(secret_from_connection_string,
                            secret_from_parameter)) {
    throw InvalidInputException("secret_name named parameter conflicts with "
                                "Secret in the connection string");
  }
  if (!secret_from_parameter.empty()) {
    return secret_from_parameter;
  }
  return secret_from_connection_string;
}

static string
ResolveAccessTokenMode(const named_argument_map_t &named_parameters) {
  auto explicit_token =
      GetOptionalNamedParameter(named_parameters, "access_token");
  if (!explicit_token.empty()) {
    return explicit_token;
  }
  auto env_token = GetOptionalEnv("PBI_XMLA_ACCESS_TOKEN");
  if (!env_token.empty()) {
    return env_token;
  }
  throw InvalidInputException(
      "access_token named parameter or PBI_XMLA_ACCESS_TOKEN environment "
      "variable is required");
}

static string ResolveAzureConfigDir();
static void ReadActiveAzureCliProfile(const string &config_dir,
                                      string &tenant_id_out,
                                      string &username_out);
static bool MsalCacheReadDisabled();

static string ResolveAzureCliMode() {
  auto config_dir = ResolveAzureConfigDir();
  string active_tenant;
  string active_username;
  if (!config_dir.empty()) {
    ReadActiveAzureCliProfile(config_dir, active_tenant, active_username);
  }
  auto cache_key = string("azure_cli|dir=") + config_dir +
                   "|tenant=" + active_tenant + "|user=" + active_username +
                   "|msal=" + (MsalCacheReadDisabled() ? "0" : "1");
  return ResolveCachedAccessToken(
      cache_key, []() { return ResolveAzureCliModeUncached(); });
}

static string GetOptionalEnv(const char *name);
static string UrlEncode(const string &value);
static std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)>
ReadJsonDocument(const HttpResponse &response, const string &label);
static string GetRequiredJSONString(yyjson_val *object, const char *key,
                                    const string &label);

static bool MsalCacheReadDisabled() {
  auto value =
      StringUtil::Lower(GetOptionalEnv("PBI_SCANNER_DISABLE_MSAL_CACHE"));
  return value == "1" || value == "true" || value == "yes" || value == "on";
}

static string ResolveAzureConfigDir() {
  auto configured = GetOptionalEnv("AZURE_CONFIG_DIR");
  if (!configured.empty()) {
    return configured;
  }
#ifdef _WIN32
  auto home = GetOptionalEnv("USERPROFILE");
  if (!home.empty()) {
    return home + "\\.azure";
  }
#else
  auto home = GetOptionalEnv("HOME");
  if (!home.empty()) {
    return home + "/.azure";
  }
#endif
  return string();
}

static bool ReadSmallRegularFile(const string &path, string &content_out) {
  static constexpr idx_t MAX_CACHE_FILE_BYTES = 16 * 1024 * 1024;
#ifndef _WIN32
  struct stat st;
  if (lstat(path.c_str(), &st) != 0 || !S_ISREG(st.st_mode)) {
    return false;
  }
  if (st.st_size <= 0 ||
      static_cast<idx_t>(st.st_size) > MAX_CACHE_FILE_BYTES) {
    return false;
  }
#endif
  std::ifstream input(path, std::ios::binary | std::ios::ate);
  if (!input.good()) {
    return false;
  }
  auto size = input.tellg();
  if (size <= 0 || static_cast<idx_t>(size) > MAX_CACHE_FILE_BYTES) {
    return false;
  }
  input.seekg(0, std::ios::beg);
  content_out.resize(static_cast<size_t>(size));
  if (!input.read(&content_out[0], size)) {
    content_out.clear();
    return false;
  }
  // Strip optional UTF-8 BOM written by Azure CLI on some platforms.
  if (content_out.size() >= 3 &&
      static_cast<unsigned char>(content_out[0]) == 0xEF &&
      static_cast<unsigned char>(content_out[1]) == 0xBB &&
      static_cast<unsigned char>(content_out[2]) == 0xBF) {
    content_out.erase(0, 3);
  }
  return true;
}

static void ReadActiveAzureCliProfile(const string &config_dir,
                                      string &tenant_id_out,
                                      string &username_out) {
#ifdef _WIN32
  auto profile_path = config_dir + "\\azureProfile.json";
#else
  auto profile_path = config_dir + "/azureProfile.json";
#endif
  string raw;
  if (!ReadSmallRegularFile(profile_path, raw)) {
    return;
  }
  auto *doc = yyjson_read(raw.c_str(), raw.size(), YYJSON_READ_NOFLAG);
  if (!doc) {
    return;
  }
  std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)> holder(doc,
                                                             yyjson_doc_free);
  auto *root = yyjson_doc_get_root(doc);
  if (!root || !yyjson_is_obj(root)) {
    return;
  }
  auto *subs = yyjson_obj_get(root, "subscriptions");
  if (!subs || !yyjson_is_arr(subs)) {
    return;
  }
  idx_t idx, max;
  yyjson_val *sub;
  yyjson_arr_foreach(subs, idx, max, sub) {
    if (!yyjson_is_obj(sub)) {
      continue;
    }
    auto *is_def = yyjson_obj_get(sub, "isDefault");
    if (!is_def || !yyjson_is_bool(is_def) || !yyjson_get_bool(is_def)) {
      continue;
    }
    auto *tid = yyjson_obj_get(sub, "tenantId");
    if (tid && yyjson_is_str(tid) && yyjson_get_str(tid)) {
      tenant_id_out = yyjson_get_str(tid);
    }
    auto *user = yyjson_obj_get(sub, "user");
    if (user && yyjson_is_obj(user)) {
      auto *uname = yyjson_obj_get(user, "name");
      if (uname && yyjson_is_str(uname) && yyjson_get_str(uname)) {
        username_out = yyjson_get_str(uname);
      }
    }
    break;
  }
}

static bool TryExchangeMsalRefreshToken(const string &tenant_id,
                                        const string &client_id,
                                        const string &refresh_token,
                                        string &token_out) {
  if (tenant_id.empty() || refresh_token.empty()) {
    return false;
  }
  static constexpr const char *AZ_CLI_DEFAULT_CLIENT_ID =
      "04b07795-8ddb-461a-bbee-02f9e1bf7b46";
  auto effective_client =
      client_id.empty() ? string(AZ_CLI_DEFAULT_CLIENT_ID) : client_id;
  try {
    HttpClient client(30000);
    auto url = string("https://login.microsoftonline.com/") + tenant_id +
               "/oauth2/v2.0/token";
    auto body = string("grant_type=refresh_token&client_id=") +
                UrlEncode(effective_client) +
                "&refresh_token=" + UrlEncode(refresh_token) +
                "&scope=" + UrlEncode(POWER_BI_SCOPE);
    auto response =
        client.Post(url, {}, body, "application/x-www-form-urlencoded");
    if (response.HasRequestError() || response.status >= 400) {
      return false;
    }
    auto doc = ReadJsonDocument(response, "MSAL refresh token");
    auto *root = yyjson_doc_get_root(doc.get());
    if (!root || !yyjson_is_obj(root)) {
      return false;
    }
    auto *access = yyjson_obj_get(root, "access_token");
    if (!access || !yyjson_is_str(access) || !yyjson_get_str(access)) {
      return false;
    }
    token_out = yyjson_get_str(access);
    if (DebugTimingsEnabled()) {
      std::fprintf(stderr, "[pbi_scanner] MSAL direct refresh_token hit\n");
    }
    return !token_out.empty();
  } catch (...) {
    return false;
  }
}

static bool TrySelectMsalCacheTokenFromJson(const string &raw,
                                            const string &active_tenant,
                                            const string &active_username,
                                            int64_t now_unix, string &token_out,
                                            string &refresh_token_out,
                                            string &refresh_client_id_out) {
  token_out.clear();
  refresh_token_out.clear();
  refresh_client_id_out.clear();
  // Fail closed when active Azure CLI profile cannot be determined so we never
  // return another tenant's or account's token; caller falls back to `az`.
  if (active_tenant.empty() || active_username.empty()) {
    return false;
  }

  auto *doc = yyjson_read(raw.c_str(), raw.size(), YYJSON_READ_NOFLAG);
  if (!doc) {
    return false;
  }
  std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)> holder(doc,
                                                             yyjson_doc_free);
  auto *root = yyjson_doc_get_root(doc);
  if (!root || !yyjson_is_obj(root)) {
    return false;
  }

  // Resolve active home_account_id requiring BOTH username AND tenant match.
  string active_home_account_id;
  auto *accounts = yyjson_obj_get(root, "Account");
  if (accounts && yyjson_is_obj(accounts)) {
    size_t idx, max;
    yyjson_val *key, *val;
    yyjson_obj_foreach(accounts, idx, max, key, val) {
      if (!yyjson_is_obj(val)) {
        continue;
      }
      auto *uname = yyjson_obj_get(val, "username");
      auto *hid = yyjson_obj_get(val, "home_account_id");
      auto *realm = yyjson_obj_get(val, "realm");
      if (!uname || !yyjson_is_str(uname) || !hid || !yyjson_is_str(hid)) {
        continue;
      }
      if (!StringUtil::CIEquals(yyjson_get_str(uname), active_username)) {
        continue;
      }
      string hid_str = yyjson_get_str(hid);
      bool realm_matches = false;
      if (realm && yyjson_is_str(realm) && yyjson_get_str(realm) &&
          *yyjson_get_str(realm)) {
        realm_matches =
            StringUtil::CIEquals(yyjson_get_str(realm), active_tenant);
      } else {
        auto dot = hid_str.find('.');
        if (dot != string::npos && dot + 1 < hid_str.size()) {
          realm_matches =
              StringUtil::CIEquals(hid_str.substr(dot + 1), active_tenant);
        }
      }
      if (realm_matches) {
        active_home_account_id = std::move(hid_str);
        break;
      }
    }
  }
  if (active_home_account_id.empty()) {
    return false;
  }

  auto min_expiry = now_unix + TOKEN_CACHE_EXPIRY_SKEW_SECONDS;
  auto *access_tokens = yyjson_obj_get(root, "AccessToken");
  if (access_tokens && yyjson_is_obj(access_tokens)) {
    int64_t best_expiry = 0;
    size_t idx, max;
    yyjson_val *key, *val;
    yyjson_obj_foreach(access_tokens, idx, max, key, val) {
      if (!yyjson_is_obj(val)) {
        continue;
      }
      auto *target = yyjson_obj_get(val, "target");
      auto *secret = yyjson_obj_get(val, "secret");
      auto *expires_on = yyjson_obj_get(val, "expires_on");
      auto *realm = yyjson_obj_get(val, "realm");
      auto *hid = yyjson_obj_get(val, "home_account_id");
      if (!target || !yyjson_is_str(target) || !secret ||
          !yyjson_is_str(secret) || !expires_on || !realm ||
          !yyjson_is_str(realm) || !hid || !yyjson_is_str(hid)) {
        continue;
      }
      auto target_lower = StringUtil::Lower(string(yyjson_get_str(target)));
      if (target_lower.find("analysis.windows.net/powerbi/api") ==
          string::npos) {
        continue;
      }
      int64_t exp = 0;
      if (yyjson_is_str(expires_on)) {
        try {
          exp = std::stoll(yyjson_get_str(expires_on));
        } catch (...) {
          continue;
        }
      } else if (yyjson_is_num(expires_on)) {
        exp = yyjson_get_sint(expires_on);
      }
      if (exp <= min_expiry) {
        continue;
      }
      bool tenant_ok =
          StringUtil::CIEquals(yyjson_get_str(realm), active_tenant);
      bool account_ok =
          StringUtil::CIEquals(yyjson_get_str(hid), active_home_account_id);
      if (tenant_ok && account_ok && exp > best_expiry) {
        best_expiry = exp;
        token_out = yyjson_get_str(secret);
      }
    }
    if (!token_out.empty()) {
      return true;
    }
  }

  // Locate a matching refresh token for the exact active account.
  auto *refresh_tokens = yyjson_obj_get(root, "RefreshToken");
  if (refresh_tokens && yyjson_is_obj(refresh_tokens)) {
    size_t idx, max;
    yyjson_val *key, *val;
    yyjson_obj_foreach(refresh_tokens, idx, max, key, val) {
      if (!yyjson_is_obj(val)) {
        continue;
      }
      auto *secret = yyjson_obj_get(val, "secret");
      auto *hid = yyjson_obj_get(val, "home_account_id");
      if (!secret || !yyjson_is_str(secret) || !hid || !yyjson_is_str(hid)) {
        continue;
      }
      if (!StringUtil::CIEquals(yyjson_get_str(hid), active_home_account_id)) {
        continue;
      }
      refresh_token_out = yyjson_get_str(secret);
      auto *cid = yyjson_obj_get(val, "client_id");
      if (cid && yyjson_is_str(cid)) {
        refresh_client_id_out = yyjson_get_str(cid);
      }
      break;
    }
  }
  return false;
}

static bool TryResolveTokenFromAzureCliMsalCache(string &token_out) {
  if (MsalCacheReadDisabled()) {
    return false;
  }
  auto config_dir = ResolveAzureConfigDir();
  if (config_dir.empty()) {
    return false;
  }
#ifdef _WIN32
  auto cache_path = config_dir + "\\msal_token_cache.json";
#else
  auto cache_path = config_dir + "/msal_token_cache.json";
#endif
  string raw;
  if (!ReadSmallRegularFile(cache_path, raw)) {
    return false;
  }

  string active_tenant;
  string active_username;
  ReadActiveAzureCliProfile(config_dir, active_tenant, active_username);

  string refresh_token;
  string refresh_client_id;
  if (TrySelectMsalCacheTokenFromJson(raw, active_tenant, active_username,
                                      CurrentUnixSeconds(), token_out,
                                      refresh_token, refresh_client_id)) {
    if (DebugTimingsEnabled()) {
      std::fprintf(stderr, "[pbi_scanner] MSAL disk cache token hit\n");
    }
    return true;
  }
  if (!refresh_token.empty() &&
      TryExchangeMsalRefreshToken(active_tenant, refresh_client_id,
                                  refresh_token, token_out)) {
    return true;
  }
  return false;
}

static string ResolveAzureCliModeUncached() {
  RejectUnsupportedBrowserAuth(
      "azure_cli auth is not supported in DuckDB-Wasm; pass access_token "
      "explicitly or route token acquisition through the host application");
  string fast_token;
  if (TryResolveTokenFromAzureCliMsalCache(fast_token)) {
    return fast_token;
  }
#ifdef _WIN32
  static constexpr const char *stderr_redirection = " 2>NUL";
#else
  static constexpr const char *stderr_redirection = " 2>/dev/null";
#endif
  string command = string("az account get-access-token --scope ") +
                   POWER_BI_SCOPE + " --query accessToken -o tsv" +
                   stderr_redirection;
  auto *pipe = PBI_XMLA_POPEN(command.c_str(), "r");
  if (!pipe) {
    throw IOException("failed to invoke Azure CLI");
  }

  string output;
  char buffer[512];
  while (fgets(buffer, sizeof(buffer), pipe) != nullptr) {
    output += buffer;
  }
  auto exit_code = PBI_XMLA_PCLOSE(pipe);
  auto token = Trimmed(output);
  if (exit_code != 0 || token.empty()) {
    throw IOException("Azure CLI token acquisition failed; run az login with "
                      "the Power BI scope first");
  }
  return token;
}

static ServicePrincipalCredentials
ResolveServicePrincipalCredentialsFromEnv(bool allow_legacy_fallback) {
  ServicePrincipalCredentials credentials;
  credentials.tenant_id = GetOptionalEnv("AZURE_TENANT_ID");
  credentials.client_id = GetOptionalEnv("AZURE_CLIENT_ID");
  credentials.client_secret = GetOptionalEnv("AZURE_CLIENT_SECRET");
  if (credentials.IsComplete() || !allow_legacy_fallback) {
    return credentials;
  }

  if (credentials.tenant_id.empty()) {
    credentials.tenant_id = GetOptionalEnv("PBI_XMLA_TENANT_ID");
  }
  if (credentials.client_id.empty()) {
    credentials.client_id = GetOptionalEnv("PBI_XMLA_CLIENT_ID");
  }
  if (credentials.client_secret.empty()) {
    credentials.client_secret = GetOptionalEnv("PBI_XMLA_CLIENT_SECRET");
  }
  return credentials;
}

static ServicePrincipalCredentials
ResolveServicePrincipalCredentials(const named_argument_map_t &named_parameters,
                                   bool allow_legacy_env_fallback) {
  auto env_credentials =
      ResolveServicePrincipalCredentialsFromEnv(allow_legacy_env_fallback);

  ServicePrincipalCredentials credentials;
  credentials.tenant_id =
      GetOptionalNamedParameter(named_parameters, "tenant_id");
  credentials.client_id =
      GetOptionalNamedParameter(named_parameters, "client_id");
  credentials.client_secret =
      GetOptionalNamedParameter(named_parameters, "client_secret");

  if (credentials.tenant_id.empty()) {
    credentials.tenant_id = env_credentials.tenant_id;
  }
  if (credentials.client_id.empty()) {
    credentials.client_id = env_credentials.client_id;
  }
  if (credentials.client_secret.empty()) {
    credentials.client_secret = env_credentials.client_secret;
  }
  return credentials;
}

static string SanitizeOAuthErrorBody(const string &body) {
  auto *document = yyjson_read(body.c_str(), body.size(), YYJSON_READ_NOFLAG);
  if (document) {
    std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)> holder(document,
                                                               yyjson_doc_free);
    auto *root = yyjson_doc_get_root(document);
    if (root && yyjson_is_obj(root)) {
      auto *err = yyjson_obj_get(root, "error");
      auto *desc = yyjson_obj_get(root, "error_description");
      string out;
      if (err && yyjson_is_str(err) && yyjson_get_str(err)) {
        out = yyjson_get_str(err);
      }
      if (desc && yyjson_is_str(desc) && yyjson_get_str(desc)) {
        if (!out.empty()) {
          out += ": ";
        }
        out += yyjson_get_str(desc);
      }
      if (!out.empty()) {
        if (out.size() > 256) {
          out.resize(256);
        }
        return out;
      }
      return "oauth error response";
    }
  }
  auto lower = StringUtil::Lower(body);
  if (lower.find("client_secret") != string::npos ||
      lower.find("refresh_token") != string::npos ||
      lower.find("access_token") != string::npos) {
    return "oauth error response (redacted)";
  }
  auto trimmed = Trimmed(body);
  if (trimmed.size() > 256) {
    trimmed.resize(256);
  }
  return trimmed;
}

static std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)>
ReadJsonDocument(const HttpResponse &response, const string &label) {
  if (response.HasRequestError()) {
    throw IOException("%s request failed: %s", label, response.request_error);
  }
  if (response.status >= 400) {
    throw IOException("%s request http %d: %s", label, response.status,
                      SanitizeOAuthErrorBody(response.body));
  }

  auto *document = yyjson_read(response.body.c_str(), response.body.size(),
                               YYJSON_READ_NOFLAG);
  if (!document) {
    throw IOException("%s response was not valid JSON", label);
  }
  return std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)>(document,
                                                             yyjson_doc_free);
}

static string GetRequiredJSONString(yyjson_val *object, const char *key,
                                    const string &label) {
  auto *value = yyjson_obj_get(object, key);
  if (!value || !yyjson_is_str(value) || !yyjson_get_str(value)) {
    throw IOException("%s response did not include %s", label, key);
  }
  return yyjson_get_str(value);
}

static string
AcquireServicePrincipalToken(const ServicePrincipalCredentials &credentials) {
  auto cache_key = ServicePrincipalCacheKey("service_principal", credentials);
  return ResolveCachedAccessToken(cache_key, [&]() {
    return AcquireServicePrincipalTokenUncached(credentials);
  });
}

static string AcquireServicePrincipalTokenUncached(
    const ServicePrincipalCredentials &credentials) {
  HttpClient client(300000);
  auto url = string("https://login.microsoftonline.com/") +
             credentials.tenant_id + "/oauth2/v2.0/token";
  auto body = string("grant_type=client_credentials&client_id=") +
              UrlEncode(credentials.client_id) +
              "&client_secret=" + UrlEncode(credentials.client_secret) +
              "&scope=" + UrlEncode(POWER_BI_SCOPE);
  auto response =
      client.Post(url, {}, body, "application/x-www-form-urlencoded");
  auto doc_holder = ReadJsonDocument(response, "service principal token");
  auto *root = yyjson_doc_get_root(doc_holder.get());
  if (!root || !yyjson_is_obj(root)) {
    throw IOException("service principal token response was not a JSON object");
  }
  return GetRequiredJSONString(root, "access_token", "service principal token");
}

static string
ResolveServicePrincipalMode(const named_argument_map_t &named_parameters) {
  RejectUnsupportedBrowserAuth(
      "service_principal auth is not supported in browser DuckDB-Wasm; pass "
      "access_token explicitly or use a backend/proxy to acquire tokens");
  auto credentials = ResolveServicePrincipalCredentials(named_parameters, true);
  if (!credentials.IsComplete()) {
    throw InvalidInputException(
        "service_principal auth requires tenant_id, client_id, and "
        "client_secret or standard Azure environment variables");
  }
  return AcquireServicePrincipalToken(credentials);
}

static string ResolveSessionAuthMode(ClientContext &context) {
  Value auth_mode_setting;
  if (!context.TryGetCurrentSetting("pbi_scanner_auth_mode",
                                    auth_mode_setting) ||
      auth_mode_setting.IsNull()) {
    return string();
  }
  auto auth_mode = StringUtil::Lower(Trimmed(auth_mode_setting.ToString()));
  if (auth_mode == "cli") {
    return "azure_cli";
  }
  return auth_mode;
}

static string
ResolveDirectAuthMode(ClientContext &context,
                      const named_argument_map_t &named_parameters) {
  auto auth_mode = StringUtil::Lower(
      GetOptionalNamedParameter(named_parameters, "auth_mode"));
  if (!auth_mode.empty()) {
    if (auth_mode == "cli") {
      return "azure_cli";
    }
    return auth_mode;
  }
  auth_mode = ResolveSessionAuthMode(context);
  if (!auth_mode.empty()) {
    return auth_mode;
  }
  if (HasNonNullNamedParameter(named_parameters, "access_token")) {
    return "access_token";
  }
  if (HasNonNullNamedParameter(named_parameters, "tenant_id") ||
      HasNonNullNamedParameter(named_parameters, "client_id") ||
      HasNonNullNamedParameter(named_parameters, "client_secret")) {
    return "service_principal";
  }
  return string();
}

static string
ResolveDirectAccessToken(ClientContext &context,
                         const named_argument_map_t &named_parameters) {
  auto auth_mode = ResolveDirectAuthMode(context, named_parameters);
  if (auth_mode.empty() || auth_mode == "access_token") {
    return ResolveAccessTokenMode(named_parameters);
  }
  if (auth_mode == "azure_cli" || auth_mode == "cli") {
    return ResolveAzureCliMode();
  }
  if (auth_mode == "service_principal") {
    return ResolveServicePrincipalMode(named_parameters);
  }
  throw InvalidInputException("unsupported auth_mode \"%s\"", auth_mode);
}

static vector<string> ParseChain(const string &chain) {
  vector<string> result;
  auto members =
      chain.empty() ? vector<string>{"default"} : StringUtil::Split(chain, ';');
  for (const auto &member : members) {
    auto normalized_member = StringUtil::Lower(Trimmed(member));
    if (normalized_member.empty()) {
      continue;
    }
    if (normalized_member == "default") {
      for (const auto *default_member : SUPPORTED_DEFAULT_CHAIN) {
        if (std::find(result.begin(), result.end(), default_member) ==
            result.end()) {
          result.emplace_back(default_member);
        }
      }
      continue;
    }
    if (std::find(result.begin(), result.end(), normalized_member) ==
        result.end()) {
      result.push_back(normalized_member);
    }
  }
  if (result.empty()) {
    for (const auto *default_member : SUPPORTED_DEFAULT_CHAIN) {
      result.emplace_back(default_member);
    }
  }
  return result;
}

static string ResolveCredentialChainSecret(const KeyValueSecret &secret,
                                           const string &secret_name) {
  if (!PbiSupportsNativeAuth()) {
    throw InvalidInputException(
        "Azure credential_chain secret \"%s\" is not supported in "
        "DuckDB-Wasm; pass access_token explicitly",
        secret_name.c_str());
  }
  auto chain = ParseChain(GetOptionalSecretValue(secret, "chain"));
  vector<string> failures;
  vector<string> unsupported;

  for (const auto &provider : chain) {
    try {
      if (provider == "cli") {
        return ResolveAzureCliMode();
      }
      if (provider == "env") {
        auto credentials = ResolveServicePrincipalCredentialsFromEnv(true);
        if (!credentials.IsComplete()) {
          throw InvalidInputException(
              "standard Azure environment variables AZURE_TENANT_ID, "
              "AZURE_CLIENT_ID, and AZURE_CLIENT_SECRET are required");
        }
        return AcquireServicePrincipalToken(credentials);
      }
      if (provider == "managed_identity" || provider == "workload_identity") {
        unsupported.push_back(provider);
        continue;
      }
      unsupported.push_back(provider);
    } catch (const Exception &ex) {
      failures.push_back(provider + ": " + string(ex.what()));
    } catch (const std::exception &ex) {
      failures.push_back(provider + ": " + string(ex.what()));
    }
  }

  string message =
      "Secret \"" + secret_name + "\" did not yield a Power BI token";
  if (!unsupported.empty()) {
    message +=
        "; unsupported chain providers: " + StringUtil::Join(unsupported, ", ");
  }
  if (!failures.empty()) {
    message += "; attempts failed: " + StringUtil::Join(failures, " | ");
  }
  throw IOException("%s", message);
}

static string ResolveServicePrincipalSecret(const KeyValueSecret &secret,
                                            const string &secret_name) {
  if (!PbiSupportsNativeAuth()) {
    throw InvalidInputException(
        "Azure service_principal secret \"%s\" is not supported in browser "
        "DuckDB-Wasm; pass access_token explicitly or use a backend/proxy",
        secret_name.c_str());
  }
  ServicePrincipalCredentials credentials;
  credentials.tenant_id = GetOptionalSecretValue(secret, "tenant_id");
  credentials.client_id = GetOptionalSecretValue(secret, "client_id");
  credentials.client_secret = GetOptionalSecretValue(secret, "client_secret");

  auto client_certificate_path =
      GetOptionalSecretValue(secret, "client_certificate_path");
  if (credentials.client_secret.empty() && !client_certificate_path.empty()) {
    throw InvalidInputException("Secret \"%s\" uses client_certificate_path, "
                                "which is not supported yet",
                                secret_name);
  }
  if (!credentials.IsComplete()) {
    throw InvalidInputException(
        "Secret \"%s\" must include tenant_id, client_id, and client_secret",
        secret_name);
  }
  return AcquireServicePrincipalToken(credentials);
}

static string ResolveSecretBackedAccessToken(ClientContext &context,
                                             const string &secret_name) {
  auto &secret_manager = SecretManager::Get(context);
  auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
  auto secret_entry = secret_manager.GetSecretByName(transaction, secret_name);
  if (!secret_entry || !secret_entry->secret) {
    throw InvalidInputException("Secret \"%s\" was not found", secret_name);
  }

  auto &base_secret = *secret_entry->secret;
  if (!StringUtil::CIEquals(base_secret.GetType().GetIdentifierName(),
                            "azure")) {
    throw InvalidInputException("Secret \"%s\" must be TYPE azure",
                                secret_name);
  }

  auto *key_value_secret =
      dynamic_cast<const KeyValueSecret *>(secret_entry->secret.get());
  if (!key_value_secret) {
    throw InvalidInputException("Secret \"%s\" is not a key-value secret",
                                secret_name);
  }

  auto provider =
      StringUtil::Lower(Trimmed(base_secret.GetProvider().GetIdentifierName()));
  if (provider == "credential_chain") {
    return ResolveCredentialChainSecret(*key_value_secret, secret_name);
  }
  if (provider == "service_principal") {
    return ResolveServicePrincipalSecret(*key_value_secret, secret_name);
  }
  if (provider == "config") {
    throw InvalidInputException("Secret \"%s\" uses azure provider config, "
                                "which is not supported for Power BI auth",
                                secret_name);
  }
  if (provider == "managed_identity" || provider == "workload_identity") {
    throw InvalidInputException(
        "Secret \"%s\" uses azure provider %s, which is not implemented yet",
        secret_name, provider);
  }
  throw InvalidInputException(
      "Secret \"%s\" uses unsupported azure provider %s", secret_name,
      provider);
}

} // namespace

string
ResolvePowerBIAccessToken(ClientContext &context,
                          const PowerBIConnectionConfig &connection_config,
                          const named_argument_map_t &named_parameters) {
  if (HasDirectAuthInputs(named_parameters)) {
    return ResolveDirectAccessToken(context, named_parameters);
  }

  auto secret_name =
      ResolveSecretReference(connection_config, named_parameters);
  if (!secret_name.empty()) {
    return ResolveSecretBackedAccessToken(context, secret_name);
  }

  return ResolveDirectAccessToken(context, named_parameters);
}

static string ExtractExceptionMessage(const string &error_text) {
  auto *document =
      yyjson_read(error_text.c_str(), error_text.size(), YYJSON_READ_NOFLAG);
  if (!document) {
    return error_text;
  }
  std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)> doc_holder(
      document, yyjson_doc_free);
  auto *root = yyjson_doc_get_root(document);
  if (!root || !yyjson_is_obj(root)) {
    return error_text;
  }
  auto *message = yyjson_obj_get(root, "exception_message");
  if (!message || !yyjson_is_str(message) || !yyjson_get_str(message)) {
    return error_text;
  }
  return yyjson_get_str(message);
}

string ExtractPrincipalScopeForCache(const string &access_token) {
  auto trimmed = Trimmed(access_token);
  if (trimmed.empty()) {
    return string();
  }
  auto first_dot = trimmed.find('.');
  if (first_dot != string::npos) {
    auto second_dot = trimmed.find('.', first_dot + 1);
    if (second_dot != string::npos && second_dot > first_dot + 1) {
      string payload;
      if (DecodeBase64Url(
              trimmed.substr(first_dot + 1, second_dot - first_dot - 1),
              payload)) {
        auto *doc =
            yyjson_read(payload.c_str(), payload.size(), YYJSON_READ_NOFLAG);
        if (doc) {
          std::unique_ptr<yyjson_doc, void (*)(yyjson_doc *)> holder(
              doc, yyjson_doc_free);
          auto *root = yyjson_doc_get_root(doc);
          if (root && yyjson_is_obj(root)) {
            auto get_claim = [&](const char *name) -> string {
              auto *v = yyjson_obj_get(root, name);
              return (v && yyjson_is_str(v) && yyjson_get_str(v))
                         ? string(yyjson_get_str(v))
                         : string();
            };
            auto tid = get_claim("tid");
            auto oid = get_claim("oid");
            auto sub = get_claim("sub");
            auto appid = get_claim("appid");
            if (!tid.empty() || !oid.empty() || !sub.empty() ||
                !appid.empty()) {
              return "jwt:" + HashSensitiveValue(tid + "|" + oid + "|" + sub +
                                                 "|" + appid);
            }
          }
        }
      }
    }
  }
  return "tok:" + HashSensitiveValue(trimmed);
}

bool TrySelectMsalTokenForTesting(const string &cache_json,
                                  const string &active_tenant,
                                  const string &active_username,
                                  int64_t now_unix, string &token_out) {
  string unused_rt;
  string unused_cid;
  return TrySelectMsalCacheTokenFromJson(cache_json, active_tenant,
                                         active_username, now_unix, token_out,
                                         unused_rt, unused_cid);
}

string TestServicePrincipalAuthErrorMessage(const string &test_case) {
  HttpResponse response;
  if (test_case == "request_error") {
    response.request_error = "simulated_request_error";
  } else if (test_case == "http_error") {
    response.status = 401;
    response.body = "denied";
  } else if (test_case == "invalid_json") {
    response.status = 200;
    response.body = "{not-json}";
  } else if (test_case == "missing_access_token") {
    response.status = 200;
    response.body = R"({"token_type":"Bearer"})";
  } else {
    throw InvalidInputException("unknown auth test case \"%s\"", test_case);
  }

  try {
    auto document = ReadJsonDocument(response, "service principal token");
    auto *root = yyjson_doc_get_root(document.get());
    if (!root || !yyjson_is_obj(root)) {
      throw IOException(
          "service principal token response was not a JSON object");
    }
    GetRequiredJSONString(root, "access_token", "service principal token");
    return string();
  } catch (const Exception &ex) {
    return ExtractExceptionMessage(ex.what());
  } catch (const std::exception &ex) {
    return ExtractExceptionMessage(ex.what());
  }
}

} // namespace duckdb
