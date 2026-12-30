#pragma once

#include "duckdb/common/named_parameter_map.hpp"

#include <string>

namespace duckdb {

class ClientContext;
struct PowerBIConnectionConfig;

string
ResolvePowerBIAccessToken(ClientContext &context,
                          const PowerBIConnectionConfig &connection_config,
                          const named_argument_map_t &named_parameters);

string TestServicePrincipalAuthErrorMessage(const string &test_case);

//! Extracts a hashed, non-sensitive principal scope string (JWT tid+oid+sub or
//! token hash) for scoping metadata/schema caches across principals/tenants.
string ExtractPrincipalScopeForCache(const string &access_token);

//! Pure unit-test hook for Azure CLI MSAL token-cache selection logic.
bool TrySelectMsalTokenForTesting(const string &cache_json,
                                  const string &active_tenant,
                                  const string &active_username,
                                  int64_t now_unix, string &token_out);

void RejectUnsupportedBrowserAuth(const char *message);
void RejectUnsupportedBrowserAuthForTesting(const char *message);

} // namespace duckdb
