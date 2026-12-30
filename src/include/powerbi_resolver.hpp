#pragma once

#include "connection_string.hpp"

#include <string>

namespace duckdb {

struct PowerBIResolvedTarget {
  std::string workspace_name;
  std::string workspace_id;
  std::string workspace_type;
  std::string capacity_object_id;
  std::string capacity_uri;
  std::string dataset_name;
  std::string dataset_id;
  std::string internal_catalog;
  std::string aixl_url;
  std::string fixed_cluster_uri;
  std::string core_server_name;
  std::string generate_as_token_url;
};

PowerBIResolvedTarget
ResolvePowerBITarget(const PowerBIEndpoint &endpoint,
                     const std::string &database,
                     const std::string &access_token, int64_t timeout_ms,
                     std::string *prefetched_mwc_token = nullptr,
                     bool skip_xmla_cluster = false);

std::string GeneratePowerBIXmlaToken(const PowerBIEndpoint &endpoint,
                                     PowerBIResolvedTarget &target,
                                     const std::string &access_token,
                                     int64_t timeout_ms,
                                     bool bypass_mwc_cache = false);

std::string ResolveLegacyPowerBIXmlaUrl(const PowerBIEndpoint &endpoint,
                                        const PowerBIResolvedTarget &target,
                                        const std::string &access_token,
                                        int64_t timeout_ms);

bool IsTrustedPowerBIRedirectUrlForTesting(const std::string &url,
                                           const std::string &original_host);

} // namespace duckdb
