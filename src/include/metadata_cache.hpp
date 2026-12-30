#pragma once

#include "connection_string.hpp"
#include "powerbi_resolver.hpp"
#include "xmla.hpp"

#include <string>
#include <vector>

namespace duckdb {

bool TryGetCachedTarget(const PowerBIConnectionConfig &config,
                        PowerBIResolvedTarget &target,
                        const std::string &principal_scope = "");
void StoreCachedTarget(const PowerBIConnectionConfig &config,
                       const PowerBIResolvedTarget &target,
                       const std::string &principal_scope = "");
void InvalidateCachedTarget(const PowerBIConnectionConfig &config,
                            const std::string &principal_scope = "");

bool TryGetCachedSchema(const PowerBIResolvedTarget &target,
                        const std::string &dax_text,
                        const std::string &effective_user_name,
                        std::vector<XmlaColumn> &columns,
                        bool arrow_transport = false,
                        const std::string &principal_scope = "",
                        bool read_only = false);
void StoreCachedSchema(const PowerBIResolvedTarget &target,
                       const std::string &dax_text,
                       const std::string &effective_user_name,
                       const std::vector<XmlaColumn> &columns,
                       bool arrow_transport = false,
                       const std::string &principal_scope = "",
                       bool read_only = false);
void InvalidateCachedSchema(const PowerBIResolvedTarget &target,
                            const std::string &dax_text,
                            const std::string &effective_user_name,
                            bool arrow_transport = false,
                            const std::string &principal_scope = "",
                            bool read_only = false);

void ClearMetadataMemoryCacheForTesting();
bool TestMetadataCacheRoundTrip();

} // namespace duckdb
