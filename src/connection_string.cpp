#include "connection_string.hpp"
#include "pbi_scanner_util.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

#include <cstdlib>

namespace duckdb {

static std::string UrlDecodePathSegment(const std::string &value) {
  std::string decoded;
  decoded.reserve(value.size());

  for (size_t i = 0; i < value.size(); i++) {
    if (value[i] == '%' && i + 2 < value.size() &&
        StringUtil::CharacterIsHex(value[i + 1]) &&
        StringUtil::CharacterIsHex(value[i + 2])) {
      auto hex = value.substr(i + 1, 2);
      auto decoded_char =
          static_cast<char>(std::strtol(hex.c_str(), nullptr, 16));
      decoded.push_back(decoded_char);
      i += 2;
      continue;
    }
    decoded.push_back(value[i]);
  }

  return decoded;
}

static bool HasInvalidAuthorityChars(const std::string &authority) {
  for (unsigned char c : authority) {
    if (c <= 0x20 || c >= 0x7F || c == '?' || c == '#' || c == '@' ||
        c == '\\' || c == '/') {
      return true;
    }
  }
  return false;
}

static std::string ExtractUrlAuthorityHost(const std::string &data_source) {
  auto lower = StringUtil::Lower(data_source);
  idx_t scheme_len = 0;
  if (StringUtil::StartsWith(lower, "https://")) {
    scheme_len = 8;
  } else if (StringUtil::StartsWith(lower, "http://")) {
    scheme_len = 7;
  } else {
    return std::string();
  }

  auto remainder = data_source.substr(scheme_len);
  auto delim_pos = remainder.find_first_of("/?#\\");
  auto authority = delim_pos == std::string::npos
                       ? remainder
                       : remainder.substr(0, delim_pos);
  authority = Trimmed(authority);
  if (authority.empty() || HasInvalidAuthorityChars(authority)) {
    return std::string();
  }

  if (!authority.empty() && authority.front() == '[') {
    auto end_bracket = authority.find(']');
    if (end_bracket == std::string::npos || end_bracket <= 1) {
      return std::string();
    }
    return StringUtil::Lower(authority.substr(1, end_bracket - 1));
  }

  auto colon_pos = authority.rfind(':');
  if (colon_pos != std::string::npos) {
    return StringUtil::Lower(authority.substr(0, colon_pos));
  }
  return StringUtil::Lower(authority);
}

static bool IsLoopbackXmlaHost(const std::string &data_source) {
  auto host = ExtractUrlAuthorityHost(data_source);
  return host == "127.0.0.1" || host == "localhost" || host == "::1" ||
         host == "0:0:0:0:0:0:0:1";
}

static bool IsDirectXmlaDataSource(const std::string &data_source) {
  auto lower = StringUtil::Lower(data_source);
  if (StringUtil::StartsWith(lower, "https://")) {
    return data_source.find("/xmla?") != std::string::npos;
  }
  if (StringUtil::StartsWith(lower, "http://")) {
    if (!IsLoopbackXmlaHost(data_source)) {
      return false;
    }
    return data_source.find("/xmla") != std::string::npos;
  }
  return false;
}

PowerBIEndpoint ParsePowerBIEndpoint(const std::string &raw) {
  auto trimmed = Trimmed(raw);
  if (trimmed.empty()) {
    throw InvalidInputException("Data Source is required");
  }

  auto scheme_pos = trimmed.find("://");
  if (scheme_pos == string::npos) {
    throw InvalidInputException("Data Source must use powerbi://");
  }

  auto scheme = trimmed.substr(0, scheme_pos);
  if (!StringUtil::CIEquals(scheme, "powerbi")) {
    throw InvalidInputException("Data Source must use powerbi://");
  }

  auto remainder = trimmed.substr(scheme_pos + 3);
  auto path_pos = remainder.find('/');
  auto host =
      path_pos == string::npos ? remainder : remainder.substr(0, path_pos);
  host = Trimmed(host);
  if (host.empty()) {
    throw InvalidInputException("Data Source host is required");
  }
  auto host_lower = StringUtil::Lower(host);
  bool is_localhost_desktop_candidate =
      host_lower == "localhost" ||
      StringUtil::StartsWith(host_lower, "localhost:");
  if (!is_localhost_desktop_candidate && HasInvalidAuthorityChars(host)) {
    throw InvalidInputException("Data Source host contains invalid characters");
  }

  auto path = path_pos == std::string::npos ? std::string()
                                            : remainder.substr(path_pos + 1);
  bool read_only = false;
  auto query_pos = path.find('?');
  if (query_pos != std::string::npos) {
    auto query = StringUtil::Lower(Trimmed(path.substr(query_pos + 1)));
    path = path.substr(0, query_pos);
    auto params = StringUtil::Split(query, '&');
    for (const auto &param : params) {
      auto p = Trimmed(param);
      if (p == "readonly" || p == "readonly=true" || p == "readonly=1") {
        read_only = true;
      } else if (p == "readwrite") {
        read_only = false;
      }
    }
  }
  while (!path.empty() && path.back() == '/') {
    path.pop_back();
  }
  auto last_slash = path.find_last_of('/');
  auto workspace_segment =
      last_slash == std::string::npos ? path : path.substr(last_slash + 1);
  workspace_segment = Trimmed(workspace_segment);
  if (workspace_segment.empty()) {
    throw InvalidInputException("Data Source workspace name is required");
  }

  return PowerBIEndpoint{trimmed, host, UrlDecodePathSegment(workspace_segment),
                         read_only};
}

PowerBIConnectionConfig ParsePowerBIConnectionString(const std::string &raw) {
  auto trimmed = Trimmed(raw);
  if (trimmed.empty()) {
    throw InvalidInputException("connection_string is required");
  }

  PowerBIConnectionConfig result;
  result.raw = trimmed;

  auto segments = StringUtil::Split(trimmed, ';');
  for (const auto &segment : segments) {
    auto part = Trimmed(segment);
    if (part.empty()) {
      continue;
    }

    auto equals_pos = part.find('=');
    if (equals_pos == std::string::npos) {
      throw InvalidInputException("Invalid connection string segment \"%s\"",
                                  part.c_str());
    }

    auto key = Trimmed(part.substr(0, equals_pos));
    auto value = Trimmed(part.substr(equals_pos + 1));
    if (StringUtil::CIEquals(key, "Data Source")) {
      result.data_source = value;
    } else if (StringUtil::CIEquals(key, "Initial Catalog")) {
      result.initial_catalog = value;
    } else if (StringUtil::CIEquals(key, "Secret")) {
      result.secret_name = value;
    } else if (StringUtil::CIEquals(key, "EffectiveUserName")) {
      result.effective_user_name = value;
    } else if (StringUtil::CIEquals(key, "TimeoutMs")) {
      if (value.empty()) {
        throw InvalidInputException("TimeoutMs must not be empty");
      }
      try {
        result.timeout_ms = std::stoll(value);
      } catch (const std::exception &) {
        throw InvalidInputException("TimeoutMs must be an integer");
      }
      if (result.timeout_ms <= 0) {
        throw InvalidInputException("TimeoutMs must be greater than zero");
      }
      result.has_timeout_ms = true;
    }
  }

  if (Trimmed(result.data_source).empty()) {
    throw InvalidInputException("Data Source is required");
  }
  if (Trimmed(result.initial_catalog).empty()) {
    throw InvalidInputException("Initial Catalog is required");
  }

  if (IsDirectXmlaDataSource(result.data_source)) {
    result.is_direct_xmla = true;
  } else {
    result.endpoint = ParsePowerBIEndpoint(result.data_source);
    auto host = StringUtil::Lower(result.endpoint.host);
    if (host == "localhost" || StringUtil::StartsWith(host, "localhost:")) {
      auto port = host == "localhost" ? string()
                                      : host.substr(sizeof("localhost:") - 1);
      uint32_t number = 0;
      if (!port.empty() && port.size() <= 5 &&
          port.find_first_not_of("0123456789") == string::npos) {
        number = static_cast<uint32_t>(std::stoul(port));
      }
      if (number == 0 || number > 65535) {
        throw InvalidInputException(
            "Power BI Desktop requires a localhost port from 1 to 65535");
      }
      result.desktop_port = static_cast<uint16_t>(number);
    }
  }
  return result;
}

} // namespace duckdb
