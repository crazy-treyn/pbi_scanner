#define CATCH_CONFIG_MAIN
#include "catch.hpp"

#include "arrow_ipc.hpp"
#include "auth.hpp"
#include "connection_string.hpp"
#include "pbi_platform.hpp"
#include "dax_column_names.hpp"
#include "dax_probe.hpp"
#include "dax_pushdown.hpp"
#include "metadata_cache.hpp"
#include "pbi_scanner_util.hpp"
#include "powerbi_arrow.hpp"
#include "powerbi_resolver.hpp"
#include "xmla.hpp"
#include "xmla_binxml.hpp"
#include "xpress.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/conjunction_filter.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/in_filter.hpp"
#include "duckdb/planner/filter/null_filter.hpp"

#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>

using namespace duckdb;

namespace {

// MS-BINXML SQL-MONEY (token 0x05) — SSAS / sx can emit scalar typed values
// from the BINXML grammar, not only the compact tokens observed in early tests.
constexpr const char *kBinXmlLegacyRate112_5 =
    "0f01010001ff0000000000040072006f006f00740000000201b40000000000060073006300"
    "680065006d006100000002419b00000000000b0063006f006d0070006c0065007800540079"
    "007000650000001900000006000004006e0061006d00650000000501030072006f00770002"
    "415b0000000000070065006c0065006d0065006e00740000004200000046000004006e0061"
    "006d006500000005010400520061007400650006000004007400790070006500000005010a"
    "007800730064003a0064006f00750062006c00650003040401310000000000030072006f00"
    "7700000002011e000000000004005200610074006500000002050105003100310032002e00"
    "350004040400";
constexpr const char *kBinXmlCompactRate112_5 =
    "dfff01b004f00472006f006f007400ef000001f801f00372006f007700ef000002f802f004"
    "5200610074006500ef000003f803040000000000205c40f7f7f7";
constexpr const char *kBinXmlSqlMoneyRate112_5 =
    "dfff01b004f00472006f006f007400ef000001f801f00372006f007700ef000002f802f004"
    "5200610074006500ef000003f80305882a110000000000f7f7f7";
constexpr const char *kBinXmlShortFirstText =
    "dfff01b004f00472006f006f007400ef000001f801f00372006f007700ef000002f802f004"
    "5200610074006500ef000003f80386f7f7f7";

static std::string DecodeHex(const std::string &hex) {
  if (hex.size() % 2 != 0) {
    throw InvalidInputException(
        "hex input must contain an even number of digits");
  }
  std::string result;
  result.reserve(hex.size() / 2);
  for (idx_t i = 0; i < hex.size(); i += 2) {
    auto high =
        DecodeHexDigit(hex[i], "hex input contained a non-hex character");
    auto low =
        DecodeHexDigit(hex[i + 1], "hex input contained a non-hex character");
    result.push_back(static_cast<char>((high << 4) | low));
  }
  return result;
}

static XmlaCoercionKind ParseCoercionKind(const string &kind_name) {
  auto normalized = StringUtil::Upper(Trimmed(kind_name));
  if (normalized == "INFER") {
    return XmlaCoercionKind::INFER;
  }
  if (normalized == "VARCHAR") {
    return XmlaCoercionKind::VARCHAR;
  }
  if (normalized == "BOOLEAN") {
    return XmlaCoercionKind::BOOLEAN;
  }
  if (normalized == "BIGINT") {
    return XmlaCoercionKind::BIGINT;
  }
  if (normalized == "UBIGINT") {
    return XmlaCoercionKind::UBIGINT;
  }
  if (normalized == "DOUBLE") {
    return XmlaCoercionKind::DOUBLE;
  }
  if (normalized == "DATE") {
    return XmlaCoercionKind::DATE;
  }
  if (normalized == "TIME") {
    return XmlaCoercionKind::TIME;
  }
  if (normalized == "TIMESTAMP") {
    return XmlaCoercionKind::TIMESTAMP;
  }
  if (normalized == "TIMESTAMP_TZ") {
    return XmlaCoercionKind::TIMESTAMP_TZ;
  }
  throw InvalidInputException("unknown XMLA coercion kind: " + kind_name);
}

static double RequireSingleDouble(const XmlaParseTestResult &parsed) {
  REQUIRE(parsed.fault_message.empty());
  REQUIRE(parsed.rows.size() == 1);
  REQUIRE(parsed.rows[0].size() == 1);
  return parsed.rows[0][0].GetValueUnsafe<double>();
}

static Value RequireSingleValue(const XmlaParseTestResult &parsed) {
  REQUIRE(parsed.fault_message.empty());
  REQUIRE(parsed.rows.size() == 1);
  REQUIRE(parsed.rows[0].size() == 1);
  return parsed.rows[0][0];
}

static std::string CoerceXmlTypeString(const std::string &raw_value,
                                       const std::string &kind_name) {
  auto kind = ParseCoercionKind(kind_name);
  auto value = CoerceXmlValueForTesting(raw_value, kind);
  return value.type().ToString();
}

static std::string CoerceXmlTextString(const std::string &raw_value,
                                       const std::string &kind_name) {
  auto kind = ParseCoercionKind(kind_name);
  auto value = CoerceXmlValueForTesting(raw_value, kind);
  if (value.IsNull()) {
    return "<NULL>";
  }
  return value.ToString();
}

static std::string JoinPipeDelimited(const std::vector<string> &values) {
  string joined;
  for (idx_t i = 0; i < values.size(); i++) {
    if (i > 0) {
      joined.push_back('|');
    }
    joined += values[i];
  }
  return joined;
}

static std::vector<string> SplitPipeDelimited(const string &input) {
  std::vector<string> values;
  idx_t start = 0;
  for (idx_t i = 0; i <= input.size(); i++) {
    if (i == input.size() || input[i] == '|') {
      values.push_back(input.substr(start, i - start));
      start = i + 1;
    }
  }
  return values;
}

} // namespace

TEST_CASE("XMLA chunked parse", "[xmla][smoke]") {
  auto parsed = ParseXmlaChunksForTesting(
      {"<?xml version=\"1.0\" encoding=\"utf-8\"?><root><schema "
       "xmlns:xsd=\"http://www.w3.org/2001/"
       "XMLSchema\"><xsd:schema><xsd:complexType "
       "name=\"row\"><xsd:sequence><xsd:element name=\"Rate\" "
       "type=\"xsd:double\" "
       "/></xsd:sequence></xsd:complexType></xsd:schema></"
       "schema><row><Rate>1.125E2</Ra",
       "te></row></root>"});
  REQUIRE(RequireSingleDouble(parsed) == Approx(112.5));
}

TEST_CASE("BINXML double parse", "[xmla]") {
  REQUIRE(RequireSingleDouble(ParseBinXmlForTesting(
              DecodeHex(kBinXmlLegacyRate112_5))) == Approx(112.5));
  REQUIRE(RequireSingleDouble(ParseBinXmlForTesting(
              DecodeHex(kBinXmlCompactRate112_5))) == Approx(112.5));
  REQUIRE(RequireSingleDouble(ParseBinXmlForTesting(
              DecodeHex(kBinXmlSqlMoneyRate112_5))) == Approx(112.5));
}

TEST_CASE("BINXML first text", "[xmla]") {
  auto short_text = RequireSingleValue(
      ParseBinXmlForTesting(DecodeHex(kBinXmlShortFirstText)));
  REQUIRE(short_text.ToString().size() == 4);

  auto money_text = RequireSingleValue(
      ParseBinXmlForTesting(DecodeHex(kBinXmlSqlMoneyRate112_5)));
  REQUIRE(money_text.ToString() == "112.5");
}

TEST_CASE("Streaming SX double parse", "[xmla]") {
  auto decoded = DecodeHex(kBinXmlCompactRate112_5);
  auto decoded_money = DecodeHex(kBinXmlSqlMoneyRate112_5);

  REQUIRE(RequireSingleDouble(ParseStreamingSxRowsForTesting(decoded, 1)) ==
          Approx(112.5));
  REQUIRE(RequireSingleDouble(ParseStreamingSxRowsForTesting(decoded, 7)) ==
          Approx(112.5));
  REQUIRE(RequireSingleDouble(ParseStreamingSxRowsForTesting(
              decoded_money, 3)) == Approx(112.5));
}

TEST_CASE("Metadata cache roundtrip", "[metadata_cache]") {
  REQUIRE(TestMetadataCacheRoundTrip());
}

TEST_CASE("DAX schema probe", "[dax_probe]") {
  REQUIRE(BuildDaxSchemaProbeForTesting("EVALUATE 'Fact Allocation'", 100) ==
          "EVALUATE TOPN(100, 'Fact Allocation')");
  REQUIRE(BuildDaxSchemaProbeForTesting("EVALUATE ROW(\"x\", 1) ORDER BY [x]",
                                        10) ==
          "EVALUATE TOPN(10, ROW(\"x\", 1))");
  REQUIRE(
      BuildDaxSchemaProbeForTesting("EVALUATE ROW(\"x\", 1) ORDER\r\n  BY [x]",
                                    10) == "EVALUATE TOPN(10, ROW(\"x\", 1))");
  for (auto comment : {"// explanation", "-- explanation"}) {
    auto expression = string("ROW(\"x\", 1) ") + comment;
    REQUIRE(BuildDaxSchemaProbeForTesting("EVALUATE " + expression, 100) ==
            "EVALUATE TOPN(100, " + expression + "\n)");
  }

  auto summarizing = StringUtil::Replace(
      BuildDaxSchemaProbeForTesting(
          "DEFINE MEASURE T[m] = 1 EVALUATE SUMMARIZECOLUMNS(T[c], \"m\", [m])",
          5),
      "\n", "|");
  REQUIRE(summarizing == "DEFINE MEASURE T[m] = 1 |EVALUATE TOPN(5, "
                         "SUMMARIZECOLUMNS(T[c], \"m\", [m]))");

  REQUIRE(BuildDaxSchemaProbeForTesting(
              "EVALUATE ROW(\"text\", \"ORDER BY ignored\")", 3) ==
          "EVALUATE TOPN(3, ROW(\"text\", \"ORDER BY ignored\"))");
  REQUIRE(BuildDaxSchemaProbeForTesting(
              "EVALUATE VAR X = ROW(\"x\", 1) RETURN X", 100) ==
          "EVALUATE VAR X = ROW(\"x\", 1) RETURN X");
  REQUIRE(BuildDaxSchemaProbeForTesting("EVALUATE ROW(\"x\", 1)", 0) ==
          "EVALUATE ROW(\"x\", 1)");
}

TEST_CASE("Service principal error messages", "[auth]") {
  REQUIRE(TestServicePrincipalAuthErrorMessage("request_error") ==
          "service principal token request failed: simulated_request_error");
  REQUIRE(TestServicePrincipalAuthErrorMessage("http_error") ==
          "service principal token request http 401: denied");
  REQUIRE(TestServicePrincipalAuthErrorMessage("invalid_json") ==
          "service principal token response was not valid JSON");
  REQUIRE(TestServicePrincipalAuthErrorMessage("missing_access_token") ==
          "service principal token response did not include access_token");
}

TEST_CASE("XML coercion type", "[xmla]") {
  REQUIRE(CoerceXmlTypeString("1899-12-30T12:34:56", "TIMESTAMP") ==
          "TIMESTAMP");
  REQUIRE(CoerceXmlTypeString("1899-12-30T12:34:56+00:00", "TIMESTAMP_TZ") ==
          "TIMESTAMP WITH TIME ZONE");
  REQUIRE(CoerceXmlTypeString("1899-12-30T12:34:56", "TIME") == "TIME");
  REQUIRE(CoerceXmlTypeString("9223372036854775807", "BIGINT") == "BIGINT");
  REQUIRE(CoerceXmlTypeString("1234.5678", "DOUBLE") == "DOUBLE");
  REQUIRE(CoerceXmlTypeString("true", "BOOLEAN") == "BOOLEAN");
  REQUIRE(CoerceXmlTypeString("1f66ff01-d600-48d3-a967-28a87af540cf",
                              "INFER") == "VARCHAR");
}

TEST_CASE("XML coercion text", "[xmla]") {
  REQUIRE(CoerceXmlTextString("", "VARCHAR").size() == 0);
  REQUIRE(CoerceXmlTextString("", "INFER") == "<NULL>");
  REQUIRE(CoerceXmlTextString("1", "DATE") == "1899-12-31");
  REQUIRE(CoerceXmlTextString("0.5", "TIME") == "12:00:00");
  REQUIRE(CoerceXmlTextString("2.5", "TIMESTAMP") == "1900-01-01 12:00:00");
  REQUIRE(CoerceXmlTextString("0", "DATE") == "1899-12-30");
  REQUIRE(CoerceXmlTextString("-1", "DATE") == "1899-12-29");
  REQUIRE(CoerceXmlTextString("0.9999999", "TIME") == "23:59:59.99136");
  REQUIRE(CoerceXmlTextString("45292.25", "TIMESTAMP") ==
          "2024-01-01 06:00:00");
  REQUIRE(CoerceXmlTextString("not-a-timestamp", "INFER") == "not-a-timestamp");
}

TEST_CASE("Effective execution transport", "[xmla]") {
  REQUIRE(EffectiveExecutionTransportForTesting(
              "EVALUATE INFO.VIEW.TABLES()") == "sx_xpress");
}

TEST_CASE("DAX column name normalization", "[dax_column_names]") {
  REQUIRE(FormatDaxColumnNameForDuckDB("[x]", true) == "x");
  REQUIRE(FormatDaxColumnNameForDuckDB("[Total Sales]", true) == "Total Sales");
  REQUIRE(FormatDaxColumnNameForDuckDB("Fact[Amount]", true) == "Amount");
  REQUIRE(FormatDaxColumnNameForDuckDB("[Total Sales]", false) ==
          "[Total Sales]");
  REQUIRE(FormatDaxColumnNameForDuckDB("Rate", true) == "Rate");

  REQUIRE(JoinPipeDelimited(FormatDaxColumnNamesForDuckDB(
              SplitPipeDelimited("TableA[Amount]|TableB[Amount]"), true)) ==
          "TableA_Amount|TableB_Amount");
  REQUIRE(JoinPipeDelimited(FormatDaxColumnNamesForDuckDB(
              SplitPipeDelimited("TableA[Amount]|[Amount]|TableB[Amount]"),
              true)) == "TableA_Amount|Amount|TableB_Amount");
  REQUIRE(JoinPipeDelimited(FormatDaxColumnNamesForDuckDB(
              SplitPipeDelimited("[Amount]|[Amount]"), true)) ==
          "Amount|Amount_2");
  REQUIRE(JoinPipeDelimited(FormatDaxColumnNamesForDuckDB(
              SplitPipeDelimited("TableA[Amount]|TableA[Amount]"), true)) ==
          "TableA_Amount|TableA_Amount_2");
  REQUIRE(
      JoinPipeDelimited(FormatDaxColumnNamesForDuckDB(
          SplitPipeDelimited("TableA[Amount]|TableB[Amount]|[TableA_Amount]"),
          true)) == "TableA_Amount|TableB_Amount|TableA_Amount_2");
  REQUIRE(JoinPipeDelimited(FormatDaxColumnNamesForDuckDB(
              SplitPipeDelimited("[Amount]|[Amount]|[Amount]"), true)) ==
          "Amount|Amount_2|Amount_3");
}

TEST_CASE("Native platform capabilities", "[pbi_platform]") {
  REQUIRE(PbiSupportsNativeAuth());
  REQUIRE(PbiSupportsFilesystemMetadataCache());
  REQUIRE(PbiSupportsBackgroundThreads());
  REQUIRE(PbiSupportsSxStreamingExecution());
  REQUIRE(!PbiIsBrowserPlatform());
  REQUIRE_NOTHROW(RejectUnsupportedBrowserAuthForTesting(
      "azure_cli auth is not supported in DuckDB-Wasm"));
}

TEST_CASE("Parse direct XMLA connection strings", "[connection_string]") {
  auto https_direct = ParsePowerBIConnectionString(
      "Data "
      "Source=https://example.com/xmla?vs=sobe_wowvirtualserver&db=example_db;"
      "Initial Catalog=example_db;");
  REQUIRE(https_direct.is_direct_xmla);
  REQUIRE(https_direct.data_source.find("https://") == 0);

  auto loopback_http = ParsePowerBIConnectionString(
      "Data Source=http://127.0.0.1:8123/xmla;Initial Catalog=mock;");
  REQUIRE(loopback_http.is_direct_xmla);

  auto loopback_localhost = ParsePowerBIConnectionString(
      "Data Source=http://localhost/xmla;Initial Catalog=mock;");
  REQUIRE(loopback_localhost.is_direct_xmla);
  REQUIRE(loopback_localhost.desktop_port == 0);

  REQUIRE_THROWS_WITH(
      ParsePowerBIConnectionString(
          "Data Source=https://example.com/xmla;Initial Catalog=example_db;"),
      Catch::Matchers::Contains("powerbi://"));

  REQUIRE_THROWS_WITH(
      ParsePowerBIConnectionString(
          "Data Source=http://evil.example/xmla;Initial Catalog=mock;"),
      Catch::Matchers::Contains("powerbi://"));

  auto powerbi = ParsePowerBIConnectionString(
      "Data Source=powerbi://api.powerbi.com/v1.0/myorg/Example%20Workspace;"
      "Initial Catalog=example_semantic_model;");
  REQUIRE(!powerbi.is_direct_xmla);
  REQUIRE(powerbi.endpoint.workspace_name == "Example Workspace");
}

TEST_CASE("Desktop locators only accept a local port", "[connection_string]") {
  auto parse = [](const string &host) {
    return ParsePowerBIConnectionString("Data Source=powerbi://" + host +
                                        "/OHW;Initial Catalog=sample;");
  };
  REQUIRE(parse("localhost:60790").desktop_port == 60790);
  REQUIRE(parse("LOCALHOST:65535").desktop_port == 65535);
  REQUIRE(parse("localhost.example:60790").desktop_port == 0);
  for (auto host :
       {"localhost", "localhost:", "localhost:0", "localhost:65536",
        "localhost:123@remote", "localhost:+123", "localhost:123:4"}) {
    REQUIRE_THROWS_WITH(parse(host),
                        Catch::Matchers::Contains("localhost port"));
  }
}

TEST_CASE("Desktop queries require external access", "[desktop]") {
  DuckDB db(nullptr);
  ExtensionHelper::LoadExtension(db, "pbi_scanner");
  Connection con(db);
  REQUIRE(!con.Query("SET enable_external_access = false")->HasError());

  const string locator =
      "'Data Source=powerbi://localhost:60790/OHW;Initial Catalog=sample;'";
  for (const auto &source :
       {"dax_query(" + locator + ", 'EVALUATE ROW(\"x\", 1)')",
        "pbi_tables(" + locator + ")"}) {
    auto result = con.Query("SELECT * FROM " + source);
    REQUIRE(result->HasError());
    REQUIRE(result->GetErrorType() == ExceptionType::PERMISSION);
    REQUIRE_THAT(
        result->GetError(),
        Catch::Matchers::Contains("Power BI Desktop requires external access"));
  }
}

TEST_CASE("Resolve normalize dax column names setting", "[dax_column_names]") {
  DuckDB db(nullptr);
  ExtensionHelper::LoadExtension(db, "pbi_scanner");
  Connection con(db);
  auto &context = *con.context;

  named_argument_map_t empty;
  REQUIRE(!ResolveNormalizeDaxColumnNames(context, empty));

  auto set_on_result = con.Query("SET normalize_dax_column_names = true");
  REQUIRE(!set_on_result->HasError());
  REQUIRE(ResolveNormalizeDaxColumnNames(context, empty));

  auto set_off_result = con.Query("SET normalize_dax_column_names = false");
  REQUIRE(!set_off_result->HasError());
  REQUIRE(!ResolveNormalizeDaxColumnNames(context, empty));

  named_argument_map_t override_on;
  override_on["normalize_dax_column_names"] = Value::BOOLEAN(true);
  REQUIRE(ResolveNormalizeDaxColumnNames(context, override_on));

  named_argument_map_t override_off;
  override_off["normalize_dax_column_names"] = Value::BOOLEAN(false);
  REQUIRE(!ResolveNormalizeDaxColumnNames(context, override_off));
}

// v is blank on row 1 only. w is blank on every row. Cells use C0/C1/C2 while
// the rowset schema publishes the DAX names via sql:field.
static const char *kBlankFirstRowSchemaXml = R"XML(<?xml version="1.0"?>
<root xmlns:xsd="http://www.w3.org/2001/XMLSchema" xmlns:sql="urn:schemas-microsoft-com:xml-sql">
  <xsd:schema>
    <xsd:complexType name="row">
      <xsd:sequence>
        <xsd:element name="C0" sql:field="[k]" type="xsd:long" minOccurs="0"/>
        <xsd:element name="C1" sql:field="[v]" type="xsd:string" minOccurs="0"/>
        <xsd:element name="C2" sql:field="[w]" type="xsd:long" minOccurs="0"/>
      </xsd:sequence>
    </xsd:complexType>
  </xsd:schema>
  <row><C0>1</C0></row>
  <row><C0>2</C0><C1>x</C1></row>
</root>
)XML";

static const char *kBlankFirstRowNoSchemaXml = R"XML(<?xml version="1.0"?>
<root>
  <row><k>1</k></row>
  <row><k>2</k><v>x</v></row>
</root>
)XML";

static const char *kNamedSchemaBlankFirstRowXml = R"XML(<?xml version="1.0"?>
<root xmlns:xsd="http://www.w3.org/2001/XMLSchema">
  <xsd:schema>
    <xsd:complexType name="row">
      <xsd:sequence>
        <xsd:element name="k" type="xsd:long" minOccurs="0"/>
        <xsd:element name="v" type="xsd:string" minOccurs="0"/>
      </xsd:sequence>
    </xsd:complexType>
  </xsd:schema>
  <row><k>1</k></row>
  <row><k>2</k><v>x</v></row>
</root>
)XML";

static const char *kShiftedCompactCellsXml = R"XML(<?xml version="1.0"?>
<root>
  <row><C1>x</C1></row>
  <row><C0>2</C0><C1>y</C1></row>
</root>
)XML";

TEST_CASE("XMLA schema keeps columns blank in the first row", "[xmla]") {
  auto probed = ParseXmlaChunksForTesting({kBlankFirstRowSchemaXml}, true);
  REQUIRE(probed.columns.size() == 3);
  REQUIRE(probed.columns[0].name == "[k]");
  REQUIRE(probed.columns[1].name == "[v]");
  REQUIRE(probed.columns[2].name == "[w]");
  REQUIRE(probed.columns[0].duckdb_type == LogicalType::BIGINT);
  REQUIRE(probed.columns[1].duckdb_type == LogicalType::VARCHAR);
  REQUIRE(probed.columns[2].duckdb_type == LogicalType::BIGINT);

  auto parsed = ParseXmlaChunksForTesting({kBlankFirstRowSchemaXml}, false);
  REQUIRE(parsed.columns.size() == 3);
  REQUIRE(parsed.rows.size() == 2);
  REQUIRE(parsed.rows[0].size() == 3);
  REQUIRE(parsed.rows[0][0].ToString() == "1");
  REQUIRE(parsed.rows[0][1].IsNull());
  REQUIRE(parsed.rows[0][2].IsNull());
  REQUIRE(parsed.rows[1].size() == 3);
  REQUIRE(parsed.rows[1][0].ToString() == "2");
  REQUIRE(parsed.rows[1][1].ToString() == "x");
  REQUIRE(parsed.rows[1][2].IsNull());
}

TEST_CASE("XMLA schema keeps a column blank in every row", "[xmla]") {
  auto parsed = ParseXmlaChunksForTesting({kBlankFirstRowSchemaXml}, false);
  REQUIRE(parsed.columns.size() == 3);
  REQUIRE(parsed.columns[2].name == "[w]");
  REQUIRE(parsed.rows.size() == 2);
  REQUIRE(parsed.rows[0][2].IsNull());
  REQUIRE(parsed.rows[1][2].IsNull());
}

TEST_CASE("XMLA infers columns blank only in the first row", "[xmla]") {
  auto probed = ParseXmlaChunksForTesting({kBlankFirstRowNoSchemaXml}, true);
  REQUIRE(probed.columns.size() == 2);
  REQUIRE(probed.columns[0].name == "k");
  REQUIRE(probed.columns[1].name == "v");
  REQUIRE(probed.rows.size() == 2);
  REQUIRE(probed.rows[0].size() == 2);
  REQUIRE(probed.rows[0][1].IsNull());
  REQUIRE(probed.rows[1][1].ToString() == "x");

  auto parsed = ParseXmlaChunksForTesting({kBlankFirstRowNoSchemaXml}, false);
  REQUIRE(parsed.columns.size() == 2);
  REQUIRE(parsed.rows.size() == 2);
  REQUIRE(parsed.rows[0].size() == parsed.columns.size());
  REQUIRE(parsed.rows[1].size() == parsed.columns.size());
  REQUIRE(parsed.rows[0][1].IsNull());
  REQUIRE(parsed.rows[1][0].ToString() == "2");
  REQUIRE(parsed.rows[1][1].ToString() == "x");
}

TEST_CASE("XMLA blank cells do not mismatch bound schema", "[xmla]") {
  // Previously the probe locked onto row 1 (column k only) while execution of
  // the same shape produced 2-wide rows and dax_query threw
  // "XMLA row column count (2) does not match bound schema (1)".
  auto bound = ParseXmlaChunksForTesting({kBlankFirstRowNoSchemaXml}, true);
  auto executed =
      ParseXmlaChunksForTesting({kNamedSchemaBlankFirstRowXml}, false);
  REQUIRE(bound.columns.size() == 2);
  REQUIRE(executed.columns.size() == bound.columns.size());
  REQUIRE(executed.rows.size() == 2);
  for (auto &row : executed.rows) {
    REQUIRE(row.size() == bound.columns.size());
  }
  REQUIRE(executed.rows[0][0].ToString() == "1");
  REQUIRE(executed.rows[0][1].IsNull());
  REQUIRE(executed.rows[1][1].ToString() == "x");

  auto aligned = ParseXmlaChunksForTesting({kNamedSchemaBlankFirstRowXml},
                                           false, &bound.columns);
  REQUIRE(aligned.rows.size() == 2);
  REQUIRE(aligned.rows[0].size() == bound.columns.size());
  REQUIRE(aligned.rows[1].size() == bound.columns.size());
  REQUIRE(aligned.rows[0][1].IsNull());
  REQUIRE(aligned.rows[1][1].ToString() == "x");
}

TEST_CASE("XMLA binds omitted cells by name not position", "[xmla]") {
  auto bound = ParseXmlaChunksForTesting({kBlankFirstRowSchemaXml}, true);
  REQUIRE(bound.columns.size() == 3);

  auto parsed = ParseXmlaChunksForTesting({kShiftedCompactCellsXml}, false,
                                          &bound.columns);
  REQUIRE(parsed.rows.size() == 2);
  REQUIRE(parsed.rows[0].size() == bound.columns.size());
  REQUIRE(parsed.rows[1].size() == bound.columns.size());
  REQUIRE(parsed.rows[0][0].IsNull());
  REQUIRE(parsed.rows[0][1].ToString() == "x");
  REQUIRE(parsed.rows[0][2].IsNull());
  REQUIRE(parsed.rows[1][0].ToString() == "2");
  REQUIRE(parsed.rows[1][1].ToString() == "y");
  REQUIRE(parsed.rows[1][2].IsNull());
}

static const char *kUntypedAndTemporalSchemaXml = R"XML(<?xml version="1.0"?>
<root xmlns:xsd="http://www.w3.org/2001/XMLSchema" xmlns:sql="urn:schemas-microsoft-com:xml-sql">
  <xsd:schema>
    <xsd:complexType name="row">
      <xsd:sequence>
        <xsd:element name="C0" sql:field="[zip]" type="xsd:string" minOccurs="0"/>
        <xsd:element name="C1" sql:field="[variant_num]" minOccurs="0"/>
        <xsd:element name="C2" sql:field="[variant_blank]" type="xsd:anyType" minOccurs="0"/>
        <xsd:element name="C3" sql:field="[time_col]" type="xsd:dateTime" minOccurs="0"/>
        <xsd:element name="C4" sql:field="[ts_col]" type="xsd:dateTime" minOccurs="0"/>
      </xsd:sequence>
    </xsd:complexType>
  </xsd:schema>
  <row><C0>00123</C0><C1>10</C1><C4>2026-01-15T00:00:00</C4></row>
  <row><C0>00456</C0><C1>12.5</C1><C3>1899-12-30T14:30:00</C3><C4>2026-01-15T09:15:00</C4></row>
</root>
)XML";

static const char *kEmptyRowsetUntypedSchemaXml = R"XML(<?xml version="1.0"?>
<root xmlns:xsd="http://www.w3.org/2001/XMLSchema" xmlns:sql="urn:schemas-microsoft-com:xml-sql">
  <xsd:schema>
    <xsd:complexType name="row">
      <xsd:sequence>
        <xsd:element name="C0" sql:field="[k]" type="xsd:long" minOccurs="0"/>
        <xsd:element name="C1" sql:field="[m]" minOccurs="0"/>
      </xsd:sequence>
    </xsd:complexType>
  </xsd:schema>
</root>
)XML";

TEST_CASE(
    "XMLA refines untyped and time XSD columns without clobbering strings",
    "[xmla]") {
  auto probed = ParseXmlaChunksForTesting({kUntypedAndTemporalSchemaXml}, true);
  REQUIRE(probed.columns.size() == 5);
  REQUIRE(probed.columns[0].name == "[zip]");
  REQUIRE(probed.columns[0].duckdb_type == LogicalType::VARCHAR);
  REQUIRE(probed.columns[1].name == "[variant_num]");
  REQUIRE(probed.columns[1].duckdb_type == LogicalType::DOUBLE);
  REQUIRE(probed.columns[2].name == "[variant_blank]");
  REQUIRE(probed.columns[2].duckdb_type == LogicalType::VARCHAR);
  REQUIRE(probed.columns[3].name == "[time_col]");
  REQUIRE(probed.columns[3].duckdb_type == LogicalType::TIME);
  REQUIRE(probed.columns[4].name == "[ts_col]");
  REQUIRE(probed.columns[4].duckdb_type == LogicalType::TIMESTAMP);

  auto parsed =
      ParseXmlaChunksForTesting({kUntypedAndTemporalSchemaXml}, false);
  REQUIRE(parsed.columns.size() == 5);
  REQUIRE(parsed.rows.size() == 2);
  REQUIRE(parsed.rows[0][0].ToString() == "00123");
  REQUIRE(parsed.rows[0][1].type() == LogicalType::DOUBLE);
  REQUIRE(parsed.rows[0][1].GetValue<double>() == Approx(10.0));
  REQUIRE(parsed.rows[0][2].IsNull());
  REQUIRE(parsed.rows[0][3].IsNull());
  REQUIRE(parsed.rows[0][4].type() == LogicalType::TIMESTAMP);
  REQUIRE(parsed.rows[1][0].ToString() == "00456");
  REQUIRE(parsed.rows[1][1].GetValue<double>() == Approx(12.5));
  REQUIRE(parsed.rows[1][3].ToString() == "14:30:00");
  REQUIRE(parsed.rows[1][4].ToString() == "2026-01-15 09:15:00");

  auto empty = ParseXmlaChunksForTesting({kEmptyRowsetUntypedSchemaXml}, true);
  REQUIRE(empty.columns.size() == 2);
  REQUIRE(empty.columns[0].duckdb_type == LogicalType::BIGINT);
  REQUIRE(empty.columns[1].duckdb_type == LogicalType::VARCHAR);
  REQUIRE(empty.rows.empty());
}

namespace {

static void AppendLE16(std::string &buf, uint16_t v) {
  buf.push_back(static_cast<char>(v & 0xFFu));
  buf.push_back(static_cast<char>((v >> 8) & 0xFFu));
}

static void AppendLE32(std::string &buf, uint32_t v) {
  buf.push_back(static_cast<char>(v & 0xFFu));
  buf.push_back(static_cast<char>((v >> 8) & 0xFFu));
  buf.push_back(static_cast<char>((v >> 16) & 0xFFu));
  buf.push_back(static_cast<char>((v >> 24) & 0xFFu));
}

static std::string BuildSimpleLz4Frame(const std::string &payload,
                                       bool uncompressed_block) {
  std::string out;
  // LZ4 Frame magic: 0x184D2204
  AppendLE32(out, 0x184D2204u);
  // FLG: version=01 (0x40), B.Indep=1 (0x20), no checksums
  out.push_back(static_cast<char>(0x60));
  // BD: max block size 4MB (0x70)
  out.push_back(static_cast<char>(0x70));
  // Header checksum (ignored by our decoder, valid placeholder byte)
  out.push_back(static_cast<char>(0x73));

  if (uncompressed_block) {
    AppendLE32(out, 0x80000000u | static_cast<uint32_t>(payload.size()));
    out.append(payload);
  } else {
    // Encode single literal-only LZ4 block: token = (lit_len << 4) | 0
    std::string block;
    idx_t n = payload.size();
    if (n < 15) {
      block.push_back(static_cast<char>(n << 4));
    } else {
      block.push_back(static_cast<char>(0xF0));
      idx_t rem = n - 15;
      while (rem >= 255) {
        block.push_back(static_cast<char>(0xFF));
        rem -= 255;
      }
      block.push_back(static_cast<char>(rem));
    }
    block.append(payload);
    AppendLE32(out, static_cast<uint32_t>(block.size()));
    out.append(block);
  }
  // EndMark
  AppendLE32(out, 0u);
  return out;
}

static std::string BuildXpressFrame(uint32_t orig_size,
                                    const std::string &payload) {
  std::string out;
  AppendLE32(out, orig_size);
  AppendLE32(out, static_cast<uint32_t>(payload.size()));
  out.append(payload);
  return out;
}

} // namespace

TEST_CASE("Connection string parses readonly and readwrite query flags",
          "[connection]") {
  auto ro = ParsePowerBIConnectionString(
      "Data Source=powerbi://api.powerbi.com/v1.0/myorg/MyWS?readonly;"
      "Initial Catalog=MyModel;");
  REQUIRE(ro.endpoint.read_only == true);
  REQUIRE(ro.endpoint.workspace_name == "MyWS");

  auto rw = ParsePowerBIConnectionString(
      "Data Source=powerbi://api.powerbi.com/v1.0/myorg/MyWS?readwrite;"
      "Initial Catalog=MyModel;");
  REQUIRE(rw.endpoint.read_only == false);
  REQUIRE(rw.endpoint.workspace_name == "MyWS");
}

TEST_CASE("XPRESS fast LZ77 decoder handles RLE, offsets, extended lengths, "
          "sentinels, and streaming splits",
          "[xpress]") {
  // Build an XPRESS Plain LZ77 compressed block:
  // Flag word bit 31 = 0 (literal 'A'), bit 30 = 1 (match offset=1, len=10 ->
  // 10 more 'A's = 11 'A's total), bit 29 = 0 ('B'), bit 28 = 0 ('C'),
  // bit 27 = 1 (match offset=2, len=6 -> "BCBCBC"), bit 26 = 0 ('!').
  std::string comp;
  // Bits: 31=0, 30=1, 29=0, 28=0, 27=1, 26=0 -> 0x48000000
  AppendLE32(comp, 0x48000000u);
  comp.push_back('A');
  // Match 1: offset=1 -> ((1-1)<<3) | 7 = 0x0007 (len_nib=7 -> read shared
  // nibble)
  AppendLE16(comp, 0x0007u);
  // Shared nibble byte: low nibble = 0 -> len = 7 + 0 + 3 = 10; high nibble
  // unused
  comp.push_back(static_cast<char>(0x00));
  comp.push_back('B');
  comp.push_back('C');
  // Match 2: offset=2 -> ((2-1)<<3) | (6-3) = 0x000B
  AppendLE16(comp, 0x000Bu);
  comp.push_back('!');

  const std::string expected = std::string(11, 'A') + "BCBCBCBC!";
  REQUIRE(expected.size() == 20);

  // Frame 1 (compressed) + Frame 2 (uncompressed passthrough) + End sentinel
  std::string raw_tail = "tail_data_12345";
  std::string stream =
      BuildXpressFrame(static_cast<uint32_t>(expected.size()), comp) +
      BuildXpressFrame(static_cast<uint32_t>(raw_tail.size()), raw_tail);
  AppendLE32(stream, 0xFFFFFFFFu);
  AppendLE32(stream, 0xFFFFFFFFu);

  REQUIRE(DecompressXpressLz77Framed(stream) == expected + raw_tail);

  // Feed 1 byte at a time through XpressLz77FrameStream
  XpressLz77FrameStream frame_stream;
  std::string reassembled;
  for (idx_t i = 0; i < stream.size(); i++) {
    bool ok = frame_stream.Feed(const_data_ptr_cast(stream.data() + i), 1,
                                [&](const_data_ptr_t ptr, idx_t len) {
                                  reassembled.append(
                                      reinterpret_cast<const char *>(ptr), len);
                                  return true;
                                });
    REQUIRE(ok);
  }
  frame_stream.Finish();
  REQUIRE(reassembled == expected + raw_tail);
  REQUIRE(frame_stream.DecompressedBytes() ==
          expected.size() + raw_tail.size());
}

TEST_CASE("MsBinXmlDirectParser decodes binary tokens and streaming 1-byte "
          "splits directly into DataChunks",
          "[xmla][binxml]") {
  auto payload = DecodeHex(kBinXmlCompactRate112_5);
  std::vector<XmlaColumn> discovered;
  std::vector<double> values;

  MsBinXmlDirectParser parser(
      nullptr, [&](const std::vector<XmlaColumn> &cols) { discovered = cols; },
      [&](unique_ptr<DataChunk> chunk) {
        for (idx_t r = 0; r < chunk->size(); r++) {
          values.push_back(chunk->GetValue(0, r).GetValue<double>());
        }
        return true;
      },
      []() { return false; }, false);

  for (idx_t i = 0; i < payload.size(); i++) {
    REQUIRE(parser.Feed(const_data_ptr_cast(payload.data() + i), 1));
  }
  parser.Finish();
  REQUIRE(parser.HasSchema());
  REQUIRE(discovered.size() == 1);
  REQUIRE(discovered[0].name == "Rate");
  REQUIRE(values.size() == 1);
  REQUIRE(values[0] == Approx(112.5));

  // Verify SQL-MONEY (0x05) direct decode as well
  auto money_payload = DecodeHex(kBinXmlSqlMoneyRate112_5);
  std::vector<double> money_values;
  MsBinXmlDirectParser money_parser(
      nullptr, nullptr,
      [&](unique_ptr<DataChunk> chunk) {
        for (idx_t r = 0; r < chunk->size(); r++) {
          money_values.push_back(chunk->GetValue(0, r).GetValue<double>());
        }
        return true;
      },
      []() { return false; }, false);
  REQUIRE(money_parser.Feed(const_data_ptr_cast(money_payload.data()),
                            money_payload.size()));
  money_parser.Finish();
  REQUIRE(money_values.size() == 1);
  REQUIRE(money_values[0] == Approx(112.5));
}

TEST_CASE("Arrow LZ4_FRAME decompressor handles compressed and uncompressed "
          "blocks and rejects truncation",
          "[arrow]") {
  const std::string sample =
      "Power BI Arrow IPC LZ4_FRAME test payload 0123456789!";
  auto uncomp_frame = BuildSimpleLz4Frame(sample, true);
  auto out1 = DecompressLz4FrameForTesting(uncomp_frame, sample.size());
  REQUIRE(std::string(out1.begin(), out1.end()) == sample);

  auto comp_frame = BuildSimpleLz4Frame(sample, false);
  auto out2 = DecompressLz4FrameForTesting(comp_frame, sample.size());
  REQUIRE(std::string(out2.begin(), out2.end()) == sample);

  REQUIRE_THROWS_AS(
      DecompressLz4FrameForTesting(comp_frame.substr(0, 5), sample.size()),
      IOException);

  REQUIRE(StatementEligibleForArrowRest("EVALUATE TOPN(10, 'Fact')"));
  REQUIRE(
      StatementEligibleForArrowRest("DEFINE MEASURE 'F'[M]=1 EVALUATE 'F'"));
  REQUIRE(
      !StatementEligibleForArrowRest("SELECT * FROM $SYSTEM.TMSCHEMA_TABLES"));
  REQUIRE(!StatementEligibleForArrowRest("SELECT 1"));
  REQUIRE(!StatementEligibleForArrowRest("   "));
}

TEST_CASE("DAX pushdown parser, literal escaping, and rewrite plans",
          "[pushdown]") {
  REQUIRE(EscapeDaxTableName("O'Brien Sales") == "'O''Brien Sales'");
  REQUIRE(EscapeDaxColumnName("Rev [USD]") == "[Rev [USD]]]");
  REQUIRE(EscapeDaxStringLiteral("a\"b") == "\"a\"\"b\"");

  std::string lit;
  REQUIRE(TryFormatDaxLiteral(Value::BIGINT(42), LogicalType::BIGINT, lit));
  REQUIRE(lit == "42");
  // > 2^53 rejected to protect precision
  REQUIRE(!TryFormatDaxLiteral(Value::BIGINT(9007199254740993LL),
                               LogicalType::BIGINT, lit));
  // Empty string rejected (BLANK/"" ambiguity)
  REQUIRE(!TryFormatDaxLiteral(Value(""), LogicalType::VARCHAR, lit));
  REQUIRE(TryFormatDaxLiteral(Value("East"), LogicalType::VARCHAR, lit));
  REQUIRE(lit == "\"East\"");
  REQUIRE(TryFormatDaxLiteral(Value::DATE(Date::FromDate(2025, 3, 15)),
                              LogicalType::DATE, lit));
  REQUIRE(lit == "DATE(2025, 3, 15)");

  // Single-EVALUATE parser with comments & DEFINE
  auto p1 = ParseSingleEvaluateDax(
      "/* EVALUATE fake */\nDEFINE MEASURE 'F'[M] = \"EVALUATE\"\n"
      "EVALUATE 'Sales' // trailing comment");
  REQUIRE(p1.rewritable);
  REQUIRE(p1.is_base_table);
  REQUIRE(p1.base_table_name == "Sales");
  REQUIRE(!p1.has_order_by);

  // Multi-EVALUATE and START AT must not be rewritten
  REQUIRE(!ParseSingleEvaluateDax("EVALUATE 'A' EVALUATE 'B'").rewritable);
  REQUIRE(!ParseSingleEvaluateDax("EVALUATE 'A' ORDER BY 'A'[X] START AT 1")
               .rewritable);
  auto p_ord = ParseSingleEvaluateDax("EVALUATE 'A' ORDER BY 'A'[X]");
  REQUIRE(p_ord.rewritable);
  REQUIRE(p_ord.has_order_by);

  // Plan generation: base table projection + filter + limit
  std::vector<XmlaColumn> cols(3);
  cols[0].name = "Sales[Id]";
  cols[0].duckdb_type = LogicalType::BIGINT;
  cols[1].name = "Sales[Region]";
  cols[1].duckdb_type = LogicalType::VARCHAR;
  cols[2].name = "Sales[Amount]";
  cols[2].duckdb_type = LogicalType::DOUBLE;

  auto plan = BuildDaxPushdownPlan("EVALUATE 'Sales'", cols, {0, 2}, {1},
                                   {"'Sales'[Id] > 100"}, true, 50, false);
  REQUIRE(plan.rewrote_dax);
  REQUIRE(plan.projection_pushed);
  REQUIRE(plan.filter_pushed);
  REQUIRE(plan.limit_pushed);
  REQUIRE(plan.fetch_columns.size() == 1);
  REQUIRE(plan.effective_dax.find("TOPN(50,") != std::string::npos);
  REQUIRE(
      plan.effective_dax.find("CALCULATETABLE('Sales', 'Sales'[Id] > 100)") !=
      std::string::npos);
  REQUIRE(plan.effective_dax.find("SELECTCOLUMNS(") != std::string::npos);

  // COUNT(*) pushdown
  auto cplan = BuildDaxPushdownPlan("EVALUATE 'Sales'", cols, {0}, {},
                                    {"'Sales'[Amount] > 0"}, true, -1, true);
  REQUIRE(cplan.rewrote_dax);
  REQUIRE(cplan.scalar_count_pushed);
  REQUIRE(cplan.fetch_columns.size() == 1);
  REQUIRE(cplan.fetch_columns[0].duckdb_type == LogicalType::BIGINT);
  REQUIRE(cplan.effective_dax ==
          "EVALUATE ROW(\"__pbi_count\", COUNTROWS(CALCULATETABLE('Sales', "
          "'Sales'[Amount] > 0)))");
}

TEST_CASE("Parallel partition column matching, range split, and categorical "
          "slicing",
          "[pushdown][parallel]") {
  std::vector<XmlaColumn> cols(3);
  cols[0].name = "Account[Region]";
  cols[0].duckdb_type = LogicalType::VARCHAR;
  cols[1].name = "Opportunity[Opportunity ID]";
  cols[1].duckdb_type = LogicalType::BIGINT;
  cols[2].name = "[OrderDate]";
  cols[2].duckdb_type = LogicalType::DATE;

  // Auto prefers integer ID column
  REQUIRE(FindPartitionColumnIndex(cols, "") == 1);
  REQUIRE(FindPartitionColumnIndex(cols, "auto") == 1);
  // Flexible explicit matching
  REQUIRE(FindPartitionColumnIndex(cols, "Region") == 0);
  REQUIRE(FindPartitionColumnIndex(cols, "'Account'[Region]") == 0);
  REQUIRE(FindPartitionColumnIndex(cols, "OrderDate") == 2);
  REQUIRE_THROWS_AS(FindPartitionColumnIndex(cols, "DoesNotExist"),
                    InvalidInputException);

  // Numeric range split (exact disjoint half-open intervals + NOT ISBLANK +
  // blanks)
  auto rpreds = BuildNumericRangePredicates(
      "[Id]", LogicalType::BIGINT, Value::BIGINT(1), Value::BIGINT(100), 2, 4);
  REQUIRE(rpreds.size() == 5);
  REQUIRE(rpreds[0] == "NOT ISBLANK([Id]) && [Id] >= 1 && [Id] < 26");
  REQUIRE(rpreds[1] == "NOT ISBLANK([Id]) && [Id] >= 26 && [Id] < 51");
  REQUIRE(rpreds[2] == "NOT ISBLANK([Id]) && [Id] >= 51 && [Id] < 76");
  REQUIRE(rpreds[3] == "NOT ISBLANK([Id]) && [Id] >= 76 && [Id] <= 100");
  REQUIRE(rpreds[4] == "ISBLANK([Id])");

  // Categorical slicing deduplicates case-insensitively and adds blank slice
  auto cpreds = BuildCategoricalSlicePredicates(
      "'Account'[Region]", {"East", "east", "West", "Central", ""}, false, 2);
  REQUIRE(cpreds.size() == 3);
  REQUIRE(cpreds[0] == "'Account'[Region] IN {\"East\", \"Central\"}");
  REQUIRE(cpreds[1] == "'Account'[Region] = \"West\"");
  REQUIRE(cpreds[2] == "'Account'[Region] = \"\"");
}

TEST_CASE("Extension options validate transport and parallel partition bounds",
          "[smoke][options]") {
  DuckDB db(nullptr);
  Connection con(db);
  // Reset explicitly so ambient PBI_SCANNER_TRANSPORT env var cannot break test
  REQUIRE(!con.Query("SET pbi_scanner_transport = ''")->HasError());
  auto def_res = con.Query("SELECT current_setting('pbi_scanner_transport')");
  REQUIRE(!def_res->HasError());
  auto def_chunk = def_res->Fetch();
  REQUIRE(def_chunk != nullptr);
  REQUIRE(def_chunk->GetValue(0, 0).ToString() == "xmla");

  REQUIRE(!con.Query("SET pbi_scanner_transport = 'arrow'")->HasError());
  REQUIRE(!con.Query("SET pbi_scanner_transport = 'xmla'")->HasError());
  REQUIRE(con.Query("SET pbi_scanner_transport = 'sx_xpress'")->HasError());
  REQUIRE(con.Query("SET pbi_scanner_transport = 'xpress'")->HasError());
  REQUIRE(con.Query("SET pbi_scanner_transport = 'sx'")->HasError());
  REQUIRE(con.Query("SET pbi_scanner_transport = 'plain'")->HasError());
  REQUIRE(con.Query("SET pbi_scanner_transport = 'auto'")->HasError());
  REQUIRE(con.Query("SET pbi_scanner_transport = 'invalid_mode'")->HasError());

  REQUIRE(!con.Query("SET pbi_scanner_dax_pushdown = false")->HasError());
  REQUIRE(!con.Query("SET pbi_scanner_dax_pushdown = true")->HasError());

  REQUIRE(!con.Query("SET pbi_scanner_parallel_partitions = 32")->HasError());
  REQUIRE(!con.Query("SET pbi_scanner_parallel_partitions = 1")->HasError());
  REQUIRE(con.Query("SET pbi_scanner_parallel_partitions = 0")->HasError());
  REQUIRE(con.Query("SET pbi_scanner_parallel_partitions = 33")->HasError());
  REQUIRE(con.Query("SET pbi_scanner_parallel_partitions = -1")->HasError());
  REQUIRE(
      !con.Query("SET pbi_scanner_partition_column = 'Region'")->HasError());
}

namespace {

// Minimal spec-exact FlatBuffers writer for offline Arrow IPC stream tests.
struct MiniFb {
  std::vector<uint8_t> buf;

  MiniFb() {
    buf.resize(4, 0); // Reserve root uoffset at 0
  }

  void Align(size_t a) {
    while (buf.size() % a != 0) {
      buf.push_back(0);
    }
  }
  void PushU8(uint8_t v) { buf.push_back(v); }
  void PushU16(uint16_t v) {
    buf.push_back(static_cast<uint8_t>(v & 0xFF));
    buf.push_back(static_cast<uint8_t>((v >> 8) & 0xFF));
  }
  void PushU32(uint32_t v) {
    for (int i = 0; i < 4; i++) {
      buf.push_back(static_cast<uint8_t>((v >> (i * 8)) & 0xFF));
    }
  }
  void PushI64(int64_t v) {
    uint64_t u = static_cast<uint64_t>(v);
    for (int i = 0; i < 8; i++) {
      buf.push_back(static_cast<uint8_t>((u >> (i * 8)) & 0xFF));
    }
  }
  void PatchU32(size_t pos, uint32_t v) {
    for (int i = 0; i < 4; i++) {
      buf[pos + i] = static_cast<uint8_t>((v >> (i * 8)) & 0xFF);
    }
  }
  void PatchI32(size_t pos, int32_t v) {
    PatchU32(pos, static_cast<uint32_t>(v));
  }

  uint32_t WriteString(const std::string &s) {
    Align(4);
    uint32_t pos = static_cast<uint32_t>(buf.size());
    PushU32(static_cast<uint32_t>(s.size()));
    buf.insert(buf.end(), s.begin(), s.end());
    buf.push_back(0);
    Align(4);
    return pos;
  }

  uint32_t WriteTableOffsetVector(const std::vector<uint32_t> &targets) {
    Align(4);
    uint32_t pos = static_cast<uint32_t>(buf.size());
    PushU32(static_cast<uint32_t>(targets.size()));
    for (uint32_t t : targets) {
      uint32_t slot = static_cast<uint32_t>(buf.size());
      // Relative offset from slot to target (target may be earlier in buffer,
      // wait: FbTable uses unsigned view.U32(elem_pos) forward offset!
      // Write targets AFTER vector? Let's write placeholder slots and patch, OR
      // allocate vector slots AFTER? No — forward offset requires target >
      // slot!
      (void)t;
      (void)slot;
      PushU32(0);
    }
    return pos;
  }

  // Forward-only FlatBuffers builder: emit root first, or reserve slots and
  // build child objects after parent so every uoffset is strictly positive!
  struct TableBuilder {
    MiniFb &fb;
    uint32_t vtable_pos = 0;
    uint32_t table_pos = 0;
    std::vector<uint16_t> field_rel;

    TableBuilder(MiniFb &fb_p, const std::vector<uint8_t> &field_sizes)
        : fb(fb_p) {
      fb.Align(4);
      vtable_pos = static_cast<uint32_t>(fb.buf.size());
      uint16_t vtable_size = static_cast<uint16_t>(4 + field_sizes.size() * 2);
      fb.PushU16(vtable_size);
      uint16_t obj_size = 4; // 4-byte soffset at start of object
      field_rel.resize(field_sizes.size(), 0);
      for (size_t i = 0; i < field_sizes.size(); i++) {
        uint8_t sz = field_sizes[i];
        if (sz == 0) {
          field_rel[i] = 0;
          continue;
        }
        while (obj_size % sz != 0) {
          obj_size++;
        }
        field_rel[i] = obj_size;
        obj_size = static_cast<uint16_t>(obj_size + sz);
      }
      while (obj_size % 4 != 0) {
        obj_size++;
      }
      fb.PushU16(obj_size);
      for (uint16_t r : field_rel) {
        fb.PushU16(r);
      }
      fb.Align(4);
      table_pos = static_cast<uint32_t>(fb.buf.size());
      int32_t soff = static_cast<int32_t>(table_pos - vtable_pos);
      fb.PushU32(static_cast<uint32_t>(soff));
      fb.buf.resize(table_pos + obj_size, 0);
    }

    uint32_t FieldAddr(size_t idx) const { return table_pos + field_rel[idx]; }
    void SetU8(size_t idx, uint8_t v) { fb.buf[FieldAddr(idx)] = v; }
    void SetI16(size_t idx, int16_t v) {
      uint32_t a = FieldAddr(idx);
      uint16_t u = static_cast<uint16_t>(v);
      fb.buf[a] = static_cast<uint8_t>(u & 0xFF);
      fb.buf[a + 1] = static_cast<uint8_t>((u >> 8) & 0xFF);
    }
    void SetI32(size_t idx, int32_t v) { fb.PatchI32(FieldAddr(idx), v); }
    void SetI64(size_t idx, int64_t v) {
      uint32_t a = FieldAddr(idx);
      uint64_t u = static_cast<uint64_t>(v);
      for (int i = 0; i < 8; i++) {
        fb.buf[a + i] = static_cast<uint8_t>((u >> (i * 8)) & 0xFF);
      }
    }
    void SetRef(size_t idx, uint32_t target_pos) {
      uint32_t a = FieldAddr(idx);
      REQUIRE(target_pos > a);
      fb.PatchU32(a, target_pos - a);
    }
  };

  uint32_t ReserveUOffsetVec(size_t count, std::vector<uint32_t> &slot_addrs) {
    Align(4);
    uint32_t pos = static_cast<uint32_t>(buf.size());
    PushU32(static_cast<uint32_t>(count));
    slot_addrs.clear();
    slot_addrs.reserve(count);
    for (size_t i = 0; i < count; i++) {
      slot_addrs.push_back(static_cast<uint32_t>(buf.size()));
      PushU32(0);
    }
    return pos;
  }

  void PatchRefSlot(uint32_t slot_addr, uint32_t target_pos) {
    REQUIRE(target_pos > slot_addr);
    PatchU32(slot_addr, target_pos - slot_addr);
  }

  uint32_t WritePairI64Vec(const std::vector<std::pair<int64_t, int64_t>> &v) {
    Align(8);
    // Vector length at 4-byte aligned pos so data starts at 8-byte aligned
    if (buf.size() % 8 == 0) {
      PushU32(0);
    }
    uint32_t pos = static_cast<uint32_t>(buf.size());
    PushU32(static_cast<uint32_t>(v.size()));
    for (const auto &p : v) {
      PushI64(p.first);
      PushI64(p.second);
    }
    return pos;
  }

  void FinishRoot(uint32_t root_table_pos) { PatchU32(0, root_table_pos); }
};

static std::string WrapArrowIpcMessage(const std::vector<uint8_t> &meta,
                                       const std::vector<uint8_t> &body) {
  std::string out;
  AppendLE32(out, 0xFFFFFFFFu);
  size_t padded_meta = (meta.size() + 7u) & ~size_t(7u);
  AppendLE32(out, static_cast<uint32_t>(padded_meta));
  out.append(reinterpret_cast<const char *>(meta.data()), meta.size());
  out.append(padded_meta - meta.size(), '\0');
  if (!body.empty()) {
    out.append(reinterpret_cast<const char *>(body.data()), body.size());
  }
  return out;
}

static std::string BuildArrowEos() {
  std::string out;
  AppendLE32(out, 0xFFFFFFFFu);
  AppendLE32(out, 0u);
  return out;
}

static std::string BuildArrowKvSchemaMessage(
    const std::vector<std::pair<std::string, std::string>> &kvs) {
  MiniFb fb;
  MiniFb::TableBuilder msg(fb, {2, 1, 4, 8});
  msg.SetI16(0, 4);
  msg.SetU8(1, 1); // Schema
  msg.SetI64(3, 0);
  MiniFb::TableBuilder schema(fb, {2, 4, 4});
  msg.SetRef(2, schema.table_pos);
  std::vector<uint32_t> empty_fields;
  schema.SetRef(1, fb.ReserveUOffsetVec(0, empty_fields));
  std::vector<uint32_t> kv_slots;
  schema.SetRef(2, fb.ReserveUOffsetVec(kvs.size(), kv_slots));
  for (size_t i = 0; i < kvs.size(); i++) {
    MiniFb::TableBuilder kv(fb, {4, 4});
    fb.PatchRefSlot(kv_slots[i], kv.table_pos);
    kv.SetRef(0, fb.WriteString(kvs[i].first));
    kv.SetRef(1, fb.WriteString(kvs[i].second));
  }
  fb.FinishRoot(msg.table_pos);
  return WrapArrowIpcMessage(fb.buf, {});
}

// Helper for MS-BINXML encoding in unit tests
static void AppendBinXmlName(std::string &out, const std::string &ascii) {
  out.push_back(static_cast<char>(0xF0)); // TOK_NAMEDEF
  REQUIRE(ascii.size() < 128);
  out.push_back(static_cast<char>(ascii.size()));
  for (char c : ascii) {
    out.push_back(c);
    out.push_back('\0');
  }
}

static void AppendBinXmlQName(std::string &out, uint8_t local_id) {
  out.push_back(static_cast<char>(0xEF)); // TOK_QNAMEDEF
  out.push_back(0);
  out.push_back(0);
  out.push_back(static_cast<char>(local_id));
}

static void AppendBinXmlUtf16Text(std::string &out, const std::string &ascii) {
  out.push_back(static_cast<char>(0x11)); // TOK_SQL_NVARCHAR
  size_t n = ascii.size();
  // mb32 encoding
  while (n >= 0x80) {
    out.push_back(static_cast<char>((n & 0x7F) | 0x80));
    n >>= 7;
  }
  out.push_back(static_cast<char>(n));
  for (char c : ascii) {
    out.push_back(c);
    out.push_back('\0');
  }
}

} // namespace

TEST_CASE("XPRESS raw-block framing and allocation-bomb defenses", "[xpress]") {
  // Raw block with compressed_size == 0 (per MS-SSAS framing: raw when C==0)
  std::string raw_payload = "UncompressedBlockPayload1234";
  std::string raw_frame;
  AppendLE32(raw_frame, static_cast<uint32_t>(raw_payload.size()));
  AppendLE32(raw_frame, 0u);
  raw_frame.append(raw_payload);
  REQUIRE(DecompressXpressLz77Framed(raw_frame) == raw_payload);

  // Raw block with compressed_size > original_size still consumes original_size
  std::string raw_frame2;
  AppendLE32(raw_frame2, static_cast<uint32_t>(raw_payload.size()));
  AppendLE32(raw_frame2, static_cast<uint32_t>(raw_payload.size() + 10));
  raw_frame2.append(raw_payload);
  REQUIRE(DecompressXpressLz77Framed(raw_frame2) == raw_payload);

  // Allocation bomb: repeated [orig=65535, comp=0] without payload bytes must
  // throw immediately before any huge allocation!
  std::string bomb;
  for (int i = 0; i < 16; i++) {
    AppendLE32(bomb, 65535u);
    AppendLE32(bomb, 0u);
  }
  REQUIRE_THROWS_AS(DecompressXpressLz77Framed(bomb), IOException);
}

TEST_CASE("MsBinXmlDirectParser handles schema, Session, Fault, nil, split "
          "CDATA, non-VARCHAR UTF8 safety, and XSD_TIMEOFFSET",
          "[xmla][binxml]") {
  // 1. Schema + Session + xsi:nil + split CDATA + long UTF-16 + non-VARCHAR
  // UUID
  std::string doc;
  doc.append("\xDF\xFF\x01\xB0\x04", 5);
  // Name IDs (1-indexed):
  // 1:root, 2:Session, 3:SessionId, 4:schema, 5:complexType, 6:name, 7:row,
  // 8:element, 9:field, 10:type, 11:minOccurs, 12:c0, 13:c1, 14:nil, 15:c2
  const char *names[] = {"root",        "Session", "SessionId", "schema",
                         "complexType", "name",    "row",       "element",
                         "field",       "type",    "minOccurs", "c0",
                         "c1",          "nil",     "c2"};
  for (uint8_t i = 0; i < 15; i++) {
    AppendBinXmlName(doc, names[i]);
    AppendBinXmlQName(doc, static_cast<uint8_t>(i + 1));
  }
  // <root>
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(1);
  // <Session SessionId="sess-42"/>
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(2);
  doc.push_back(static_cast<char>(0xF6));
  doc.push_back(3);
  AppendBinXmlUtf16Text(doc, "sess-42");
  doc.push_back(static_cast<char>(0xF5));
  doc.push_back(static_cast<char>(0xF7));
  // <schema><complexType name="row">
  //   <element name="c0" field="Id" type="xsd:long" minOccurs="0"/>
  //   <element name="c1" field="Label" type="xsd:string" minOccurs="0"/>
  //   <element name="c2" field="When" type="xsd:dateTime" minOccurs="0"/>
  // </complexType></schema>
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(4);
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(5);
  doc.push_back(static_cast<char>(0xF6));
  doc.push_back(6);
  AppendBinXmlUtf16Text(doc, "row");
  doc.push_back(static_cast<char>(0xF5));

  auto emit_col_elem = [&](const char *xml_n, const char *field_n,
                           const char *tp) {
    doc.push_back(static_cast<char>(0xF8));
    doc.push_back(8);
    doc.push_back(static_cast<char>(0xF6));
    doc.push_back(6);
    AppendBinXmlUtf16Text(doc, xml_n);
    doc.push_back(static_cast<char>(0xF6));
    doc.push_back(9);
    AppendBinXmlUtf16Text(doc, field_n);
    doc.push_back(static_cast<char>(0xF6));
    doc.push_back(10);
    AppendBinXmlUtf16Text(doc, tp);
    doc.push_back(static_cast<char>(0xF6));
    doc.push_back(11);
    AppendBinXmlUtf16Text(doc, "0");
    doc.push_back(static_cast<char>(0xF5));
    doc.push_back(static_cast<char>(0xF7));
  };
  emit_col_elem("c0", "Id", "xsd:long");
  emit_col_elem("c1", "Label", "xsd:string");
  emit_col_elem("c2", "When", "xsd:dateTime");
  doc.push_back(static_cast<char>(0xF7)); // </complexType>
  doc.push_back(static_cast<char>(0xF7)); // </schema>

  // Row 1: <row><c0>42</c0><c1><![CDATA[Hello ]]><![CDATA[World]]></c1></row>
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(7);
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(12);
  doc.push_back(static_cast<char>(0x08)); // TOK_SQL_BIGINT
  AppendLE32(doc, 42u);
  AppendLE32(doc, 0u);
  doc.push_back(static_cast<char>(0xF7));
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(13);
  auto append_cdata = [&](const std::string &s) {
    doc.push_back(static_cast<char>(0xF2)); // TOK_CDATA
    doc.push_back(static_cast<char>(s.size()));
    for (char ch : s) {
      doc.push_back(ch);
      doc.push_back('\0');
    }
    doc.push_back(static_cast<char>(0xF1)); // TOK_CDATAEND
  };
  append_cdata("Hello ");
  append_cdata("World");
  doc.push_back(static_cast<char>(0xF7));
  // c2 = XSD_TIMEOFFSET (0x7A): prec=0, 3-byte time=3661s (01:01:01),
  // non-zero garbage date days0001=738000 (must be ignored!), tz_min=0
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(15);
  doc.push_back(static_cast<char>(0x7A)); // TOK_XSD_TIMEOFFSET
  doc.push_back(0x00);                    // prec = 0 (3 bytes follow)
  uint32_t tsec = 3661;
  doc.push_back(static_cast<char>(tsec & 0xFF));
  doc.push_back(static_cast<char>((tsec >> 8) & 0xFF));
  doc.push_back(static_cast<char>((tsec >> 16) & 0xFF));
  uint32_t garbage_days = 738000;
  doc.push_back(static_cast<char>(garbage_days & 0xFF));
  doc.push_back(static_cast<char>((garbage_days >> 8) & 0xFF));
  doc.push_back(static_cast<char>((garbage_days >> 16) & 0xFF));
  doc.push_back(0x00);
  doc.push_back(0x00); // tz_min = 0
  doc.push_back(static_cast<char>(0xF7));
  doc.push_back(static_cast<char>(0xF7)); // </row>

  // Row 2: <row><c0 xsi:nil="true">999</c0><c1>long ascii (>120)</c1></row>
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(7);
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(12);
  doc.push_back(static_cast<char>(0xF6));
  doc.push_back(14);
  AppendBinXmlUtf16Text(doc, "true");
  doc.push_back(static_cast<char>(0xF5));
  doc.push_back(static_cast<char>(0x08)); // ignored due to xsi:nil
  AppendLE32(doc, 999u);
  AppendLE32(doc, 0u);
  doc.push_back(static_cast<char>(0xF7));
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(13);
  std::string long_str(150, 'X');
  AppendBinXmlUtf16Text(doc, long_str);
  doc.push_back(static_cast<char>(0xF7));
  doc.push_back(static_cast<char>(0xF7)); // </row>

  // Row 3: non-VARCHAR column c0 (BIGINT) receiving XSD_QNAME / SQL_UUID
  // must NOT overflow memory (WriteDirectUtf8 safely routes non-VARCHAR)!
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(7);
  doc.push_back(static_cast<char>(0xF8));
  doc.push_back(12);
  doc.push_back(static_cast<char>(0x8C)); // TOK_XSD_QNAME -> empty/non-numeric
  doc.push_back(0x00);
  doc.push_back(static_cast<char>(0xF7));
  doc.push_back(static_cast<char>(0xF7)); // </row>

  doc.push_back(static_cast<char>(0xF7)); // </root>

  std::vector<XmlaColumn> cols;
  std::vector<std::vector<Value>> rows;
  MsBinXmlDirectParser parser(
      nullptr, [&](const std::vector<XmlaColumn> &c) { cols = c; },
      [&](unique_ptr<DataChunk> chunk) {
        for (idx_t r = 0; r < chunk->size(); r++) {
          std::vector<Value> row;
          for (idx_t c = 0; c < chunk->ColumnCount(); c++) {
            row.push_back(chunk->GetValue(c, r));
          }
          rows.push_back(std::move(row));
        }
        return true;
      },
      []() { return false; }, false);

  for (idx_t i = 0; i < doc.size(); i++) {
    REQUIRE(parser.Feed(const_data_ptr_cast(doc.data() + i), 1));
  }
  parser.Finish();

  REQUIRE(parser.SessionId() == "sess-42");
  REQUIRE(cols.size() == 3);
  REQUIRE(cols[0].name == "Id");
  REQUIRE(cols[1].name == "Label");
  REQUIRE(cols[2].name == "When");
  REQUIRE(rows.size() == 3);
  REQUIRE(rows[0][0].GetValue<int64_t>() == 42);
  REQUIRE(rows[0][1].ToString() == "Hello World");
  // XSD_TIMEOFFSET ignored garbage date (738000) and stayed anchored on OLE
  // base date 1899-12-30 (or refined to TIME 01:01:01)!
  REQUIRE(rows[0][2].ToString().find("01:01:01") != std::string::npos);
  REQUIRE(rows[0][2].ToString().find("2021") == std::string::npos);
  REQUIRE(rows[1][0].IsNull());
  REQUIRE(rows[1][1].ToString() == long_str);
  REQUIRE(rows[2][0].IsNull());

  // 2. SOAP Fault capture with XML entity unescaping
  std::string fdoc;
  fdoc.append("\xDF\xFF\x01\xB0\x04", 5);
  AppendBinXmlName(fdoc, "Fault");
  AppendBinXmlQName(fdoc, 1);
  AppendBinXmlName(fdoc, "faultcode");
  AppendBinXmlQName(fdoc, 2);
  AppendBinXmlName(fdoc, "faultstring");
  AppendBinXmlQName(fdoc, 3);
  fdoc.push_back(static_cast<char>(0xF8));
  fdoc.push_back(1);
  fdoc.push_back(static_cast<char>(0xF8));
  fdoc.push_back(2);
  AppendBinXmlUtf16Text(fdoc, "Client");
  fdoc.push_back(static_cast<char>(0xF7));
  fdoc.push_back(static_cast<char>(0xF8));
  fdoc.push_back(3);
  AppendBinXmlUtf16Text(fdoc, "Bad &amp; broken");
  fdoc.push_back(static_cast<char>(0xF7));
  fdoc.push_back(static_cast<char>(0xF7));

  MsBinXmlDirectParser fparser(nullptr, nullptr, nullptr, nullptr, false);
  REQUIRE(fparser.Feed(const_data_ptr_cast(fdoc.data()), fdoc.size()));
  fparser.Finish();
  REQUIRE(fparser.HasFault());
  REQUIRE(fparser.GetFaultMessage().find("Bad & broken") != std::string::npos);
}

TEST_CASE("ArrowIpcStreamDecoder decodes multi-type batches, delta "
          "dictionaries with NULL sentinel, metadata streams, and rejects "
          "malformed inputs",
          "[arrow]") {
  // Build Schema with 3 columns:
  //   0: Id (Int64, nullable)
  //   1: Region (Utf8, Dictionary id=1, int8 signed index, nullable)
  //   2: Price (Decimal128(10, 2), nullable)
  auto build_schema = [&](int32_t int_bits = 64, int32_t dec_prec = 10,
                          int32_t dec_bits = 128) -> std::string {
    MiniFb fb;
    MiniFb::TableBuilder msg(fb, {2, 1, 4, 8});
    msg.SetI16(0, 4);
    msg.SetU8(1, 1); // Schema
    msg.SetI64(3, 0);
    MiniFb::TableBuilder schema(fb, {2, 4, 0});
    msg.SetRef(2, schema.table_pos);
    std::vector<uint32_t> fslots;
    schema.SetRef(1, fb.ReserveUOffsetVec(3, fslots));

    // Col 0: Int
    {
      MiniFb::TableBuilder f(fb, {4, 1, 1, 4, 0, 0});
      fb.PatchRefSlot(fslots[0], f.table_pos);
      f.SetRef(0, fb.WriteString("Id"));
      f.SetU8(1, 1);
      f.SetU8(2, 2); // Int
      MiniFb::TableBuilder t(fb, {4, 1});
      f.SetRef(3, t.table_pos);
      t.SetI32(0, int_bits);
      t.SetU8(1, 1); // signed
    }
    // Col 1: Dictionary-encoded Utf8 (id=1, index=int8)
    {
      MiniFb::TableBuilder f(fb, {4, 1, 1, 4, 4, 0});
      fb.PatchRefSlot(fslots[1], f.table_pos);
      f.SetRef(0, fb.WriteString("Region"));
      f.SetU8(1, 1);
      f.SetU8(2, 5); // Utf8
      MiniFb::TableBuilder t(fb, {});
      f.SetRef(3, t.table_pos);
      MiniFb::TableBuilder d(fb, {8, 4, 1});
      f.SetRef(4, d.table_pos);
      d.SetI64(0, 1);
      MiniFb::TableBuilder idx_t(fb, {4, 1});
      d.SetRef(1, idx_t.table_pos);
      idx_t.SetI32(0, 8);
      idx_t.SetU8(1, 1); // int8 signed
    }
    // Col 2: Decimal128
    {
      MiniFb::TableBuilder f(fb, {4, 1, 1, 4, 0, 0});
      fb.PatchRefSlot(fslots[2], f.table_pos);
      f.SetRef(0, fb.WriteString("Price"));
      f.SetU8(1, 1);
      f.SetU8(2, 7); // Decimal
      MiniFb::TableBuilder t(fb, {4, 4, 4});
      f.SetRef(3, t.table_pos);
      t.SetI32(0, dec_prec);
      t.SetI32(1, 2);
      t.SetI32(2, dec_bits);
    }
    fb.FinishRoot(msg.table_pos);
    return WrapArrowIpcMessage(fb.buf, {});
  };

  auto build_utf8_dict_batch =
      [&](int64_t dict_id, bool is_delta, const std::vector<std::string> &vals,
          const std::vector<bool> &valid) -> std::string {
    std::vector<uint8_t> body;
    // Buffer 0: validity bitmap (padded to 8 bytes)
    size_t val_off = 0;
    size_t val_bytes = (vals.size() + 7) / 8;
    int64_t null_cnt = 0;
    body.resize(val_bytes,
                0xFF); // intentionally fill trailing padding bits with 1!
    for (size_t i = 0; i < vals.size(); i++) {
      if (!valid[i]) {
        body[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7u)));
        null_cnt++;
      }
    }
    while (body.size() % 8 != 0) {
      body.push_back(0);
    }
    // Buffer 1: offsets (int32 * (N+1))
    size_t off_off = body.size();
    int32_t cur = 0;
    for (size_t i = 0; i <= vals.size(); i++) {
      for (int b = 0; b < 4; b++) {
        body.push_back(static_cast<uint8_t>((cur >> (b * 8)) & 0xFF));
      }
      if (i < vals.size()) {
        cur += static_cast<int32_t>(vals[i].size());
      }
    }
    size_t off_len = (vals.size() + 1) * 4;
    while (body.size() % 8 != 0) {
      body.push_back(0);
    }
    // Buffer 2: UTF-8 data
    size_t data_off = body.size();
    for (const auto &s : vals) {
      body.insert(body.end(), s.begin(), s.end());
    }
    size_t data_len = static_cast<size_t>(cur);
    while (body.size() % 8 != 0) {
      body.push_back(0);
    }

    MiniFb fb;
    MiniFb::TableBuilder msg(fb, {2, 1, 4, 8});
    msg.SetI16(0, 4);
    msg.SetU8(1, 2); // DictionaryBatch
    msg.SetI64(3, static_cast<int64_t>(body.size()));
    MiniFb::TableBuilder db(fb, {8, 4, 1});
    msg.SetRef(2, db.table_pos);
    db.SetI64(0, dict_id);
    db.SetU8(2, is_delta ? 1 : 0);
    MiniFb::TableBuilder rb(fb, {8, 4, 4, 0});
    db.SetRef(1, rb.table_pos);
    rb.SetI64(0, static_cast<int64_t>(vals.size()));
    rb.SetRef(
        1, fb.WritePairI64Vec({{static_cast<int64_t>(vals.size()), null_cnt}}));
    rb.SetRef(
        2,
        fb.WritePairI64Vec(
            {{static_cast<int64_t>(val_off), static_cast<int64_t>(val_bytes)},
             {static_cast<int64_t>(off_off), static_cast<int64_t>(off_len)},
             {static_cast<int64_t>(data_off),
              static_cast<int64_t>(data_len)}}));
    fb.FinishRoot(msg.table_pos);
    return WrapArrowIpcMessage(fb.buf, body);
  };

  auto build_record_batch = [&]() -> std::string {
    // 4 rows:
    //   Id: [10, NULL, 30, 40]
    //   Region (dict idx): [0("East"), 1(dict-NULL), NULL(row-val-NULL),
    //   2("West"-delta)] Price (dec128(10,2)): [1234 (12.34), 5678 (56.78),
    //   NULL, -999 (-9.99)]
    std::vector<uint8_t> body;
    auto push_buf = [&](const std::vector<uint8_t> &b) {
      while (body.size() % 8 != 0) {
        body.push_back(0);
      }
      int64_t off = static_cast<int64_t>(body.size());
      body.insert(body.end(), b.begin(), b.end());
      return std::make_pair(off, static_cast<int64_t>(b.size()));
    };
    auto append_i64 = [](std::vector<uint8_t> &v, int64_t x) {
      uint64_t u = static_cast<uint64_t>(x);
      for (int i = 0; i < 8; i++) {
        v.push_back(static_cast<uint8_t>((u >> (i * 8)) & 0xFF));
      }
    };

    // Col 0: Id validity (0b1101 = 0x0D) + 4 x int64
    auto c0_val = push_buf({0x0D});
    std::vector<uint8_t> c0_data_v;
    append_i64(c0_data_v, 10);
    append_i64(c0_data_v, 0);
    append_i64(c0_data_v, 30);
    append_i64(c0_data_v, 40);
    auto c0_data = push_buf(c0_data_v);

    // Col 1: Region dict validity (0b1011 = 0x0B -> row 2 is NULL!) + 4 x int8
    auto c1_val = push_buf({0x0B});
    auto c1_idx = push_buf({0, 1, 0, 2});

    // Col 2: Price validity (0b1011 = 0x0B) + 4 x 16-byte LE decimal128
    auto c2_val = push_buf({0x0B});
    std::vector<uint8_t> c2_data_v;
    append_i64(c2_data_v, 1234);
    append_i64(c2_data_v, 0);
    append_i64(c2_data_v, 5678);
    append_i64(c2_data_v, 0);
    append_i64(c2_data_v, 0);
    append_i64(c2_data_v, 0);
    append_i64(c2_data_v, -999);
    append_i64(c2_data_v, -1); // sign-extended upper 64 bits
    auto c2_data = push_buf(c2_data_v);

    while (body.size() % 8 != 0) {
      body.push_back(0);
    }

    MiniFb fb;
    MiniFb::TableBuilder msg(fb, {2, 1, 4, 8});
    msg.SetI16(0, 4);
    msg.SetU8(1, 3); // RecordBatch
    msg.SetI64(3, static_cast<int64_t>(body.size()));
    MiniFb::TableBuilder rb(fb, {8, 4, 4, 0});
    msg.SetRef(2, rb.table_pos);
    rb.SetI64(0, 4);
    rb.SetRef(1, fb.WritePairI64Vec({{4, 1}, {4, 1}, {4, 1}}));
    rb.SetRef(2, fb.WritePairI64Vec(
                     {c0_val, c0_data, c1_val, c1_idx, c2_val, c2_data}));
    fb.FinishRoot(msg.table_pos);
    return WrapArrowIpcMessage(fb.buf, body);
  };

  // Assemble stream: Schema + Initial Dict (with a NULL entry AND padding bits
  // = 1, testing CRITICAL #5 null-sentinel fix!) + Delta Dict + RecordBatch +
  // EOS + IsExecMetrics stream + EOS!
  std::string stream =
      build_schema() +
      build_utf8_dict_batch(1, false, {"East", ""}, {true, false}) +
      build_utf8_dict_batch(1, true, {"West"}, {true}) + build_record_batch() +
      BuildArrowEos() + BuildArrowKvSchemaMessage({{"IsExecMetrics", "true"}}) +
      BuildArrowEos();

  std::vector<XmlaColumn> cols;
  std::vector<std::vector<Value>> rows;
  ArrowIpcStreamDecoder decoder(
      [&](const std::vector<XmlaColumn> &c) { cols = c; },
      [&](unique_ptr<DataChunk> chunk) {
        chunk->Flatten();
        for (idx_t r = 0; r < chunk->size(); r++) {
          std::vector<Value> row;
          for (idx_t c = 0; c < chunk->ColumnCount(); c++) {
            row.push_back(chunk->GetValue(c, r));
          }
          rows.push_back(std::move(row));
        }
        return true;
      },
      []() { return false; }, false);

  // Feed 1 byte at a time!
  for (size_t i = 0; i < stream.size(); i++) {
    REQUIRE(decoder.Feed(const_data_ptr_cast(stream.data() + i), 1));
  }
  decoder.Finish();

  REQUIRE(decoder.HasSchema());
  REQUIRE(cols.size() == 3);
  REQUIRE(cols[0].duckdb_type == LogicalType::BIGINT);
  REQUIRE(cols[1].duckdb_type == LogicalType::VARCHAR);
  REQUIRE(cols[2].duckdb_type == LogicalType::DECIMAL(10, 2));
  REQUIRE(rows.size() == 4);
  REQUIRE(rows[0][0].GetValue<int64_t>() == 10);
  REQUIRE(rows[0][1].ToString() == "East");
  REQUIRE(rows[0][2].ToString() == "12.34");
  REQUIRE(rows[1][0].IsNull());
  REQUIRE(rows[1][1].IsNull()); // dict entry 1 was NULL
  REQUIRE(rows[1][2].ToString() == "56.78");
  REQUIRE(rows[2][0].GetValue<int64_t>() == 30);
  REQUIRE(rows[2][1].IsNull()); // row-level validity NULL -> sentinel slot!
  REQUIRE(rows[2][2].IsNull());
  REQUIRE(rows[3][0].GetValue<int64_t>() == 40);
  REQUIRE(rows[3][1].ToString() == "West"); // delta dictionary value!
  REQUIRE(rows[3][2].ToString() == "-9.99");

  // Trailing IsError stream must throw IOException from Finish()
  std::string err_stream =
      stream +
      BuildArrowKvSchemaMessage({{"IsError", "true"},
                                 {"FaultCode", "E42"},
                                 {"FaultString", "boom"}}) +
      BuildArrowEos();
  ArrowIpcStreamDecoder err_dec(nullptr, nullptr, nullptr, false);
  REQUIRE(
      err_dec.Feed(const_data_ptr_cast(err_stream.data()), err_stream.size()));
  REQUIRE_THROWS_WITH(err_dec.Finish(), Catch::Matchers::Contains("E42"));

  // Trailing non-EOS garbage must throw from Finish()
  std::string garbage_stream = stream + std::string("\x01\x02\x03", 3);
  ArrowIpcStreamDecoder g_dec(nullptr, nullptr, nullptr, false);
  REQUIRE(g_dec.Feed(const_data_ptr_cast(garbage_stream.data()),
                     garbage_stream.size()));
  REQUIRE_THROWS_AS(g_dec.Finish(), IOException);

  // Invalid Int.bitWidth=128 must throw NotImplementedException
  std::string bad_int = build_schema(128, 10, 128);
  ArrowIpcStreamDecoder bad_int_dec(nullptr, nullptr, nullptr, false);
  REQUIRE_THROWS_AS(
      bad_int_dec.Feed(const_data_ptr_cast(bad_int.data()), bad_int.size()),
      NotImplementedException);

  // Invalid Decimal256 must throw NotImplementedException
  std::string bad_dec = build_schema(64, 10, 256);
  ArrowIpcStreamDecoder bad_dec_dec(nullptr, nullptr, nullptr, false);
  REQUIRE_THROWS_AS(
      bad_dec_dec.Feed(const_data_ptr_cast(bad_dec.data()), bad_dec.size()),
      NotImplementedException);

  // Cached expected_columns mismatch must throw IOException
  auto mismatched = cols;
  mismatched[0].duckdb_type = LogicalType::DOUBLE;
  ArrowIpcStreamDecoder mm_dec(nullptr, nullptr, nullptr, false, &mismatched);
  REQUIRE_THROWS_AS(
      mm_dec.Feed(const_data_ptr_cast(stream.data()), stream.size()),
      IOException);

  // Multi-EVALUATE second data stream must throw instead of silently dropping
  std::string multi_stream = stream + build_schema();
  ArrowIpcStreamDecoder multi_dec(nullptr, nullptr, nullptr, false);
  REQUIRE_THROWS_AS(multi_dec.Feed(const_data_ptr_cast(multi_stream.data()),
                                   multi_stream.size()),
                    IOException);

  // StatementEligibleForArrowRest comment/string/multi-EVALUATE edge cases
  REQUIRE(StatementEligibleForArrowRest(
      "EVALUATE ROW(\"x\", \"$SYSTEM.TMSCHEMA_TABLES\")"));
  REQUIRE(!StatementEligibleForArrowRest(
      "-- leading comment\nSELECT * FROM $SYSTEM.TMSCHEMA_TABLES"));
  REQUIRE(!StatementEligibleForArrowRest("(SELECT 1)"));
  REQUIRE(!StatementEligibleForArrowRest("EVALUATE 'A' EVALUATE 'B'"));

  // LZ4_FRAME invalid FLG reserved bit, bad BD byte, trailing bytes rejected
  auto valid_lz4 = BuildSimpleLz4Frame("hello world", true);
  auto bad_flg = valid_lz4;
  bad_flg[4] = static_cast<char>(0x62); // reserved bit 1 set
  REQUIRE_THROWS_AS(DecompressLz4FrameForTesting(bad_flg, 11), IOException);
  auto bad_bd = valid_lz4;
  bad_bd[5] = static_cast<char>(0x10); // invalid block size code
  REQUIRE_THROWS_AS(DecompressLz4FrameForTesting(bad_bd, 11), IOException);
  REQUIRE_THROWS_AS(DecompressLz4FrameForTesting(valid_lz4 + "x", 11),
                    IOException);
}

TEST_CASE("DAX pushdown AST translation guards NULL coercion, DECIMAL, "
          "infinity, bracket unescaping, and unsigned/double range bounds",
          "[pushdown]") {
  // Numeric comparison -> NOT ISBLANK(...) && (...) with is_exact=true
  {
    LegacyConstantFilter cf(ExpressionType::COMPARE_LESSTHAN,
                            Value::BIGINT(100));
    auto ef = ExpressionFilter::FromTableFilter(cf, LogicalType::BIGINT);
    bool exact = false;
    auto pred = TryTranslateFilterExprToDax(*ef->expr, "'Sales'[Amount]",
                                            LogicalType::BIGINT, exact);
    REQUIRE(exact);
    REQUIRE(pred == "NOT ISBLANK('Sales'[Amount]) && ('Sales'[Amount] < 100)");
  }
  // DECIMAL comparison -> NOT ISBLANK(...) && (...) with is_exact=false!
  {
    auto dec_t = LogicalType::DECIMAL(19, 4);
    LegacyConstantFilter cf(ExpressionType::COMPARE_GREATERTHAN,
                            Value::DECIMAL(int64_t(1005000), 19, 4));
    auto ef = ExpressionFilter::FromTableFilter(cf, dec_t);
    bool exact = true;
    auto pred =
        TryTranslateFilterExprToDax(*ef->expr, "'Sales'[Rev]", dec_t, exact);
    REQUIRE(!exact);
    REQUIRE(pred == "NOT ISBLANK('Sales'[Rev]) && ('Sales'[Rev] > 100.5000)");
  }
  // High-precision DECIMAL (> 2^53) rejected from pushdown
  {
    auto dec38 = LogicalType::DECIMAL(38, 0);
    std::string lit;
    REQUIRE(!TryFormatDaxLiteral(
        Value::DECIMAL(hugeint_t(9007199254740993LL), 38, 0), dec38, lit));
  }
  // VARCHAR equality -> superset (is_exact=false); non-equality rejected
  {
    LegacyConstantFilter cf_eq(ExpressionType::COMPARE_EQUAL, Value("East"));
    auto ef_eq = ExpressionFilter::FromTableFilter(cf_eq, LogicalType::VARCHAR);
    bool exact = true;
    auto pred = TryTranslateFilterExprToDax(*ef_eq->expr, "'T'[Region]",
                                            LogicalType::VARCHAR, exact);
    REQUIRE(!exact);
    REQUIRE(pred == "'T'[Region] = \"East\"");

    LegacyConstantFilter cf_lt(ExpressionType::COMPARE_LESSTHAN, Value("East"));
    auto ef_lt = ExpressionFilter::FromTableFilter(cf_lt, LogicalType::VARCHAR);
    REQUIRE(TryTranslateFilterExprToDax(*ef_lt->expr, "'T'[Region]",
                                        LogicalType::VARCHAR, exact)
                .empty());
  }
  // IS NULL / IS NOT NULL on numeric vs VARCHAR
  {
    LegacyIsNullFilter nf;
    auto ef = ExpressionFilter::FromTableFilter(nf, LogicalType::BIGINT);
    bool exact = false;
    REQUIRE(TryTranslateFilterExprToDax(*ef->expr, "'T'[X]",
                                        LogicalType::BIGINT,
                                        exact) == "ISBLANK('T'[X])");
    REQUIRE(exact);
    auto ef_str = ExpressionFilter::FromTableFilter(nf, LogicalType::VARCHAR);
    REQUIRE(TryTranslateFilterExprToDax(*ef_str->expr, "'T'[S]",
                                        LogicalType::VARCHAR, exact)
                .empty());
  }
  // Infinite DATE / TIMESTAMP rejected cleanly (no throw!)
  {
    std::string lit;
    REQUIRE(!TryFormatDaxLiteral(Value::DATE(date_t::infinity()),
                                 LogicalType::DATE, lit));
    REQUIRE(!TryFormatDaxLiteral(Value::TIMESTAMP(timestamp_t::infinity()),
                                 LogicalType::TIMESTAMP, lit));
  }
  // TryBuildDaxColumnRef: unescapes `]]` once and qualifies base-table [Col]
  {
    auto parsed = ParseSingleEvaluateDax("EVALUATE 'Sales'");
    std::string ref;
    REQUIRE(TryBuildDaxColumnRef("[Region]", parsed, ref));
    REQUIRE(ref == "'Sales'[Region]");
    REQUIRE(TryBuildDaxColumnRef("Sales[a]]b]", parsed, ref));
    REQUIRE(ref == "'Sales'[a]]b]");
  }
  // Unsigned integer range partitioning + >2^53 rejection + DECIMAL(19,4) guard
  {
    auto upreds = BuildNumericRangePredicates("[UId]", LogicalType::UBIGINT,
                                              Value::UBIGINT(0),
                                              Value::UBIGINT(10), 1, 2);
    REQUIRE(upreds.size() == 3);
    REQUIRE(upreds[0].find("NOT ISBLANK([UId]) &&") == 0);
    REQUIRE(upreds[2] == "ISBLANK([UId])");

    auto big_u = BuildNumericRangePredicates(
        "[UId]", LogicalType::UBIGINT, Value::UBIGINT(0),
        Value::UBIGINT(9007199254740995ULL), 0, 2);
    REQUIRE(big_u.empty());

    REQUIRE(!ColumnTypeSupportsRangePartition(LogicalType::DECIMAL(19, 4)));
    REQUIRE(ColumnTypeSupportsRangePartition(LogicalType::DECIMAL(10, 2)));

    // Extreme finite doubles [-1e308, 1e308] must produce valid finite bounds
    auto dpreds = BuildNumericRangePredicates("[D]", LogicalType::DOUBLE,
                                              Value::DOUBLE(-1e308),
                                              Value::DOUBLE(1e308), 0, 2);
    REQUIRE(dpreds.size() == 2);
    for (const auto &p : dpreds) {
      REQUIRE(p.find("nan") == std::string::npos);
      REQUIRE(p.find("inf") == std::string::npos);
      REQUIRE(p.find(">=  ") == std::string::npos);
    }
  }
}

TEST_CASE("Security: redirect SSRF rejection, A+B workspace path, MSAL cache "
          "fail-closed, and principal-scoped metadata cache",
          "[security][auth][metadata_cache]") {
  // 1. 307 redirect authority-parser differential SSRF blocked
  REQUIRE(IsTrustedPowerBIRedirectUrlForTesting(
      "https://wabi-us-east2.analysis.windows.net/metadata/v201606/"
      "generateastoken",
      "api.powerbi.com"));
  REQUIRE(IsTrustedPowerBIRedirectUrlForTesting(
      "https://api.powerbi.com:443/v1.0/myorg", "api.powerbi.com"));
  REQUIRE(!IsTrustedPowerBIRedirectUrlForTesting(
      "https://attacker.example?.analysis.windows.net/collect",
      "api.powerbi.com"));
  REQUIRE(!IsTrustedPowerBIRedirectUrlForTesting(
      "https://attacker.example#.powerbi.com/collect", "api.powerbi.com"));
  REQUIRE(!IsTrustedPowerBIRedirectUrlForTesting(
      "https://user@api.powerbi.com/x", "api.powerbi.com"));
  REQUIRE(!IsTrustedPowerBIRedirectUrlForTesting("http://api.powerbi.com/x",
                                                 "api.powerbi.com"));
  REQUIRE(!IsTrustedPowerBIRedirectUrlForTesting(
      "https://api.powerbi.com:8443/x", "api.powerbi.com"));
  REQUIRE(!IsTrustedPowerBIRedirectUrlForTesting("https://evil.example/x",
                                                 "api.powerbi.com"));

  // 2. Literal '+' in workspace path preserved; '?' in locator host rejected
  auto plus_ws = ParsePowerBIConnectionString(
      "Data Source=powerbi://api.powerbi.com/v1.0/myorg/A+B;Initial "
      "Catalog=M;");
  REQUIRE(plus_ws.endpoint.workspace_name == "A+B");
  REQUIRE_THROWS_AS(
      ParsePowerBIConnectionString(
          "Data Source=powerbi://attacker.example?.powerbi.com/WS;Initial "
          "Catalog=M;"),
      InvalidInputException);

  // 3. MSAL cache fails closed on missing/mismatched tenant/account
  const std::string msal_json = R"({
    "Account": {
      "a1": {"username": "alice@contoso.com", "realm": "tenant-a", "home_account_id": "oid1.tenant-a"},
      "b1": {"username": "bob@contoso.com", "realm": "tenant-a", "home_account_id": "oid2.tenant-a"}
    },
    "AccessToken": {
      "t_bob": {
        "home_account_id": "oid2.tenant-a",
        "realm": "tenant-a",
        "target": "https://analysis.windows.net/powerbi/api/.default",
        "secret": "bob-secret-token",
        "expires_on": "20000"
      },
      "t_alice_old": {
        "home_account_id": "oid1.tenant-a",
        "realm": "tenant-a",
        "target": "https://analysis.windows.net/powerbi/api/.default",
        "secret": "alice-old",
        "expires_on": "10400"
      },
      "t_alice_new": {
        "home_account_id": "oid1.tenant-a",
        "realm": "tenant-a",
        "target": "https://analysis.windows.net/powerbi/api/.default",
        "secret": "alice-newest",
        "expires_on": "15000"
      }
    }
  })";
  std::string selected;
  REQUIRE(TrySelectMsalTokenForTesting(msal_json, "tenant-a",
                                       "alice@contoso.com", 10000, selected));
  REQUIRE(selected == "alice-newest");
  // Within 5-minute skew (now=14800, exp=15000) -> skipped!
  REQUIRE(!TrySelectMsalTokenForTesting(msal_json, "tenant-a",
                                        "alice@contoso.com", 14800, selected));
  // Missing active tenant/username -> MUST fail closed (never return Bob's
  // token!)
  REQUIRE(!TrySelectMsalTokenForTesting(msal_json, "", "", 10000, selected));
  // Active account missing token -> MUST NOT fall back to Bob's token in same
  // realm!
  REQUIRE(!TrySelectMsalTokenForTesting(
      msal_json, "tenant-a", "charlie@contoso.com", 10000, selected));
  REQUIRE(!TrySelectMsalTokenForTesting("{bad-json", "tenant-a",
                                        "alice@contoso.com", 10000, selected));

  // 4. Principal scope stability across token rotation & distinctness across
  // users JWT payload 1: {"tid":"t1","oid":"u1","exp":1000} ->
  // eyJ0aWQiOiJ0MSIsIm9pZCI6InUxIiwiZXhwIjoxMDAwfQ JWT payload 2:
  // {"tid":"t1","oid":"u1","exp":9999} ->
  // eyJ0aWQiOiJ0MSIsIm9pZCI6InUxIiwiZXhwIjo5OTk5fQ JWT payload 3:
  // {"tid":"t2","oid":"u2","exp":9999} ->
  // eyJ0aWQiOiJ0MiIsIm9pZCI6InUyIiwiZXhwIjo5OTk5fQ
  auto p1a = ExtractPrincipalScopeForCache(
      "eyJhbGciOiJub25lIn0.eyJ0aWQiOiJ0MSIsIm9pZCI6InUxIiwiZXhwIjoxMDAwfQ."
      "sig1");
  auto p1b = ExtractPrincipalScopeForCache(
      "eyJhbGciOiJub25lIn0.eyJ0aWQiOiJ0MSIsIm9pZCI6InUxIiwiZXhwIjo5OTk5fQ."
      "sig2");
  auto p2 = ExtractPrincipalScopeForCache(
      "eyJhbGciOiJub25lIn0.eyJ0aWQiOiJ0MiIsIm9pZCI6InUyIiwiZXhwIjo5OTk5fQ."
      "sig3");
  REQUIRE(p1a == p1b);
  REQUIRE(p1a != p2);
  REQUIRE(p1a.find("eyJ") == std::string::npos);

  // 5. Metadata cache v5/v2 principal, transport, read_only isolation + rich
  // types
  auto cfg = ParsePowerBIConnectionString(
      "Data Source=powerbi://api.powerbi.com/v1.0/myorg/CacheWS;Initial "
      "Catalog=M;");
  PowerBIResolvedTarget tgt_a;
  tgt_a.workspace_id = "ws-a";
  tgt_a.dataset_id = "ds-a";
  tgt_a.internal_catalog = "sobe_wowvirtualserver-ds-a";
  tgt_a.aixl_url = "https://wabi-a.analysis.windows.net/webapi/xmla";
  tgt_a.generate_as_token_url =
      "https://wabi-a.analysis.windows.net/metadata/v201606/generateastoken";

  ClearMetadataMemoryCacheForTesting();
  StoreCachedTarget(cfg, tgt_a, "principal-a");
  PowerBIResolvedTarget loaded;
  REQUIRE(TryGetCachedTarget(cfg, loaded, "principal-a"));
  REQUIRE(loaded.workspace_id == "ws-a");
  REQUIRE(!TryGetCachedTarget(cfg, loaded, "principal-b"));

  std::vector<XmlaColumn> xmla_cols(3);
  xmla_cols[0].name = "DecCol";
  xmla_cols[0].duckdb_type = LogicalType::DECIMAL(19, 4);
  xmla_cols[1].name = "TsTzCol";
  xmla_cols[1].duckdb_type = LogicalType::TIMESTAMP_TZ;
  xmla_cols[2].name = "BlobCol";
  xmla_cols[2].duckdb_type = LogicalType::BLOB;

  std::vector<XmlaColumn> arrow_cols(1);
  arrow_cols[0].name = "ArrowOnly";
  arrow_cols[0].duckdb_type = LogicalType::INTEGER;

  StoreCachedSchema(tgt_a, "EVALUATE 'SecretPiiTable'", "user@x.com", xmla_cols,
                    false, "principal-a", false);
  StoreCachedSchema(tgt_a, "EVALUATE 'SecretPiiTable'", "user@x.com",
                    arrow_cols, true, "principal-a", false);

  std::vector<XmlaColumn> got_xmla, got_arrow, got_ro, got_other;
  REQUIRE(TryGetCachedSchema(tgt_a, "EVALUATE 'SecretPiiTable'", "user@x.com",
                             got_xmla, false, "principal-a", false));
  REQUIRE(got_xmla.size() == 3);
  REQUIRE(got_xmla[0].duckdb_type == LogicalType::DECIMAL(19, 4));
  REQUIRE(got_xmla[1].duckdb_type == LogicalType::TIMESTAMP_TZ);
  REQUIRE(got_xmla[2].duckdb_type == LogicalType::BLOB);

  REQUIRE(TryGetCachedSchema(tgt_a, "EVALUATE 'SecretPiiTable'", "user@x.com",
                             got_arrow, true, "principal-a", false));
  REQUIRE(got_arrow.size() == 1);
  REQUIRE(got_arrow[0].name == "ArrowOnly");

  REQUIRE(!TryGetCachedSchema(tgt_a, "EVALUATE 'SecretPiiTable'", "user@x.com",
                              got_ro, false, "principal-a", true));
  REQUIRE(!TryGetCachedSchema(tgt_a, "EVALUATE 'SecretPiiTable'", "user@x.com",
                              got_other, false, "principal-b", false));

  InvalidateCachedSchema(tgt_a, "EVALUATE 'SecretPiiTable'", "user@x.com",
                         false, "principal-a", false);
  InvalidateCachedSchema(tgt_a, "EVALUATE 'SecretPiiTable'", "user@x.com", true,
                         "principal-a", false);
  InvalidateCachedTarget(cfg, "principal-a");
}
