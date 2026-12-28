#include "desktop.hpp"

#include "duckdb/common/exception.hpp"

#ifdef _MSC_VER
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/windows.hpp"
#import "msado15.dll" rename("EOF", "EndOfFile") rename_namespace("ado")
#include <atomic>
#include <cmath>
#include <comdef.h>
#include <future>
#include <mutex>
#endif

namespace duckdb {

#ifdef _MSC_VER
namespace {

void EnsureCom() {
  // MSOLAP threads can outlive a closed connection, and COM unloads the
  // provider's code from under them when the last apartment ends. Keep the
  // multithreaded apartment for the life of the process. Threads that a host
  // already initialized, such as Excel's STA, keep their own apartment.
  static const HRESULT status = [] {
    CO_MTA_USAGE_COOKIE cookie;
    return CoIncrementMTAUsage(&cookie);
  }();
  if (FAILED(status)) {
    throw IOException("Power BI Desktop: cannot initialize COM");
  }
}

_bstr_t ToBstr(const string &text) {
  auto size = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, text.c_str(),
                                  -1, nullptr, 0);
  if (!size || text.find('\0') != string::npos) {
    throw InvalidInputException(
        "Power BI Desktop expects UTF-8 text without embedded NULs");
  }
  std::wstring buffer(size, 0);
  MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, text.c_str(), -1,
                      &buffer[0], size);
  return _bstr_t(buffer.c_str());
}

string FromBstr(const _bstr_t &text) {
  if (!text.length()) {
    return string();
  }
  auto size = WideCharToMultiByte(CP_UTF8, 0, text, text.length(), nullptr, 0,
                                  nullptr, nullptr);
  if (!size) {
    throw IOException("Power BI Desktop: cannot convert result to UTF-8");
  }
  string result(size, 0);
  WideCharToMultiByte(CP_UTF8, 0, text, text.length(), &result[0], size,
                      nullptr, nullptr);
  return result;
}

LogicalType DesktopType(ado::DataTypeEnum type) {
  switch (type) {
  case ado::adBoolean:
    return LogicalType::BOOLEAN;
  case ado::adTinyInt:
  case ado::adSmallInt:
  case ado::adInteger:
  case ado::adBigInt:
  case ado::adUnsignedTinyInt:
  case ado::adUnsignedSmallInt:
  case ado::adUnsignedInt:
    return LogicalType::BIGINT;
  case ado::adUnsignedBigInt:
    return LogicalType::UBIGINT;
  case ado::adCurrency:
    return LogicalType::DECIMAL(19, 4);
  case ado::adSingle:
  case ado::adDouble:
  case ado::adNumeric:
  case ado::adDecimal:
    return LogicalType::DOUBLE;
  case ado::adDate:
  case ado::adDBDate:
  case ado::adDBTimeStamp:
    return LogicalType::TIMESTAMP;
  default:
    return LogicalType::VARCHAR;
  }
}

Value DesktopValue(_variant_t value, const LogicalType &type) {
  if (value.vt == VT_NULL || value.vt == VT_EMPTY) {
    return Value(type);
  }
  switch (type.id()) {
  case LogicalTypeId::BOOLEAN:
    value.ChangeType(VT_BOOL);
    return Value::BOOLEAN(value.boolVal != VARIANT_FALSE);
  case LogicalTypeId::BIGINT:
    value.ChangeType(VT_I8);
    return Value::BIGINT(value.llVal);
  case LogicalTypeId::UBIGINT:
    value.ChangeType(VT_UI8);
    return Value::UBIGINT(value.ullVal);
  case LogicalTypeId::DECIMAL:
    value.ChangeType(VT_CY);
    return Value::DECIMAL(hugeint_t(value.cyVal.int64), 19, 4);
  case LogicalTypeId::DOUBLE:
    value.ChangeType(VT_R8);
    return Value::DOUBLE(value.dblVal);
  case LogicalTypeId::TIMESTAMP: {
    value.ChangeType(VT_DATE);
    // Automation dates count days from 1899-12-30 with an unsigned time
    // fraction.
    double days;
    auto fraction = std::abs(std::modf(value.date, &days));
    return Value::TIMESTAMP(
        timestamp_t((static_cast<int64_t>(days) - 25569) * 86400000000LL +
                    std::llround(fraction * 86400000000.0)));
  }
  default:
    value.ChangeType(VT_BSTR);
    return Value(FromBstr(_bstr_t(value.bstrVal, true)));
  }
}

// A stalled MSOLAP read can block even Cancel(). The provider owns its inputs
// until it unwinds. Only the row callback borrows DuckDB's scan state.
struct DesktopQuery {
  PowerBIConnectionConfig config;
  string statement;
  string original_dax;
  long seconds;
  std::vector<XmlaColumn> bound;
  std::function<bool(const std::vector<Value> &)> on_row;
  std::mutex callback_lock;
  std::atomic<bool> stopped{false};
  std::promise<std::vector<XmlaColumn>> result;
  HMODULE module;

  std::vector<XmlaColumn> Run();
};

std::vector<XmlaColumn> DesktopQuery::Run() {
  // MSOLAP may give no description, so say which step failed.
  auto failure = "cannot connect; check that Desktop is running and that the "
                 "port and Initial Catalog are current";
  try {
    ado::_ConnectionPtr connection(__uuidof(ado::Connection));
    connection->ConnectionTimeout = seconds;
    connection->CommandTimeout = seconds;
    // Never forward user-supplied hosts or extra connection properties to SSPI.
    auto source =
        "Provider=MSOLAP;Integrated Security=SSPI;Data Source=localhost:" +
        std::to_string(config.desktop_port) + ";Initial Catalog=\"" +
        StringUtil::Replace(config.initial_catalog, "\"", "\"\"") + "\";";
    if (stopped) {
      throw InterruptException();
    }
    connection->Open(ToBstr(source), L"", L"", ado::adConnectUnspecified);
    failure = "query failed; check the DAX and that Desktop is still running";
    auto execute = [&](const string &dax) {
      if (stopped) {
        throw InterruptException();
      }
      auto result = connection->Execute(ToBstr(dax), nullptr,
                                        ado::adCmdText | ado::adAsyncExecute);
      while (result && (result->State & ado::adStateExecuting)) {
        if (stopped) {
          connection->Cancel();
          throw InterruptException();
        }
        Sleep(10);
      }
      if (!result || result->State == ado::adStateClosed) {
        _com_issue_error(E_FAIL);
      }
      return result;
    };
    ado::_RecordsetPtr records;
    try {
      records = execute(statement);
    } catch (const _com_error &) {
      if (original_dax.empty() || stopped) {
        throw;
      }
      // MSOLAP uses E_FAIL for syntax errors, timeouts and runtime errors.
      // Only retry when the DAX parser rejected the TOPN rewrite.
      constexpr long dax_syntax_error = static_cast<long>(0xC10E0002);
      auto errors = connection->Errors;
      if (errors->Count != 1 ||
          errors->GetItem(_variant_t(0L))->NativeError != dax_syntax_error) {
        throw;
      }
      records = execute(original_dax);
    }
    auto fields = records->Fields;
    std::vector<ado::FieldPtr> readers;
    std::vector<XmlaColumn> columns;
    auto count = fields->Count;
    for (long i = 0; i < count; ++i) {
      auto field = fields->GetItem(_variant_t(i));
      XmlaColumn column;
      column.name = FromBstr(field->Name);
      column.duckdb_type = DesktopType(field->Type);
      columns.push_back(std::move(column));
      readers.push_back(field);
    }
    auto close = [&]() {
      records->Close();
      connection->Close();
    };
    if (bound.empty()) {
      close();
      return columns;
    }
    if (columns.size() != bound.size()) {
      throw IOException("Power BI Desktop column count changed since binding");
    }
    for (idx_t i = 0; i < columns.size(); ++i) {
      if (columns[i].name != bound[i].name ||
          columns[i].duckdb_type != bound[i].duckdb_type) {
        throw IOException(
            "Power BI Desktop schema changed since binding at column %s",
            columns[i].name);
      }
    }
    std::vector<Value> row;
    row.reserve(columns.size());
    while (!stopped && !records->EndOfFile) {
      row.clear();
      for (idx_t i = 0; i < columns.size(); ++i) {
        row.push_back(DesktopValue(readers[i]->Value, columns[i].duckdb_type));
      }
      {
        std::lock_guard<std::mutex> guard(callback_lock);
        if (stopped || !on_row(row)) {
          break;
        }
      }
      records->MoveNext();
    }
    close();
    return columns;
  } catch (const _com_error &ex) {
    if (stopped) {
      throw InterruptException();
    }
    if (ex.Error() == static_cast<HRESULT>(0x800A0E7A)) {
      throw IOException(
          "Power BI Desktop requires the Microsoft Analysis Services OLE DB "
          "provider (MSOLAP), which is not installed for this process. Install "
          "the %d-bit provider to match DuckDB's architecture",
          static_cast<int32_t>(sizeof(void *) * 8));
    }
    auto detail = FromBstr(ex.Description());
    throw IOException(
        "Power BI Desktop on localhost:%d (MSOLAP): %s%s (HRESULT %d)",
        config.desktop_port, failure, detail.empty() ? detail : ": " + detail,
        static_cast<int32_t>(ex.Error()));
  }
}

void CALLBACK RunDesktopQuery(PTP_CALLBACK_INSTANCE instance, void *data) {
  std::unique_ptr<std::shared_ptr<DesktopQuery>> owner(
      static_cast<std::shared_ptr<DesktopQuery> *>(data));
  auto &query = **owner;
  FreeLibraryWhenCallbackReturns(instance, query.module);
  CallbackMayRunLong(instance);
  try {
    query.result.set_value(query.Run());
  } catch (...) {
    query.result.set_exception(std::current_exception());
  }
}

} // namespace
#endif

std::vector<XmlaColumn>
QueryDesktop(const PowerBIConnectionConfig &config, const string &statement,
             int64_t timeout_ms, const std::vector<XmlaColumn> *bound,
             const std::function<bool(const std::vector<Value> &)> &on_row,
             const std::function<bool()> &stopped, const string *original_dax) {
#ifndef _MSC_VER
  throw InvalidInputException(
      "Power BI Desktop connections require a native Windows MSVC build");
#else
  if (timeout_ms > 1000LL * LONG_MAX) {
    throw InvalidInputException(
        "Power BI Desktop timeout exceeds the provider limit");
  }
  EnsureCom();
  auto query = std::make_shared<DesktopQuery>();
  query->config = config;
  query->statement = statement;
  if (original_dax) {
    query->original_dax = *original_dax;
  }
  query->seconds = static_cast<long>((timeout_ms + 999) / 1000);
  if (bound) {
    query->bound = *bound;
    query->on_row = on_row;
  }
  auto result = query->result.get_future();
  // A host can unload the extension immediately after an interrupt.
  auto owner = std::make_unique<std::shared_ptr<DesktopQuery>>(query);
  if (!GetModuleHandleExW(GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS,
                          reinterpret_cast<LPCWSTR>(&RunDesktopQuery),
                          &query->module)) {
    throw IOException("Power BI Desktop: cannot retain provider worker module");
  }
  auto context = owner.release();
  if (!TrySubmitThreadpoolCallback(RunDesktopQuery, context, nullptr)) {
    owner.reset(context);
    FreeLibrary(query->module);
    throw IOException("Power BI Desktop: cannot start provider worker");
  }
  while (result.wait_for(std::chrono::milliseconds(10)) !=
         std::future_status::ready) {
    if (stopped()) {
      query->stopped = true;
      {
        std::lock_guard<std::mutex> guard(query->callback_lock);
        query->on_row = nullptr;
      }
      // Let a responsive provider close before returning, but never wait on
      // an unresponsive connection for the full login or command timeout.
      result.wait_for(std::chrono::milliseconds(100));
      throw InterruptException();
    }
  }
  return result.get();
#endif
}

} // namespace duckdb
