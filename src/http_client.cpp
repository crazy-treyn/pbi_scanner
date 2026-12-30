#include "http_client.hpp"
#include "http_client_common.hpp"
#include "pbi_scanner_util.hpp"

#include "duckdb/common/http_util.hpp"
#include "duckdb/common/string_util.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <map>
#include <unordered_map>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <signal.h>
#include <sys/socket.h>
#include <time.h>
#endif

namespace duckdb {

namespace {

static constexpr int64_t DNS_CACHE_TTL_SECONDS = 300;
static constexpr idx_t DNS_CACHE_MAX_ENTRIES = 256;
static constexpr int64_t POOL_IDLE_TTL_SECONDS = 45;
static constexpr idx_t POOL_MAX_PER_ORIGIN = 16;
static constexpr idx_t POOL_MAX_TOTAL = 64;

#if !defined(_WIN32) && !defined(SO_NOSIGPIPE)
//! Blocks SIGPIPE only on the calling thread while OpenSSL performs socket
//! write()/SSL_shutdown(), draining any SIGPIPE generated within the scope
//! without mutating process-wide signal dispositions.
struct ScopedSigpipeSuppress {
  sigset_t old_mask{};
  bool active = false;

  ScopedSigpipeSuppress() {
    sigset_t pipe_set;
    sigemptyset(&pipe_set);
    sigaddset(&pipe_set, SIGPIPE);
    sigset_t pending;
    sigemptyset(&pending);
    if (sigpending(&pending) == 0 && !sigismember(&pending, SIGPIPE)) {
      if (pthread_sigmask(SIG_BLOCK, &pipe_set, &old_mask) == 0) {
        active = true;
      }
    }
  }

  ~ScopedSigpipeSuppress() {
    if (!active) {
      return;
    }
    sigset_t pipe_set;
    sigemptyset(&pipe_set);
    sigaddset(&pipe_set, SIGPIPE);
    struct timespec zero {
      0, 0
    };
    while (sigtimedwait(&pipe_set, nullptr, &zero) == -1 && errno == EINTR) {
    }
    pthread_sigmask(SIG_SETMASK, &old_mask, nullptr);
  }
};
#else
struct ScopedSigpipeSuppress {};
#endif

struct DnsCacheEntry {
  string ipv4;
  std::chrono::steady_clock::time_point expires_at;
};

struct DnsCacheState {
  std::mutex mutex;
  std::unordered_map<string, DnsCacheEntry> entries;
};

static DnsCacheState &GetDnsCache() {
  static auto *cache = new DnsCacheState();
  return *cache;
}

struct ManagedHttpClient {
  std::unique_ptr<pbi_httplib::Client> client;

  ManagedHttpClient() = default;
  explicit ManagedHttpClient(std::unique_ptr<pbi_httplib::Client> client_p)
      : client(std::move(client_p)) {}
  ~ManagedHttpClient() { Destroy(); }

  ManagedHttpClient(ManagedHttpClient &&other) noexcept = default;
  ManagedHttpClient &operator=(ManagedHttpClient &&other) noexcept {
    if (this != &other) {
      Destroy();
      client = std::move(other.client);
    }
    return *this;
  }
  ManagedHttpClient(const ManagedHttpClient &) = delete;
  ManagedHttpClient &operator=(const ManagedHttpClient &) = delete;

  void Destroy() {
    if (!client) {
      return;
    }
    ScopedSigpipeSuppress sigpipe_guard;
    // Guard against cpp-httplib 0.53.1 blocking indefinitely inside OpenSSL
    // SSL_shutdown() waiting for peer close_notify on an idle keep-alive
    // socket. Shutting down the live socket first makes SSL_shutdown return
    // immediately while still freeing SSL/CTX resources and closing the fd.
    if (client->is_socket_open()) {
      auto fd = client->socket();
      if (fd != INVALID_SOCKET) {
#ifdef _WIN32
        ::shutdown(fd, SD_BOTH);
#else
        ::shutdown(fd, SHUT_RDWR);
#endif
      }
    }
    client.reset();
  }
};

struct PooledClientEntry {
  ManagedHttpClient managed;
  std::chrono::steady_clock::time_point last_used;
};

struct HttpClientPoolState {
  std::mutex mutex;
  std::unordered_map<string, std::deque<PooledClientEntry>> by_origin;
  idx_t total_entries = 0;
};

// Intentionally immortal heap singleton so process exit never tears down
// OpenSSL SSLClient objects after OpenSSL's atexit cleanup has run.
static HttpClientPoolState &GetHttpClientPool() {
  static auto *pool = new HttpClientPoolState();
  return *pool;
}

static void
SweepExpiredPoolEntriesLocked(HttpClientPoolState &pool,
                              std::chrono::steady_clock::time_point now,
                              std::vector<ManagedHttpClient> &to_destroy) {
  for (auto it = pool.by_origin.begin(); it != pool.by_origin.end();) {
    auto &queue = it->second;
    while (!queue.empty()) {
      auto idle_sec = std::chrono::duration_cast<std::chrono::seconds>(
                          now - queue.front().last_used)
                          .count();
      if (idle_sec > POOL_IDLE_TTL_SECONDS || !queue.front().managed.client ||
          !queue.front().managed.client->is_socket_open()) {
        to_destroy.push_back(std::move(queue.front().managed));
        queue.pop_front();
        if (pool.total_entries > 0) {
          pool.total_entries--;
        }
      } else {
        break;
      }
    }
    if (queue.empty()) {
      it = pool.by_origin.erase(it);
    } else {
      ++it;
    }
  }
}

static bool KeepAlivePoolDisabled() {
  auto *value = std::getenv("PBI_SCANNER_DISABLE_HTTP_KEEPALIVE");
  if (!value || !*value) {
    return false;
  }
  auto normalized = StringUtil::Lower(Trimmed(value));
  return normalized == "1" || normalized == "true" || normalized == "yes" ||
         normalized == "on";
}

static string ExtractHost(const string &proto_host_port) {
  auto scheme_pos = proto_host_port.find("://");
  auto host_start = scheme_pos == string::npos ? 0 : scheme_pos + 3;
  auto host_port = proto_host_port.substr(host_start);

  if (!host_port.empty() && host_port.front() == '[') {
    auto closing_bracket = host_port.find(']');
    if (closing_bracket == string::npos) {
      return string();
    }
    return host_port.substr(1, closing_bracket - 1);
  }

  auto colon = host_port.rfind(':');
  if (colon != string::npos) {
    return host_port.substr(0, colon);
  }
  return host_port;
}

static string TryResolveIPv4AddressUncached(const string &host) {
  if (host.empty()) {
    return string();
  }

  addrinfo hints;
  std::memset(&hints, 0, sizeof(hints));
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;

  addrinfo *result = nullptr;
  if (getaddrinfo(host.c_str(), nullptr, &hints, &result) != 0 || !result) {
    return string();
  }

  std::unique_ptr<addrinfo, decltype(&freeaddrinfo)> result_holder(
      result, freeaddrinfo);
  for (auto *entry = result; entry; entry = entry->ai_next) {
    if (entry->ai_family != AF_INET) {
      continue;
    }

    char buffer[INET_ADDRSTRLEN];
    auto *addr = &reinterpret_cast<sockaddr_in *>(entry->ai_addr)->sin_addr;
    if (inet_ntop(AF_INET, addr, buffer, sizeof(buffer))) {
      return buffer;
    }
  }
  return string();
}

static string TryResolveIPv4AddressCached(const string &host) {
  if (host.empty()) {
    return string();
  }
  auto &cache = GetDnsCache();
  auto now = std::chrono::steady_clock::now();
  {
    std::lock_guard<std::mutex> guard(cache.mutex);
    auto it = cache.entries.find(host);
    if (it != cache.entries.end()) {
      if (it->second.expires_at > now) {
        return it->second.ipv4;
      }
      cache.entries.erase(it);
    }
  }
  auto resolved = TryResolveIPv4AddressUncached(host);
  if (!resolved.empty()) {
    std::lock_guard<std::mutex> guard(cache.mutex);
    if (cache.entries.size() >= DNS_CACHE_MAX_ENTRIES) {
      for (auto it = cache.entries.begin(); it != cache.entries.end();) {
        if (it->second.expires_at <= now) {
          it = cache.entries.erase(it);
        } else {
          ++it;
        }
      }
      if (cache.entries.size() >= DNS_CACHE_MAX_ENTRIES) {
        cache.entries.erase(cache.entries.begin());
      }
    }
    cache.entries[host] = DnsCacheEntry{
        resolved, now + std::chrono::seconds(DNS_CACHE_TTL_SECONDS)};
  }
  return resolved;
}

static pbi_httplib::Headers ToHeaders(const HttpHeaders &headers) {
  pbi_httplib::Headers result;
  for (const auto &header : headers) {
    result.insert(header);
  }
  return result;
}

static bool ResponseRequestsClose(const HttpResponse &response) {
  auto conn = StringUtil::Lower(Trimmed(response.GetHeader("Connection")));
  return conn.find("close") != string::npos;
}

static bool IsSafeStalePoolError(pbi_httplib::Error err) {
  return err == pbi_httplib::Error::Connection ||
         err == pbi_httplib::Error::Write ||
         err == pbi_httplib::Error::SSLConnection ||
         err == pbi_httplib::Error::SSLPeerCouldBeClosed_ ||
         err == pbi_httplib::Error::ConnectionTimeout;
}

static HttpResponse TransformResult(pbi_httplib::Result &result) {
  HttpResponse response;
  if (result.error() == pbi_httplib::Error::Success) {
    auto &http_response = result.value();
    response.status = http_response.status;
    response.reason = http_response.reason;
    response.body = http_response.body;
    for (const auto &header : http_response.headers) {
      response.headers.emplace_back(header.first, header.second);
    }
  } else {
    response.request_error = std::to_string(static_cast<int>(result.error()));
  }
  return response;
}

static HttpResponse TransformStreamResult(pbi_httplib::Result &result) {
  HttpResponse response;
  if (result.error() == pbi_httplib::Error::Success) {
    auto &http_response = result.value();
    response.status = http_response.status;
    response.reason = http_response.reason;
    if (http_response.status < 200 || http_response.status >= 300) {
      response.body = http_response.body;
    }
    for (const auto &header : http_response.headers) {
      response.headers.emplace_back(header.first, header.second);
    }
  } else {
    response.request_error = std::to_string(static_cast<int>(result.error()));
  }
  return response;
}

template <typename ClientT>
auto SetHostnameAddrMapCompat(ClientT &client,
                              std::map<std::string, std::string> addr_map, int)
    -> decltype(client.set_direct_hostname_addr_map(std::move(addr_map)),
                void()) {
  client.set_direct_hostname_addr_map(std::move(addr_map));
}

template <typename ClientT>
void SetHostnameAddrMapCompat(ClientT &client,
                              std::map<std::string, std::string> addr_map,
                              long) {
  client.set_hostname_addr_map(std::move(addr_map));
}

static ManagedHttpClient CreateFreshClient(const string &proto_host_port,
                                           int64_t timeout_ms,
                                           bool keep_alive) {
  auto client = make_uniq<pbi_httplib::Client>(proto_host_port);
#ifdef CPPHTTPLIB_OPENSSL_SUPPORT
  // Prevent OpenSSL SSL_shutdown() from blocking for Azure Front Door's ~40s
  // idle timeout waiting for a peer close_notify whenever a response sends
  // Connection: close (e.g. Power BI Arrow REST executeDaxQueries).
  if (auto *raw_ctx = client->tls_context()) {
    SSL_CTX_set_quiet_shutdown(static_cast<SSL_CTX *>(raw_ctx), 1);
  }
#endif
  auto seconds = static_cast<time_t>(timeout_ms / 1000);
  auto micros = static_cast<time_t>((timeout_ms % 1000) * 1000);
  auto host = ExtractHost(proto_host_port);
  auto ipv4_address = TryResolveIPv4AddressCached(host);
  if (!ipv4_address.empty()) {
    SetHostnameAddrMapCompat(*client, {{host, ipv4_address}}, 0);
  }
  client->set_address_family(AF_INET);
  client->set_follow_location(false);
  client->set_tcp_nodelay(true);
  client->set_keep_alive(keep_alive);
  client->set_socket_options([](::socket_t s) {
    pbi_httplib::set_socket_opt(s, SOL_SOCKET, SO_KEEPALIVE, 1);
#ifdef SO_NOSIGPIPE
    pbi_httplib::set_socket_opt(s, SOL_SOCKET, SO_NOSIGPIPE, 1);
#endif
  });
  client->set_write_timeout(seconds, micros);
  client->set_read_timeout(seconds, micros);
  client->set_connection_timeout(seconds, micros);
#ifdef CPPHTTPLIB_ZLIB_SUPPORT
  client->set_decompress(true);
#else
  client->set_decompress(false);
#endif
  return ManagedHttpClient(std::move(client));
}

static ManagedHttpClient AcquirePooledClient(const string &proto_host_port,
                                             int64_t timeout_ms,
                                             bool &from_pool_out) {
  from_pool_out = false;
  auto use_pool = !KeepAlivePoolDisabled();
  if (use_pool) {
    auto &pool = GetHttpClientPool();
    auto now = std::chrono::steady_clock::now();
    std::vector<ManagedHttpClient> expired;
    ManagedHttpClient leased;
    {
      std::lock_guard<std::mutex> guard(pool.mutex);
      SweepExpiredPoolEntriesLocked(pool, now, expired);
      auto it = pool.by_origin.find(proto_host_port);
      if (it != pool.by_origin.end()) {
        auto &queue = it->second;
        while (!queue.empty()) {
          auto entry = std::move(queue.back());
          queue.pop_back();
          if (pool.total_entries > 0) {
            pool.total_entries--;
          }
          auto idle_sec = std::chrono::duration_cast<std::chrono::seconds>(
                              now - entry.last_used)
                              .count();
          if (idle_sec <= POOL_IDLE_TTL_SECONDS && entry.managed.client &&
              entry.managed.client->is_socket_open()) {
            leased = std::move(entry.managed);
            break;
          }
          expired.push_back(std::move(entry.managed));
        }
        if (queue.empty()) {
          pool.by_origin.erase(it);
        }
      }
    }
    expired.clear();
    if (leased.client) {
      auto seconds = static_cast<time_t>(timeout_ms / 1000);
      auto micros = static_cast<time_t>((timeout_ms % 1000) * 1000);
      leased.client->set_write_timeout(seconds, micros);
      leased.client->set_read_timeout(seconds, micros);
      leased.client->set_connection_timeout(seconds, micros);
      leased.client->set_keep_alive(true);
      from_pool_out = true;
      return leased;
    }
  }
  return CreateFreshClient(proto_host_port, timeout_ms, use_pool);
}

static void ReleasePooledClient(const string &proto_host_port,
                                ManagedHttpClient managed, bool reusable,
                                bool stop_requested) {
  if (!managed.client) {
    return;
  }
  if (!reusable || KeepAlivePoolDisabled() || stop_requested ||
      !managed.client->is_socket_open()) {
    managed.Destroy();
    return;
  }
  auto &pool = GetHttpClientPool();
  auto now = std::chrono::steady_clock::now();
  std::vector<ManagedHttpClient> evicted;
  {
    std::lock_guard<std::mutex> guard(pool.mutex);
    SweepExpiredPoolEntriesLocked(pool, now, evicted);
    auto &queue = pool.by_origin[proto_host_port];
    if (queue.size() >= POOL_MAX_PER_ORIGIN) {
      evicted.push_back(std::move(queue.front().managed));
      queue.pop_front();
      if (pool.total_entries > 0) {
        pool.total_entries--;
      }
    }
    while (pool.total_entries >= POOL_MAX_TOTAL && !pool.by_origin.empty()) {
      auto oldest_it = pool.by_origin.end();
      for (auto it = pool.by_origin.begin(); it != pool.by_origin.end(); ++it) {
        if (it->second.empty()) {
          continue;
        }
        if (oldest_it == pool.by_origin.end() ||
            it->second.front().last_used <
                oldest_it->second.front().last_used) {
          oldest_it = it;
        }
      }
      if (oldest_it == pool.by_origin.end()) {
        break;
      }
      evicted.push_back(std::move(oldest_it->second.front().managed));
      oldest_it->second.pop_front();
      if (pool.total_entries > 0) {
        pool.total_entries--;
      }
      if (oldest_it->second.empty()) {
        pool.by_origin.erase(oldest_it);
      }
    }
    pool.by_origin[proto_host_port].push_back(
        PooledClientEntry{std::move(managed), now});
    pool.total_entries++;
  }
  evicted.clear();
}

struct InFlightGuard {
  std::mutex &lock;
  std::vector<pbi_httplib::Client *> &list;
  pbi_httplib::Client *client = nullptr;
  bool aborted = false;

  InFlightGuard(std::mutex &lock_p, std::vector<pbi_httplib::Client *> &list_p,
                const std::atomic<bool> &stop_flag,
                pbi_httplib::Client *client_p)
      : lock(lock_p), list(list_p) {
    std::lock_guard<std::mutex> guard(lock);
    if (stop_flag.load(std::memory_order_acquire)) {
      aborted = true;
      return;
    }
    client = client_p;
    list.push_back(client);
  }

  ~InFlightGuard() {
    if (!client) {
      return;
    }
    std::lock_guard<std::mutex> guard(lock);
    auto it = std::find(list.begin(), list.end(), client);
    if (it != list.end()) {
      list.erase(it);
    }
  }
};

static HttpResponse AbortedResponse() {
  HttpResponse response;
  response.request_error =
      std::to_string(static_cast<int>(pbi_httplib::Error::Canceled));
  return response;
}

} // namespace

HttpClient::HttpClient(int64_t timeout_ms_p)
    : timeout_ms(timeout_ms_p > 0 ? timeout_ms_p : 300000) {}

HttpClient::~HttpClient() { ClearClient(); }

void HttpClient::ClearClient() {
  std::lock_guard<std::mutex> guard(mutex);
  for (auto *c : in_flight_clients) {
    if (c) {
      c->stop();
    }
  }
}

HttpResponse HttpClient::Get(const string &url, const HttpHeaders &headers) {
  string path;
  string proto_host_port;
  HTTPUtil::DecomposeURL(url, path, proto_host_port);
  auto httplib_headers = ::duckdb::ToHeaders(headers);

  for (int attempt = 0; attempt < 2; attempt++) {
    if (stop_requested.load(std::memory_order_acquire)) {
      return AbortedResponse();
    }
    bool from_pool = false;
    auto managed = AcquirePooledClient(proto_host_port, timeout_ms, from_pool);
    pbi_httplib::Result result(nullptr, pbi_httplib::Error::Canceled);
    {
      InFlightGuard flight(mutex, in_flight_clients, stop_requested,
                           managed.client.get());
      if (flight.aborted) {
        return AbortedResponse();
      }
      ScopedSigpipeSuppress sigpipe_guard;
      result = managed.client->Get(path, httplib_headers);
    }
    auto response = TransformResult(result);
    bool ok = !response.HasRequestError() && response.status < 400 &&
              !ResponseRequestsClose(response);
    if (response.HasRequestError() && from_pool && attempt == 0 &&
        (IsSafeStalePoolError(result.error()) ||
         result.error() == pbi_httplib::Error::Read) &&
        !stop_requested.load(std::memory_order_acquire)) {
      managed.Destroy();
      continue;
    }
    ReleasePooledClient(proto_host_port, std::move(managed), ok,
                        stop_requested.load(std::memory_order_acquire));
    return response;
  }
  return HttpResponse();
}

HttpResponse HttpClient::Post(const string &url, const HttpHeaders &headers,
                              const string &body, const string &content_type) {
  string path;
  string proto_host_port;
  HTTPUtil::DecomposeURL(url, path, proto_host_port);
  auto httplib_headers = ::duckdb::ToHeaders(headers);

  for (int attempt = 0; attempt < 2; attempt++) {
    if (stop_requested.load(std::memory_order_acquire)) {
      return AbortedResponse();
    }
    bool from_pool = false;
    auto managed = AcquirePooledClient(proto_host_port, timeout_ms, from_pool);
    pbi_httplib::Result result(nullptr, pbi_httplib::Error::Canceled);
    {
      InFlightGuard flight(mutex, in_flight_clients, stop_requested,
                           managed.client.get());
      if (flight.aborted) {
        return AbortedResponse();
      }
      ScopedSigpipeSuppress sigpipe_guard;
      result = managed.client->Post(path, httplib_headers, body, content_type);
    }
    auto response = TransformResult(result);
    bool ok = !response.HasRequestError() && response.status < 400 &&
              !ResponseRequestsClose(response);
    if (response.HasRequestError() && from_pool && attempt == 0 &&
        IsSafeStalePoolError(result.error()) &&
        !stop_requested.load(std::memory_order_acquire)) {
      managed.Destroy();
      continue;
    }
    ReleasePooledClient(proto_host_port, std::move(managed), ok,
                        stop_requested.load(std::memory_order_acquire));
    return response;
  }
  return HttpResponse();
}

HttpResponse HttpClient::Put(const string &url, const HttpHeaders &headers,
                             const string &body, const string &content_type) {
  string path;
  string proto_host_port;
  HTTPUtil::DecomposeURL(url, path, proto_host_port);
  auto httplib_headers = ::duckdb::ToHeaders(headers);

  for (int attempt = 0; attempt < 2; attempt++) {
    if (stop_requested.load(std::memory_order_acquire)) {
      return AbortedResponse();
    }
    bool from_pool = false;
    auto managed = AcquirePooledClient(proto_host_port, timeout_ms, from_pool);
    pbi_httplib::Result result(nullptr, pbi_httplib::Error::Canceled);
    {
      InFlightGuard flight(mutex, in_flight_clients, stop_requested,
                           managed.client.get());
      if (flight.aborted) {
        return AbortedResponse();
      }
      ScopedSigpipeSuppress sigpipe_guard;
      result = managed.client->Put(path, httplib_headers, body, content_type);
    }
    auto response = TransformResult(result);
    bool ok = !response.HasRequestError() && response.status < 400 &&
              !ResponseRequestsClose(response);
    if (response.HasRequestError() && from_pool && attempt == 0 &&
        IsSafeStalePoolError(result.error()) &&
        !stop_requested.load(std::memory_order_acquire)) {
      managed.Destroy();
      continue;
    }
    ReleasePooledClient(proto_host_port, std::move(managed), ok,
                        stop_requested.load(std::memory_order_acquire));
    return response;
  }
  return HttpResponse();
}

HttpResponse HttpClient::PostStream(
    const string &url, const HttpHeaders &headers, const string &body,
    const string &content_type,
    const std::function<bool(const_data_ptr_t data, idx_t data_length)>
        &receiver,
    bool disconnect_after_response) {
  string path;
  string proto_host_port;
  HTTPUtil::DecomposeURL(url, path, proto_host_port);
  auto httplib_headers = ::duckdb::ToHeaders(headers);

  for (int attempt = 0; attempt < 2; attempt++) {
    if (stop_requested.load(std::memory_order_acquire)) {
      return AbortedResponse();
    }
    bool from_pool = false;
    auto managed = AcquirePooledClient(proto_host_port, timeout_ms, from_pool);
    auto started_at = std::chrono::steady_clock::now();
    idx_t received_chunks = 0;
    idx_t received_bytes = 0;
    int64_t first_byte_ms = -1;
    bool aborted_early = false;
    auto *raw_client = managed.client.get();
    pbi_httplib::Result result(nullptr, pbi_httplib::Error::Canceled);
    {
      InFlightGuard flight(mutex, in_flight_clients, stop_requested,
                           raw_client);
      if (flight.aborted) {
        return AbortedResponse();
      }
      ScopedSigpipeSuppress sigpipe_guard;
      result = managed.client->Post(
          path, httplib_headers, body, content_type,
          [&](const char *data, size_t data_length) {
            if (first_byte_ms < 0) {
              first_byte_ms =
                  std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::steady_clock::now() - started_at)
                      .count();
            }
            received_chunks++;
            received_bytes += data_length;
            auto should_continue =
                receiver(const_data_ptr_cast(data), data_length);
            if (!should_continue) {
              aborted_early = true;
              raw_client->stop();
            }
            return should_continue;
          });
    }
    auto response = TransformStreamResult(result);
    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - started_at)
                          .count();
    response.streamed_bytes = received_bytes;
    response.streamed_chunks = received_chunks;
    response.first_byte_ms = first_byte_ms;
    response.stream_elapsed_ms = elapsed_ms;

    if (response.HasRequestError() && from_pool && attempt == 0 &&
        received_bytes == 0 && !aborted_early &&
        IsSafeStalePoolError(result.error()) &&
        !stop_requested.load(std::memory_order_acquire)) {
      managed.Destroy();
      continue;
    }

    LogHttpPostStreamTimings(response, "HTTP");
    bool reusable = !disconnect_after_response && !aborted_early &&
                    !response.HasRequestError() && response.status >= 200 &&
                    response.status < 300 && !ResponseRequestsClose(response);
    ReleasePooledClient(proto_host_port, std::move(managed), reusable,
                        stop_requested.load(std::memory_order_acquire));
    return response;
  }
  return HttpResponse();
}

void HttpClient::Stop() {
  stop_requested.store(true, std::memory_order_release);
#if PBI_USES_HTTPLIB_BACKEND
  std::lock_guard<std::mutex> guard(mutex);
  for (auto *c : in_flight_clients) {
    if (c) {
      c->stop();
    }
  }
#endif
}

} // namespace duckdb
