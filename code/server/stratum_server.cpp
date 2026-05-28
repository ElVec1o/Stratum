// stratum_server.cpp — self-contained HTTP/1.1 + SSE server for Stratum.
//
// One binary. No external deps. Opens a port, serves a live web dashboard,
// streams Top-K deltas to subscribers. Total: ~400 lines including the HTTP
// parser. The whole control plane runs on a single housekeeping thread —
// shared-nothing means the workers don't even know the server exists.
//
//   GET  /              → embedded dashboard (web/index.html if present)
//   POST /ingest        → newline-separated uint64s (or ?random=N for demo)
//   GET  /topk          → JSON / CSV / ASCII (negotiated via Accept or ?format=)
//   GET  /stream        → SSE: { generation, threshold, entered[], exited[] }
//   GET  /metrics       → Prometheus exposition
//   GET  /healthz       → 200 ok
#include "stratum/pipeline.hpp"
#include "stratum/sse_delta.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#include <atomic>
#include <csignal>
#include <iomanip>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using namespace stratum;

// =========================================================================
//  Tiny HTTP/1.1 layer
// =========================================================================

struct Request {
    std::string method, path, query, body;
    std::string accept, content_type;
};

static bool read_line(int fd, std::string& out, std::size_t cap = 8192) {
    out.clear();
    char c;
    while (out.size() < cap) {
        ssize_t n = ::recv(fd, &c, 1, 0);
        if (n <= 0) return false;
        if (c == '\n') { if (!out.empty() && out.back() == '\r') out.pop_back(); return true; }
        out.push_back(c);
    }
    return false;
}

static bool read_exact(int fd, char* buf, std::size_t n) {
    std::size_t got = 0;
    while (got < n) {
        ssize_t r = ::recv(fd, buf + got, n - got, 0);
        if (r <= 0) return false;
        got += r;
    }
    return true;
}

static bool parse_request(int fd, Request& r) {
    std::string line;
    if (!read_line(fd, line)) return false;
    // METHOD PATH HTTP/1.1
    auto sp1 = line.find(' ');
    auto sp2 = line.find(' ', sp1 + 1);
    if (sp1 == std::string::npos || sp2 == std::string::npos) return false;
    r.method = line.substr(0, sp1);
    std::string full = line.substr(sp1 + 1, sp2 - sp1 - 1);
    auto q = full.find('?');
    if (q == std::string::npos) { r.path = full; }
    else { r.path = full.substr(0, q); r.query = full.substr(q + 1); }

    std::size_t content_length = 0;
    while (true) {
        if (!read_line(fd, line)) return false;
        if (line.empty()) break;
        auto colon = line.find(':');
        if (colon == std::string::npos) continue;
        std::string name = line.substr(0, colon);
        std::string value = line.substr(colon + 1);
        while (!value.empty() && value.front() == ' ') value.erase(value.begin());
        for (auto& c : name) c = static_cast<char>(::tolower(c));
        if (name == "content-length") content_length = std::stoul(value);
        else if (name == "accept") r.accept = value;
        else if (name == "content-type") r.content_type = value;
    }
    if (content_length > 0) {
        r.body.resize(content_length);
        if (!read_exact(fd, r.body.data(), content_length)) return false;
    }
    return true;
}

static std::string query_param(const std::string& q, const std::string& key) {
    std::size_t pos = 0;
    while (pos < q.size()) {
        std::size_t amp = q.find('&', pos);
        std::string kv = q.substr(pos, amp == std::string::npos ? std::string::npos : amp - pos);
        auto eq = kv.find('=');
        if (eq != std::string::npos && kv.substr(0, eq) == key) return kv.substr(eq + 1);
        if (amp == std::string::npos) break;
        pos = amp + 1;
    }
    return {};
}

static void write_all(int fd, const std::string& s) {
    const char* p = s.data(); std::size_t left = s.size();
    while (left) {
        ssize_t n = ::send(fd, p, left, 0);
        if (n <= 0) return;
        p += n; left -= n;
    }
}

static void send_response(int fd, int status, const std::string& content_type,
                          const std::string& body) {
    std::ostringstream o;
    o << "HTTP/1.1 " << status << " " << (status == 200 ? "OK" : "Status") << "\r\n"
      << "Content-Type: " << content_type << "\r\n"
      << "Content-Length: " << body.size() << "\r\n"
      << "Access-Control-Allow-Origin: *\r\n"
      << "Connection: close\r\n\r\n"
      << body;
    write_all(fd, o.str());
}

// =========================================================================
//  Endpoint handlers
// =========================================================================

static std::string slurp(const std::string& path) {
    std::ifstream f(path); if (!f) return {};
    std::ostringstream o; o << f.rdbuf(); return o.str();
}

static const char* EMBEDDED_DASHBOARD =
    "<!doctype html><title>Stratum</title>"
    "<style>body{font-family:ui-monospace,Menlo,monospace;background:#111;color:#eee;padding:2rem}"
    "h1{color:#0ff}.row{display:flex;gap:1rem;margin:.25rem 0}"
    ".v{color:#0f0;min-width:20ch}.lbl{color:#888;width:14ch}</style>"
    "<h1>Stratum (fallback dashboard — web/index.html not found)</h1>"
    "<div id=\"out\"></div>"
    "<script>const e=new EventSource('/stream');e.onmessage=ev=>{"
    "const d=JSON.parse(ev.data);document.getElementById('out').innerText="
    "'gen='+d.generation+' thr=['+d.thresholds.join(',')+']\\nentered='+JSON.stringify(d.entered)"
    "+'\\nexited='+JSON.stringify(d.exited);};</script>";

static void handle_dashboard(int fd) {
    std::string html = slurp("web/index.html");
    if (html.empty()) html = EMBEDDED_DASHBOARD;
    send_response(fd, 200, "text/html; charset=utf-8", html);
}

static void handle_static(int fd, const std::string& path) {
    // serve web/<basename> if exists, else 404
    std::string p = "web" + path;
    std::string body = slurp(p);
    if (body.empty()) { send_response(fd, 404, "text/plain", "not found\n"); return; }
    std::string ct = "application/octet-stream";
    if (path.find(".js") != std::string::npos) ct = "application/javascript";
    else if (path.find(".css") != std::string::npos) ct = "text/css";
    else if (path.find(".html") != std::string::npos) ct = "text/html";
    send_response(fd, 200, ct, body);
}

static void handle_ingest(int fd, Pipeline& pipe, const Request& r) {
    uint64_t accepted = 0;
    std::string n_str = query_param(r.query, "random");
    if (!n_str.empty()) {
        std::size_t n = std::stoul(n_str);
        static thread_local std::mt19937_64 rng(std::random_device{}());
        const uint32_t S = static_cast<uint32_t>(pipe.shards());
        for (std::size_t i = 0; i < n; ++i) {
            uint64_t v = rng();
            if (pipe.ingest(static_cast<uint32_t>(v % S), v)) ++accepted;
        }
    } else if (r.content_type.find("application/octet-stream") != std::string::npos) {
        const std::size_t n = r.body.size() / sizeof(uint64_t);
        const uint64_t* data = reinterpret_cast<const uint64_t*>(r.body.data());
        const uint32_t S = static_cast<uint32_t>(pipe.shards());
        for (std::size_t i = 0; i < n; ++i) {
            uint64_t v = data[i];
            if (pipe.ingest(static_cast<uint32_t>(v % S), v)) ++accepted;
        }
    } else {
        // text/plain: newline-separated decimal uint64s
        std::istringstream is(r.body);
        std::string tok;
        const uint32_t S = static_cast<uint32_t>(pipe.shards());
        while (is >> tok) {
            try {
                uint64_t v = std::stoull(tok);
                if (pipe.ingest(static_cast<uint32_t>(v % S), v)) ++accepted;
            } catch (...) {}
        }
    }
    std::ostringstream o; o << "{\"accepted\":" << accepted << "}\n";
    send_response(fd, 200, "application/json", o.str());
}

static void handle_topk(int fd, Pipeline& pipe, const Request& r) {
    auto top = pipe.global_topk();
    std::string fmt = query_param(r.query, "format");
    if (fmt.empty() && r.accept.find("text/plain") != std::string::npos) fmt = "ascii";
    if (fmt == "ascii") {
        std::ostringstream o;
        o << "Stratum Top-" << top.size() << "  gen=" << pipe.merge_generation() << "\n";
        o << "---------------------------------------\n";
        uint64_t maxv = top.empty() ? 1 : top.front();
        for (std::size_t i = 0; i < top.size(); ++i) {
            int bar = maxv ? static_cast<int>(30.0 * top[i] / static_cast<double>(maxv)) : 0;
            o << "  " << std::setw(3) << (i + 1) << "  ";
            for (int j = 0; j < bar; ++j) o << '#';
            for (int j = bar; j < 30; ++j) o << ' ';
            o << "  " << top[i] << "\n";
        }
        send_response(fd, 200, "text/plain; charset=utf-8", o.str());
        return;
    }
    if (fmt == "csv") {
        std::ostringstream o; o << "rank,value\n";
        for (std::size_t i = 0; i < top.size(); ++i) o << (i + 1) << "," << top[i] << "\n";
        send_response(fd, 200, "text/csv", o.str());
        return;
    }
    // JSON default
    std::ostringstream o;
    o << "{\"generation\":" << pipe.merge_generation() << ",\"top\":[";
    for (std::size_t i = 0; i < top.size(); ++i) { if (i) o << ","; o << top[i]; }
    o << "]}\n";
    send_response(fd, 200, "application/json", o.str());
}

static void handle_metrics(int fd, Pipeline& pipe) {
    auto top = pipe.global_topk();
    std::ostringstream o;
    o << "# HELP stratum_merge_generation Total merge passes completed\n"
      << "# TYPE stratum_merge_generation counter\n"
      << "stratum_merge_generation " << pipe.merge_generation() << "\n"
      << "# HELP stratum_topk_size Current Top-K size\n"
      << "# TYPE stratum_topk_size gauge\n"
      << "stratum_topk_size " << top.size() << "\n"
      << "# HELP stratum_shards Worker shard count\n"
      << "# TYPE stratum_shards gauge\n"
      << "stratum_shards " << pipe.shards() << "\n"
      << "# HELP stratum_threshold_max Largest current per-shard threshold\n"
      << "# TYPE stratum_threshold_max gauge\n"
      << "stratum_threshold_max " << (top.empty() ? 0 : top.back()) << "\n";
    send_response(fd, 200, "text/plain; version=0.0.4", o.str());
}

// =========================================================================
//  SSE stream — delta-encoded Top-K changes
// =========================================================================

static void handle_stream(int fd, Pipeline& pipe) {
    const std::string hdr =
        "HTTP/1.1 200 OK\r\n"
        "Content-Type: text/event-stream\r\n"
        "Cache-Control: no-cache\r\n"
        "Access-Control-Allow-Origin: *\r\n"
        "Connection: close\r\n\r\n";
    write_all(fd, hdr);

    std::vector<uint64_t> prev_sorted;
    uint64_t last_gen = ~uint64_t(0);
    while (true) {
        const uint64_t gen = pipe.merge_generation();
        if (gen != last_gen) {
            auto top = pipe.global_topk();
            auto next_sorted = sorted_copy(top);
            TopKDelta d = diff_topk(prev_sorted, next_sorted);
            std::ostringstream o;
            o << "data: {\"generation\":" << gen
              << ",\"thresholds\":[" << (top.empty() ? 0 : top.back()) << "]"
              << ",\"entered\":[";
            for (std::size_t i = 0; i < d.entered.size(); ++i) { if (i) o << ","; o << d.entered[i]; }
            o << "],\"exited\":[";
            for (std::size_t i = 0; i < d.exited.size(); ++i) { if (i) o << ","; o << d.exited[i]; }
            o << "],\"size\":" << top.size() << "}\n\n";
            const std::string msg = o.str();
            const ssize_t n = ::send(fd, msg.data(), msg.size(), 0);
            if (n <= 0) break;
            prev_sorted = std::move(next_sorted);
            last_gen = gen;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
}

// =========================================================================
//  Connection dispatch
// =========================================================================

static void handle(int fd, Pipeline& pipe) {
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    Request r;
    if (!parse_request(fd, r)) { ::close(fd); return; }

    if (r.method == "GET" && (r.path == "/" || r.path == "/dashboard")) handle_dashboard(fd);
    else if (r.method == "GET" && r.path == "/healthz") send_response(fd, 200, "text/plain", "ok\n");
    else if (r.method == "GET" && r.path == "/topk") handle_topk(fd, pipe, r);
    else if (r.method == "GET" && r.path == "/metrics") handle_metrics(fd, pipe);
    else if (r.method == "GET" && r.path == "/stream") handle_stream(fd, pipe);
    else if (r.method == "POST" && r.path == "/ingest") handle_ingest(fd, pipe, r);
    else if (r.method == "GET" && r.path.rfind("/static/", 0) == 0) handle_static(fd, r.path.substr(7));
    else send_response(fd, 404, "text/plain", "not found\n");
    ::close(fd);
}

// =========================================================================
//  main
// =========================================================================

static std::atomic<bool> g_running{true};
static void on_signal(int) { g_running.store(false); }

int main(int argc, char** argv) {
    int port = 8080;
    int shards = 4;
    for (int i = 1; i + 1 < argc; ++i) {
        if (!std::strcmp(argv[i], "--port")) port = std::atoi(argv[++i]);
        else if (!std::strcmp(argv[i], "--shards")) shards = std::atoi(argv[++i]);
    }

    PipelineConfig c;
    c.shards = shards;
    c.queue_size = 1 << 16;
    c.local_k = 256;
    c.global_k = 64;
    c.topk_buffer = 4096;
    c.merge_interval = std::chrono::milliseconds(100);
    Pipeline pipe(c);

    int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    int one = 1; ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        std::fprintf(stderr, "bind failed on port %d\n", port);
        return 1;
    }
    if (::listen(listen_fd, 128) != 0) { std::fprintf(stderr, "listen failed\n"); return 1; }
    std::signal(SIGINT, on_signal);
    std::signal(SIGPIPE, SIG_IGN);

    std::fprintf(stderr,
        "Stratum live dashboard ready:\n"
        "    http://127.0.0.1:%d/\n"
        "    curl -s http://127.0.0.1:%d/topk?format=ascii\n"
        "    curl -X POST 'http://127.0.0.1:%d/ingest?random=100000'\n"
        "    curl -N http://127.0.0.1:%d/stream\n"
        "Ctrl-C to stop.\n", port, port, port, port);

    while (g_running.load()) {
        sockaddr_in client{};
        socklen_t clen = sizeof(client);
        int fd = ::accept(listen_fd, reinterpret_cast<sockaddr*>(&client), &clen);
        if (fd < 0) { if (g_running.load()) continue; else break; }
        std::thread(handle, fd, std::ref(pipe)).detach();
    }
    ::close(listen_fd);
    return 0;
}
