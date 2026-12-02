#pragma once

// Local fake Deribit server that speaks real TLS + WebSocket, shared by the client and
// strategy tests. A throwaway self-signed certificate for 127.0.0.1 is generated once per
// process and handed to the client as its CA file, so the full verification path is
// exercised too.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <initializer_list>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <boost/json.hpp>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include "deribit/client.hpp"

namespace fake {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
namespace ssl = asio::ssl;
namespace json = boost::json;
using tcp = asio::ip::tcp;
using de::deribit::ClientOptions;

struct TestCert {
    std::string cert_pem, key_pem, ca_path;
};

inline std::string bio_to_string(BIO* bio) {
    char* data = nullptr;
    const long len = BIO_get_mem_data(bio, &data);
    return std::string(data, static_cast<std::size_t>(len));
}

// Self-signed P-256 certificate with SAN IP:127.0.0.1, written once per process.
inline const TestCert& test_cert() {
    static const TestCert cert = [] {
        TestCert c;
        EVP_PKEY* key = EVP_EC_gen("P-256");
        X509* x = X509_new();
        X509_set_version(x, 2);
        ASN1_INTEGER_set(X509_get_serialNumber(x), 1);
        X509_gmtime_adj(X509_getm_notBefore(x), -3600);
        X509_gmtime_adj(X509_getm_notAfter(x), 86400);
        X509_set_pubkey(x, key);
        // Build the name separately: OpenSSL 4 returns the certificate's own subject name as const.
        X509_NAME* name = X509_NAME_new();
        X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>("127.0.0.1"), -1, -1, 0);
        X509_set_subject_name(x, name);  // both copy the name
        X509_set_issuer_name(x, name);
        X509_NAME_free(name);
        X509V3_CTX ctx;
        X509V3_set_ctx_nodb(&ctx);
        X509V3_set_ctx(&ctx, x, x, nullptr, nullptr, 0);
        for (auto [nid, value] : {std::pair{NID_subject_alt_name, "IP:127.0.0.1"}, std::pair{NID_basic_constraints, "critical,CA:TRUE"}}) {
            X509_EXTENSION* ext = X509V3_EXT_conf_nid(nullptr, &ctx, nid, value);
            X509_add_ext(x, ext, -1);
            X509_EXTENSION_free(ext);
        }
        X509_sign(x, key, EVP_sha256());
        BIO* cb = BIO_new(BIO_s_mem());
        PEM_write_bio_X509(cb, x);
        c.cert_pem = bio_to_string(cb);
        BIO_free(cb);
        BIO* kb = BIO_new(BIO_s_mem());
        PEM_write_bio_PrivateKey(kb, key, nullptr, nullptr, 0, nullptr, nullptr);
        c.key_pem = bio_to_string(kb);
        BIO_free(kb);
        X509_free(x);
        EVP_PKEY_free(key);
        const auto path = std::filesystem::temp_directory_path() /
                          ("de_test_ca_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".pem");
        std::ofstream(path, std::ios::binary) << c.cert_pem;
        c.ca_path = path.string();
        return c;
    }();
    return cert;
}

// Scripted Deribit stand-in. Serves one connection at a time (sync I/O on its own
// thread); `handler` is called for every JSON-RPC request and replies via Conn.
class FakeDeribit {
public:
    struct Conn {
        websocket::stream<ssl::stream<tcp::socket>>& ws;
        int index;  // 1 for the first connection, 2 after a reconnect, ...
        bool drop = false;  // set by the handler to cut the TCP connection
        void send(const json::value& v) { ws.write(asio::buffer(json::serialize(v))); }
        void result(const json::object& req, json::value result) {
            send(json::object{{"jsonrpc", "2.0"}, {"id", req.at("id")}, {"result", std::move(result)}});
        }
        void error(const json::object& req, int code, const char* message) {
            send(json::object{{"jsonrpc", "2.0"}, {"id", req.at("id")}, {"error", {{"code", code}, {"message", message}}}});
        }
        void notify(const std::string& channel, json::value data) {
            send(json::object{{"jsonrpc", "2.0"}, {"method", "subscription"}, {"params", {{"channel", channel}, {"data", std::move(data)}}}});
        }
    };
    using Handler = std::function<void(Conn&, const json::object& request, const std::string& method)>;

    explicit FakeDeribit(Handler handler) : handler_(std::move(handler)) {
        const auto& cert = test_cert();
        tls_.use_certificate_chain(asio::buffer(cert.cert_pem));
        tls_.use_private_key(asio::buffer(cert.key_pem), ssl::context::pem);
        acceptor_.open(tcp::v4());
        acceptor_.bind({asio::ip::make_address("127.0.0.1"), 0});
        acceptor_.listen();
        port_ = acceptor_.local_endpoint().port();
        thread_ = std::thread([this] { run(); });
    }

    ~FakeDeribit() {
        stop_ = true;
        try {  // unblock accept()
            asio::io_context io;
            tcp::socket s(io);
            s.connect({asio::ip::make_address("127.0.0.1"), port_});
        } catch (...) {
        }
        thread_.join();
    }

    std::string port() const { return std::to_string(port_); }
    int connections() const { return connections_.load(); }

    // Methods received so far, as "conn:method".
    std::vector<std::string> log() {
        std::lock_guard lock(mu_);
        return log_;
    }
    bool saw(const std::string& entry) {
        auto l = log();
        return std::find(l.begin(), l.end(), entry) != l.end();
    }

private:
    void run() {
        while (!stop_) {
            tcp::socket socket(io_);
            beast::error_code ec;
            acceptor_.accept(socket, ec);
            if (ec || stop_) break;
            const int index = ++connections_;
            try {
                websocket::stream<ssl::stream<tcp::socket>> ws(std::move(socket), tls_);
                ws.next_layer().handshake(ssl::stream_base::server);
                ws.accept();
                Conn conn{ws, index};
                for (;;) {
                    beast::flat_buffer buffer;
                    ws.read(buffer);
                    const auto req = json::parse(beast::buffers_to_string(buffer.data())).as_object();
                    const std::string method(req.at("method").as_string());
                    {
                        std::lock_guard lock(mu_);
                        log_.push_back(std::to_string(index) + ":" + method);
                    }
                    handler_(conn, req, method);
                    if (conn.drop) {
                        beast::get_lowest_layer(ws).close();
                        break;
                    }
                }
            } catch (const std::exception&) {
                // client went away; wait for the next connection
            }
        }
    }

    Handler handler_;
    asio::io_context io_;
    ssl::context tls_{ssl::context::tls_server};
    tcp::acceptor acceptor_{io_};
    std::uint16_t port_ = 0;
    std::thread thread_;
    std::atomic<bool> stop_{false};
    std::atomic<int> connections_{0};
    std::mutex mu_;
    std::vector<std::string> log_;
};

// Default replies for the housekeeping calls every connection makes.
inline bool housekeeping(FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
    if (m == "public/set_heartbeat" || m == "public/test") {
        c.result(req, "ok");
        return true;
    }
    if (m == "public/auth") {
        c.result(req, {{"access_token", "at"}, {"refresh_token", "rt"}, {"expires_in", 900}, {"token_type", "bearer"}});
        return true;
    }
    if (m == "public/unsubscribe" || m == "private/unsubscribe") {
        c.result(req, req.at("params").at("channels"));
        return true;
    }
    return false;
}

inline ClientOptions options_for(const FakeDeribit& server, bool credentials = false) {
    ClientOptions o;
    o.host = "127.0.0.1";
    o.port = server.port();
    o.ca_file = test_cert().ca_path;
    o.request_timeout_ms = 2000;
    if (credentials) {
        o.client_id = "id";
        o.client_secret = "secret";
    }
    return o;
}

template <class Pred>
inline bool wait_until(Pred pred, int timeout_ms = 5000) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return pred();
}

inline json::array levels(std::initializer_list<std::pair<double, double>> l, const char* action = "new") {
    json::array a;
    for (auto [p, q] : l) a.push_back(json::array{action, p, q});
    return a;
}

}  // namespace fake
