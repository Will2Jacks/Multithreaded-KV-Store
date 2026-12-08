#include <iostream>
#include <vector>
#include <string>
#include <thread>
#include <chrono>
#include <atomic>
#include <algorithm>
#include <cstdint>
#include <iomanip>
#include <cstring>
#include <cerrno>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <unistd.h>

constexpr const char* SERVER_IP = "127.0.0.1";
constexpr int SERVER_PORT = 8080;
constexpr size_t NUM_CLIENTS = 16;
constexpr size_t KEYS_PER_CLIENT = 200;

static std::string make_resp(const std::vector<std::string>& args)
{
    std::string out = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& arg : args)
    {
        out += "$" + std::to_string(arg.size()) + "\r\n" + arg + "\r\n";
    }
    return out;
}

static bool send_all(int fd, const char* data, size_t len)
{
    size_t sent = 0;
    while (sent < len)
    {
        ssize_t n = send(fd, data + sent, len - sent, MSG_NOSIGNAL);
        if (n > 0)
        {
            sent += static_cast<size_t>(n);
        }
        else if (n < 0 && errno == EINTR)
        {
            continue;
        }
        else
        {
            return false;
        }
    }
    return true;
}

class RespReader
{
    int fd_;
    std::string buf_;
    size_t pos_ = 0;

    bool fill()
    {
        if (pos_ > 4096)
        {
            buf_.erase(0, pos_);
            pos_ = 0;
        }
        char tmp[4096];
        while (true)
        {
            ssize_t n = recv(fd_, tmp, sizeof(tmp), 0);
            if (n > 0)
            {
                buf_.append(tmp, static_cast<size_t>(n));
                return true;
            }
            if (n < 0 && errno == EINTR) continue;
            return false;
        }
    }

    bool read_line(std::string& line)
    {
        while (true)
        {
            size_t crlf = buf_.find("\r\n", pos_);
            if (crlf != std::string::npos)
            {
                line.assign(buf_, pos_, crlf - pos_);
                pos_ = crlf + 2;
                if (pos_ == buf_.size())
                {
                    buf_.clear();
                    pos_ = 0;
                }
                return true;
            }
            if (!fill()) return false;
        }
    }

    bool consume_bytes(size_t n)
    {
        while (buf_.size() - pos_ < n)
        {
            if (!fill()) return false;
        }
        pos_ += n;
        if (pos_ == buf_.size())
        {
            buf_.clear();
            pos_ = 0;
        }
        return true;
    }

public:
    explicit RespReader(int fd) : fd_(fd) {}

    // Reads and validates one RESP reply; sets is_hit=true for non-nil bulk strings
    bool read_reply(bool& ok, bool& is_hit)
    {
        ok = false;
        is_hit = false;
        std::string line;
        if (!read_line(line) || line.empty()) return false;

        char prefix = line[0];
        if (prefix == '+' || prefix == ':')
        {
            ok = true;
            return true;
        }
        if (prefix == '-')
        {
            ok = false;
            return true;
        }
        if (prefix == '$')
        {
            long len = std::stol(line.substr(1));
            if (len < 0)
            {
                ok = true; // Nil bulk string ($-1)
                return true;
            }
            if (!consume_bytes(static_cast<size_t>(len) + 2)) return false;
            ok = true;
            is_hit = true;
            return true;
        }
        return false;
    }
};

static int connect_client()
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    // Disable Nagle's algorithm so P=1 latency isn't artificially delayed
    int flag = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(SERVER_PORT);
    inet_pton(AF_INET, SERVER_IP, &addr.sin_addr);

    if (connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) < 0)
    {
        close(fd);
        return -1;
    }
    return fd;
}

static void run_network_phase(const std::string& label, size_t ops_per_client, size_t pipeline_depth)
{
    const std::string value_with_spaces = "hello resp world payload 0123456789";

    std::vector<std::vector<uint64_t>> thread_latencies(NUM_CLIENTS);
    std::atomic<size_t> ready{0};
    std::atomic<bool> start{false};
    std::atomic<uint64_t> total_ok{0};
    std::atomic<uint64_t> total_hits{0};
    std::atomic<uint64_t> total_errors{0};
    std::vector<std::thread> threads;

    for (size_t t = 0; t < NUM_CLIENTS; ++t)
    {
        threads.emplace_back([&, t]() {
            int fd = connect_client();
            if (fd < 0)
            {
                total_errors.fetch_add(1, std::memory_order_relaxed);
                ready.fetch_add(1, std::memory_order_release);
                return;
            }

            RespReader reader(fd);

            // Pre-build RESP SET and GET commands outside the timer
            std::vector<std::string> set_cmds;
            std::vector<std::string> get_cmds;
            set_cmds.reserve(KEYS_PER_CLIENT);
            get_cmds.reserve(KEYS_PER_CLIENT);

            std::string warmup_batch;
            for (size_t k = 0; k < KEYS_PER_CLIENT; ++k)
            {
                std::string key = "net_" + std::to_string(t) + "_" + std::to_string(k);
                set_cmds.push_back(make_resp({"SET", key, value_with_spaces}));
                get_cmds.push_back(make_resp({"GET", key}));
                warmup_batch += set_cmds.back();
            }

            // Warm up keys before starting the benchmark clock
            if (!send_all(fd, warmup_batch.data(), warmup_batch.size()))
            {
                close(fd);
                total_errors.fetch_add(1, std::memory_order_relaxed);
                ready.fetch_add(1, std::memory_order_release);
                return;
            }
            for (size_t k = 0; k < KEYS_PER_CLIENT; ++k)
            {
                bool ok = false, hit = false;
                if (!reader.read_reply(ok, hit) || !ok)
                {
                    close(fd);
                    total_errors.fetch_add(1, std::memory_order_relaxed);
                    ready.fetch_add(1, std::memory_order_release);
                    return;
                }
            }

            // Wait at the start barrier so all clients hit the server simultaneously
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire))
            {
                std::this_thread::yield();
            }

            auto& lats = thread_latencies[t];
            size_t num_batches = ops_per_client / pipeline_depth;
            lats.reserve(num_batches / 8 + 1);

            uint64_t rng = 0x9e3779b97f4a7c15ULL ^ (t + 1);
            auto next_rand = [&rng]() {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                return rng;
            };

            std::string batch;
            batch.reserve(pipeline_depth * 64);
            uint64_t local_ok = 0;
            uint64_t local_hits = 0;
            uint64_t local_err = 0;

            for (size_t b = 0; b < num_batches; ++b)
            {
                batch.clear();
                for (size_t p = 0; p < pipeline_depth; ++p)
                {
                    uint64_t r = next_rand();
                    size_t idx = r % KEYS_PER_CLIENT;
                    if (r % 10 == 0) // 10% SET, 90% GET
                        batch += set_cmds[idx];
                    else
                        batch += get_cmds[idx];
                }

                bool sample = ((b & 7) == 0);
                auto t0 = sample ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};

                if (!send_all(fd, batch.data(), batch.size()))
                {
                    ++local_err;
                    break;
                }

                bool batch_failed = false;
                for (size_t p = 0; p < pipeline_depth; ++p)
                {
                    bool ok = false, hit = false;
                    if (!reader.read_reply(ok, hit))
                    {
                        ++local_err;
                        batch_failed = true;
                        break;
                    }
                    if (ok) ++local_ok;
                    else ++local_err;
                    if (hit) ++local_hits;
                }

                if (batch_failed) break;

                if (sample)
                {
                    auto t1 = std::chrono::steady_clock::now();
                    lats.push_back(std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count());
                }
            }

            close(fd);
            total_ok.fetch_add(local_ok, std::memory_order_relaxed);
            total_hits.fetch_add(local_hits, std::memory_order_relaxed);
            total_errors.fetch_add(local_err, std::memory_order_relaxed);
        });
    }

    while (ready.load(std::memory_order_acquire) < NUM_CLIENTS)
    {
        std::this_thread::yield();
    }

    auto t_start = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);

    for (auto& th : threads) th.join();
    auto t_end = std::chrono::steady_clock::now();

    std::vector<uint64_t> all_lats;
    for (const auto& l : thread_latencies)
    {
        all_lats.insert(all_lats.end(), l.begin(), l.end());
    }
    std::sort(all_lats.begin(), all_lats.end());

    uint64_t p50 = all_lats.empty() ? 0 : all_lats[all_lats.size() * 50 / 100];
    uint64_t p99 = all_lats.empty() ? 0 : all_lats[all_lats.size() * 99 / 100];
    double elapsed = std::chrono::duration<double>(t_end - t_start).count();

    std::cout << "\n=== " << label << " ===\n";
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "Completed Ops    : " << total_ok.load() << " (Errors: " << total_errors.load() << ")\n";
    std::cout << "Verified GET Hits: " << total_hits.load() << "\n";
    std::cout << "Time Elapsed     : " << elapsed << " s\n";
    std::cout << "Throughput       : " << (total_ok.load() / elapsed) << " ops/sec\n";
    std::cout << "Batch RTT P50/P99: " << p50 << " us / " << p99 << " us\n";
}

int main()
{
    std::cout << "Running TCP RESP Network Benchmark (" << NUM_CLIENTS
              << " clients -> " << SERVER_IP << ":" << SERVER_PORT << ")...\n";

    // Phase 1: Single request per RTT (90% GET / 10% SET)
    run_network_phase("Phase 1: Non-Pipelined RESP (P=1, 90% GET / 10% SET)", 5000, 1);

    // Phase 2: 16 pipelined commands per batch (90% GET / 10% SET)
    run_network_phase("Phase 2: Pipelined RESP (P=16, 90% GET / 10% SET)", 40000, 16);

    return 0;
}