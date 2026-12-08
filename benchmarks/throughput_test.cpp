#include <iostream>
#include <vector>
#include <string>
#include <thread>
#include <chrono>
#include <atomic>
#include <algorithm>
#include <cstdint>
#include <iomanip>
#include "../include/storage/ShardedKVStore.hpp"

constexpr size_t NUM_THREADS = 8;
constexpr size_t NUM_SHARDS = 32;
constexpr size_t CAPACITY_PER_SHARD = 5000; // 160,000 total keys across 32 shards

constexpr size_t WRITE_OPS_PER_THREAD = 100000; // 800k total inserts -> heavy eviction
constexpr size_t MIXED_OPS_PER_THREAD = 200000; // 1.6M total ops (90% GET / 10% SET)
constexpr size_t WORKING_SET_SIZE = 50000;      // Fits inside cache -> ~100% hit rate

static void print_results(const std::string& label,
                          uint64_t total_ops,
                          double elapsed_sec,
                          std::vector<uint64_t>& latencies_ns,
                          uint64_t extra_hits = 0)
{
    std::sort(latencies_ns.begin(), latencies_ns.end());
    uint64_t p50 = latencies_ns.empty() ? 0 : latencies_ns[latencies_ns.size() * 50 / 100];
    uint64_t p99 = latencies_ns.empty() ? 0 : latencies_ns[latencies_ns.size() * 99 / 100];

    std::cout << "\n=== " << label << " ===\n";
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "Total Operations : " << total_ops << "\n";
    if (extra_hits > 0)
    {
        std::cout << "Verified GET Hits: " << extra_hits << "\n";
    }
    std::cout << "Time Elapsed     : " << elapsed_sec << " s\n";
    std::cout << "Throughput       : " << (total_ops / elapsed_sec) << " ops/sec\n";
    std::cout << "Latency P50 / P99: " << p50 << " ns / " << p99 << " ns\n";
}

// Phase 1: Insert 800k unique keys into a 160k-capacity store (tests allocation + eviction)
void run_write_eviction_benchmark()
{
    ShardedKVStore store(NUM_SHARDS, CAPACITY_PER_SHARD);
    const std::string payload = "benchmark_value_payload_0123456789";

    // Pre-generate keys outside the timed section
    std::vector<std::vector<std::string>> thread_keys(NUM_THREADS);
    for (size_t t = 0; t < NUM_THREADS; ++t)
    {
        thread_keys[t].reserve(WRITE_OPS_PER_THREAD);
        for (size_t i = 0; i < WRITE_OPS_PER_THREAD; ++i)
        {
            thread_keys[t].push_back("wkey_" + std::to_string(t) + "_" + std::to_string(i));
        }
    }

    std::vector<std::vector<uint64_t>> thread_latencies(NUM_THREADS);
    std::atomic<size_t> ready{0};
    std::atomic<bool> start{false};
    std::vector<std::thread> threads;

    for (size_t t = 0; t < NUM_THREADS; ++t)
    {
        threads.emplace_back([&, t]() {
            auto& lats = thread_latencies[t];
            lats.reserve(WRITE_OPS_PER_THREAD / 64 + 1);

            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire))
            {
                std::this_thread::yield();
            }

            const auto& keys = thread_keys[t];
            for (size_t i = 0; i < WRITE_OPS_PER_THREAD; ++i)
            {
                if ((i & 63) == 0) // Sample 1 in 64 ops for latency
                {
                    auto t0 = std::chrono::steady_clock::now();
                    store.set(keys[i], payload);
                    auto t1 = std::chrono::steady_clock::now();
                    lats.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
                }
                else
                {
                    store.set(keys[i], payload);
                }
            }
        });
    }

    // Wait until all threads are spawned and ready, then start the clock
    while (ready.load(std::memory_order_acquire) < NUM_THREADS)
    {
        std::this_thread::yield();
    }

    auto t_start = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);

    for (auto& th : threads) th.join();
    auto t_end = std::chrono::steady_clock::now();

    std::vector<uint64_t> all_latencies;
    for (const auto& lats : thread_latencies)
    {
        all_latencies.insert(all_latencies.end(), lats.begin(), lats.end());
    }

    double elapsed = std::chrono::duration<double>(t_end - t_start).count();
    print_results("Phase 1: Write + LRU Eviction (100% SET)",
                  NUM_THREADS * WRITE_OPS_PER_THREAD, elapsed, all_latencies);
}

// Phase 2: 90% GET / 10% SET on a pre-warmed working set (tests splice + shard concurrency)
void run_read_heavy_benchmark()
{
    ShardedKVStore store(NUM_SHARDS, CAPACITY_PER_SHARD);
    const std::string payload = "benchmark_value_payload_0123456789";

    // Pre-generate and warm up cache outside the timed section
    std::vector<std::string> keys;
    keys.reserve(WORKING_SET_SIZE);
    for (size_t i = 0; i < WORKING_SET_SIZE; ++i)
    {
        keys.push_back("rkey_" + std::to_string(i));
        store.set(keys.back(), payload);
    }

    std::vector<std::vector<uint64_t>> thread_latencies(NUM_THREADS);
    std::atomic<size_t> ready{0};
    std::atomic<bool> start{false};
    std::atomic<uint64_t> total_hits{0};
    std::atomic<uint64_t> byte_sink{0};
    std::vector<std::thread> threads;

    for (size_t t = 0; t < NUM_THREADS; ++t)
    {
        threads.emplace_back([&, t]() {
            auto& lats = thread_latencies[t];
            lats.reserve(MIXED_OPS_PER_THREAD / 64 + 1);

            // Fast thread-local xorshift64 RNG (zero overhead, deterministic per thread)
            uint64_t rng = 0x9e3779b97f4a7c15ULL ^ (t + 1);
            auto next_rand = [&rng]() {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                return rng;
            };

            uint64_t local_hits = 0;
            uint64_t local_bytes = 0;

            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire))
            {
                std::this_thread::yield();
            }

            for (size_t i = 0; i < MIXED_OPS_PER_THREAD; ++i)
            {
                uint64_t r = next_rand();
                const std::string& key = keys[r % WORKING_SET_SIZE];
                bool is_write = (r % 10 == 0); // 10% SET, 90% GET

                auto execute_op = [&]() {
                    if (is_write)
                    {
                        store.set(key, payload);
                    }
                    else
                    {
                        auto res = store.get(key);
                        if (res)
                        {
                            ++local_hits;
                            local_bytes += res->size();
                        }
                    }
                };

                if ((i & 63) == 0)
                {
                    auto t0 = std::chrono::steady_clock::now();
                    execute_op();
                    auto t1 = std::chrono::steady_clock::now();
                    lats.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
                }
                else
                {
                    execute_op();
                }
            }

            total_hits.fetch_add(local_hits, std::memory_order_relaxed);
            byte_sink.fetch_add(local_bytes, std::memory_order_relaxed);
        });
    }

    while (ready.load(std::memory_order_acquire) < NUM_THREADS)
    {
        std::this_thread::yield();
    }

    auto t_start = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);

    for (auto& th : threads) th.join();
    auto t_end = std::chrono::steady_clock::now();

    std::vector<uint64_t> all_latencies;
    for (const auto& lats : thread_latencies)
    {
        all_latencies.insert(all_latencies.end(), lats.begin(), lats.end());
    }

    // Prevent compiler from ever optimizing away local_bytes
    if (byte_sink.load() == 0) std::cerr << "Warning: 0 bytes read\n";

    double elapsed = std::chrono::duration<double>(t_end - t_start).count();
    print_results("Phase 2: Read-Heavy Cache Hits (90% GET / 10% SET)",
                  NUM_THREADS * MIXED_OPS_PER_THREAD, elapsed, all_latencies, total_hits.load());
}

int main()
{
    std::cout << "Running KV Store Benchmark (" << NUM_THREADS << " threads, "
              << NUM_SHARDS << " shards, " << CAPACITY_PER_SHARD << " keys/shard)...\n";

    run_write_eviction_benchmark();
    run_read_heavy_benchmark();

    return 0;
}