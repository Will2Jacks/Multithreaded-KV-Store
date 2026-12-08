# High-Performance In-Memory Key-Value Store

A concurrent, low-latency in-memory key-value store written from scratch in modern C++17. Built directly on Linux systems primitives, the server combines an event-driven `epoll` network layer, a binary-safe Redis Serialization Protocol (RESP) parser with command pipelining, a sharded lock-striped storage engine, and a custom slab memory allocator.

## Core Architecture

- **Event-Driven Networking (`epoll`):** Uses Linux `epoll` with `EPOLLONESHOT` and drained non-blocking `accept()` loops to handle concurrent TCP connections without thread-per-connection overhead.
- **Lock-Free Network I/O:** Stores per-connection buffers inside `std::shared_ptr<ClientContext>`. Worker threads acquire the context pointer under a brief map lookup and release the global mutex before executing `read()`, parsing, and `send()` syscalls.
- **Command Pipelining & Binary-Safe RESP:** Implements a zero-allocation `std::from_chars` RESP array parser (with inline text fallback for `nc`/`telnet`), drains socket reads until `EAGAIN`, processes batched commands in O(N) time via a buffer offset, and flushes replies together with `MSG_NOSIGNAL`.
- **Graceful Shutdown (`signalfd` + RAII):** Blocks `SIGINT`/`SIGTERM` via `sigprocmask` before spawning worker threads and handles termination synchronously through `signalfd`. Scoping the `ThreadPool` with RAII guarantees all in-flight tasks finish and worker threads join before active client sockets and control descriptors are closed.
- **Active & Lazy TTL Expiration (`timerfd`):** Combines lazy expiration on reads with periodic background cleanup triggered via a non-blocking `timerfd` registered in the `epoll` loop.
- **Custom Thread Pool:** Dispatches socket events and background cleanup jobs to a producer-consumer `ThreadPool` backed by `std::condition_variable`, avoiding busy-waiting.
- **Sharded Storage Engine:** Partitions the keyspace across 32 independent cache-line-aligned shards protected by C++17 `std::shared_mutex` (Reader-Writer locks) to eliminate global lock contention and false sharing.
- **O(1) LRU Eviction & Custom Slab Allocator:** Enforces memory bounds with zero-allocation `splice()` LRU updates on top of a pre-allocated slab memory pool managed via a free-list, avoiding `malloc`/`free` fragmentation on the hot path.

## Supported Commands

Compatible with `redis-cli`, `redis-benchmark`, and plain TCP clients (`nc`, `telnet`). Commands are case-insensitive.

| Command | Syntax | Response |
| :--- | :--- | :--- |
| **PING** | `PING [message]` | `+PONG` or echoed bulk string |
| **SET** | `SET key value` | `+OK` |
| **SETEX** | `SETEX key seconds value` | `+OK` |
| **GET** | `GET key` | Bulk string (`$len\r\nvalue\r\n`) or nil (`$-1\r\n`) |
| **DEL** | `DEL key [key ...]` | Integer count of deleted keys (`:N\r\n`) |

## Project Directory Structure

```text
kv-store/
├── benchmarks/
│   ├── network_test.cpp
│   └── throughput_test.cpp
├── include/
│   ├── network/
│   │   ├── ClientContext.hpp
│   │   └── SocketUtils.hpp
│   ├── server/
│   │   ├── ClientHandler.hpp
│   │   └── ThreadPool.hpp
│   ├── storage/
│   │   └── ShardedKVStore.hpp
│   └── utils/
│       └── SlabAllocator.hpp
├── src/
│   ├── main.cpp
│   ├── network/
│   │   └── SocketUtils.cpp
│   └── server/
│       └── ClientHandler.cpp
├── tests/
│   ├── test_network.cpp
│   └── test_storage.cpp
└── scripts/
    └── build.sh
```

## Build Instructions

Compile the optimized server binary from the project root:

```bash
g++ -std=c++17 -O3 -march=native src/main.cpp src/server/ClientHandler.cpp src/network/SocketUtils.cpp -pthread -o kv_server
```

## Running the Server

Start the server on default port `8080`:

```bash
./kv_server
```

### Interacting with `redis-cli`

```bash
redis-cli -p 8080 PING
redis-cli -p 8080 SET greeting "hello world"
redis-cli -p 8080 GET greeting
redis-cli -p 8080 SETEX session_token 10 secret_val
redis-cli -p 8080 DEL greeting session_token
```

### Interacting with `nc` (Inline Fallback)

```bash
printf "SET mykey 123\r\nGET mykey\r\n" | nc 127.0.0.1 8080
```

Stop the server cleanly at any time with `Ctrl+C` (`SIGINT`) or `SIGTERM`.

## Testing Suite

Compile and run the unit and integration tests:

```bash
# Storage Engine & Slab Allocator Tests
g++ -std=c++17 tests/test_storage.cpp -pthread -o test_storage && ./test_storage

# Network Layer Tests
g++ -std=c++17 tests/test_network.cpp src/network/SocketUtils.cpp -o test_network && ./test_network
```

## Performance Benchmarks

Compiled with `-std=c++17 -O3 -march=native` and executed locally on loopback (`127.0.0.1:8080`) with zero errors across all runs.

| Benchmark Suite | Workload Configuration | Throughput | Latency (P50 / P99) |
| :--- | :--- | :--- | :--- |
| **Storage Engine** (`throughput_test.cpp`) | 8 threads, 90% GET / 10% SET | **4.71M ops/sec** | 651 ns P50 |
| **Storage Engine** (`throughput_test.cpp`) | 8 threads, 100% SET with LRU eviction | **3.12M ops/sec** | — |
| **TCP RESP Network** (`network_test.cpp`) | 16 clients, P=1 (non-pipelined), 90/10 R/W | **122,746 ops/sec** | 88 us / 456 us |
| **TCP RESP Network** (`network_test.cpp`) | 16 clients, P=16 (pipelined), 90/10 R/W | **1.66M ops/sec** | 121 us / 480 us |

### Running the Benchmarks

```bash
# In-process storage engine benchmark
g++ -std=c++17 -O3 -march=native benchmarks/throughput_test.cpp -pthread -o throughput_test
./throughput_test

# End-to-end TCP RESP benchmark (with ./kv_server running)
g++ -std=c++17 -O3 benchmarks/network_test.cpp -pthread -o network_test
./network_test

# Standard redis-benchmark (with ./kv_server running)
redis-benchmark -p 8080 -c 50 -n 100000 -t ping,set,get
redis-benchmark -p 8080 -c 50 -n 500000 -P 16 -t ping,set,get
```