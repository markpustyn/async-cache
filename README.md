# Async Cache | Concurrent Fetch-on-Miss Cache

A concurrent cache simulator written in C11 using POSIX threads. It processes GET, PUT, and SHUTDOWN requests against a finite memory pool while allowing cache hits to continue during slow backing-store operations. Concurrent misses for the same key share a single fetch, and a configurable concurrency limit controls how many fetches can run simultaneously. The simulator supports first-fit and best-fit memory allocation and FIFO and Clock eviction policies. It was developed as part of my Operating Systems coursework at California State University, Sacramento.

## What I Built vs. Provided Scaffold

**My implementation:** I implemented the synchronization state and concurrency protocol in `cache.c`, including:

- Mutex and condition variable coordination across worker threads.
- Per-key in-flight records to prevent duplicate concurrent fetches.
- Fetch throttling to enforce the configured concurrency limit.
- GET and PUT coordination, failure handling, and graceful shutdown.
- Releasing the cache mutex during backing-store I/O so unrelated requests can continue.

**Provided coursework scaffold:** The trace driver (`main.c`, `trace.c`), backing simulator (`backing.c`), memory allocator (`pool.c`), hash index and policy list (`index.c`), FIFO and Clock victim-selection helpers, marked output and insertion helpers, Makefile, and test suite were provided. My contribution was the concurrency layer that coordinates these components.

## Build and Run

The project was tested on Ubuntu under WSL. Install the required tools:

```bash
sudo apt-get update
sudo apt-get install -y git build-essential python3 valgrind
```

Clone and build the repository:

```bash
git clone https://github.com/markpustyn/async-cache.git
cd async-cache
make
```

Run the cache simulator:

```bash
./cachelab 1024 test_tr/stampede.trace 4 -f 2 -a first -e clock --barrier-start
```

This runs four clients with a 1,024-byte memory pool, a maximum of two concurrent fetches, first-fit allocation, and Clock eviction.

## Testing and Verification

Run the supplied standard and stress tests, followed by thread and memory diagnostics:

```bash
make test
make test-stress
make test-helgrind
make test-valgrind
```

Recorded results on Ubuntu under WSL, December 7, 2026:

```text
All P3 cache concurrency checks passed (standard mode).
All P3 cache concurrency checks passed (stress mode).
```

| Verification | Result |
| --- | --- |
| Standard tests | 29 trace executions passed |
| Stress tests | 191 trace executions passed |
| Helgrind | 0 reported errors in both runs (library suppressions applied) |
| Valgrind Memcheck | 0 reported errors and 0 bytes in use at exit in both runs |

Sample output from the stampede trace:

```text
STATS hits=1 coalesced_hits=3 misses=2 fetches=2 fetch_fails=0 peak_fetches=1/2 evictions=0 rejects=0 final_occupancy=300/1024
```

Three requests shared existing in-flight fetches, resulting in only two backing-store fetches. Results may vary with thread scheduling. These tests verify the exercised schedules, not every possible interleaving.

## Known Limitations

The cache uses a single mutex for shared metadata, so allocation and eviction remain serialized. Shutdown wakes waiting workers but does not cancel active backing-store calls. Future improvements include more targeted concurrency tests, lock contention measurements, and fetch timeouts.
