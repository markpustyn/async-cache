# Async Cache

A concurrent fetch-on-miss cache simulator in C11 and POSIX threads. Workers replay GET, PUT, and SHUTDOWN requests against a variable-size memory pool. Same-key misses share an in-flight fetch, while a configurable limit bounds backing-store concurrency. The simulator supports first-fit/best-fit allocation and FIFO/Clock eviction. It models object sizes and backing latency rather than storing and returning application values.

## What I built vs. provided scaffold

I designed and implemented the synchronization state and concurrency protocol in `cache.c`. This keeps hits moving during backing I/O, combines overlapping same-key misses into one fetch, and limits active fetches to the configured bound `K`. Mutexes, condition variables, and reference-counted flight records coordinate request completion and wake waiting callers on fetch failure or shutdown. The implementation also covers cache lifecycle and GET/PUT coordination.

The allocator in `pool.c`, hash index and policy list in `index.c`, and FIFO/Clock victim-selection helpers in `cache.c` were supplied complete. The coursework scaffold also provides `main.c`, `trace.c`, `backing.c`, the header, Makefile, traces, test harness, and the marked event-output and insertion helpers. My contribution is the concurrency layer that coordinates these components.

## Build and run

Use Linux or Ubuntu under WSL with GCC and GNU Make. Valgrind is needed for the diagnostic commands below. Ubuntu dependencies: `sudo apt-get install build-essential valgrind`.

From the repository root:

```sh
make
./cachelab 1024 test_tr/stampede.trace 4 -f 2 -a first -e clock --barrier-start
make test-helgrind
make test-valgrind
make clean
```

The example selects a 1,024-byte pool, four clients, a two-fetch limit, first-fit allocation, and Clock eviction. Builds use `-std=c11 -Wall -Wextra -Werror -g -O2 -pthread`. Native Windows and macOS builds have not been verified.

## Architecture

```text
trace parser -> dispatcher -> pthread workers
                              |
                     ordered first lock entry
                              |
               cache mutex: index + pool + flights
                    | hit     | existing flight: wait
                    |         | new flight: acquire fetch slot
                    |         v
                    |    unlock -> backing_fetch() -> relock
                    |         |
                    +--- completion / broadcast / release
```

- Metadata and statistics share a mutex. Slow `backing_fetch()` calls run outside it, allowing hits during misses.
- A flight is registered before waiting for a fetch slot. Same-key requests coalesce even while the leader is throttled. References keep its condition variable alive until the leader and waiters release it.
- GET/PUT first enter the lock in request sequence order; completion remains concurrent. PUT waits for an existing same-key flight before replacing an entry.
- Shutdown wakes admission, throttle, and per-key waiters. Returning fetches recheck the shutdown flag before inserting. The driver joins workers before destroying the cache; backing calls are not cancelled.

## Verification

Verified on December 7, 2026, on Ubuntu under WSL using the supplied targets:

```text
All P3 cache concurrency checks passed (standard mode).
All P3 cache concurrency checks passed (stress mode).
```

Standard mode executes 29 traces; stress mode executes 191. Checks cover policies, stampede coalescing, fetch limits, hits during slow fetches, failed/oversized fetches, shutdown liveness, and jittered runs with 2/4/8 clients and fetch limits of 1/2/4.

Actual final line from the stampede command above (scheduling may vary):

```text
STATS hits=1 coalesced_hits=3 misses=2 fetches=2 fetch_fails=0 peak_fetches=1/2 evictions=0 rejects=0 final_occupancy=300/1024
```

Both Helgrind runs reported `ERROR SUMMARY: 0 errors from 0 contexts` (with library suppressions). Both Memcheck runs reported zero errors and `in use at exit: 0 bytes in 0 blocks`. These finite tests do not prove correctness for every interleaving. WSL emitted a filesystem clock-skew warning; compilation and all test targets completed successfully.

The portfolio case study is maintained separately from this source repository.
