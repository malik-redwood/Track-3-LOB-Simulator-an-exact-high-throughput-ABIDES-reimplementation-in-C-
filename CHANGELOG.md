# Changelog

Each version was measured against the one before it on all 71 public units. Every version was
also checked for output equivalence before it shipped: v2, v3, v5 and v6 write **byte-identical**
Parquet files to their predecessor. v4 changes the file encoding but keeps every decoded value,
the row order and the schema identical. Timings come from a shared 2-CPU test machine and drift
a few percent between runs. The Development scores are the leaderboard's real numbers.

| Version | Focus | Speed-up vs. previous | Development score |
|---|---|---|---|
| v1 | Bit-exact C++ re-implementation | 91x the Python baseline | **120,913** |
| v2 | Output pipeline | 1.45x | — |
| v3 | Hardware SHA-256, no teardown | 1.09x | **162,985** |
| v4 | Trace merge, 4 threads, dictionary-encoded Parquet | 1.44x program time | ~178,000 (projected) |
| v5 | Allocation-free simulation core | core ~20% faster, whole process 7–9% | — |
| v6 | 4-ary event heap | 14–32% fewer instructions, whole process 5–10% | — |

---

## v6: a faster event queue

Files: `kernel.hpp`, `kernel.cpp`, `messages.hpp`.

1. **4-ary heap instead of a binary heap.** The queue holds up to a few hundred pending events. A
   4-ary heap is half as deep, and entries move through a "hole" instead of being swapped.
2. **Plain-data queue entries.** An entry no longer contains a smart pointer, so the heap moves it
   as raw bytes. Each entry owns one reference to its message, taken from the sender's handle and
   handed back when the event is delivered or the queue is destroyed.
3. **Requeue in place.** When the next event's recipient is still busy, v5 popped the entry and
   pushed it back with a later time, which took two heap passes. v6 changes the top entry's time
   and re-files it in one pass. On some units most events take this path
   (`t3-mr-deep-book-state-size`: 711k of 981k).

**Why delivery order can't change.** The kernel orders events by
`(deliver_at, sender_id, recipient_id, message_id)`. Two entries could only be equal if the same
message object were sent twice to the same recipient for the same instant, and the code never
does that. With no equal entries, every correct priority queue produces the same sequence.

| Unit | v5 instructions | v6 instructions | |
|---|---|---|---|
| `t3-gb-mega-throughput` | 1.768 G | 1.516 G | 14% fewer |
| `t3-gb-pop-horizon-scale` | 1.095 G | 0.937 G | 14% fewer |
| `t3-mr-deep-book-state-size` | 0.709 G | 0.485 G | 32% fewer |
| `t3-mr-cancel-replace-churn` | 0.433 G | 0.335 G | 23% fewer |

**Verified by:**
- a randomized test of 4.5 million push/pop/requeue operations, comparing v6's queue against
  `std::priority_queue`: identical sequences, and every message reference returned to the pool
- all 184 Parquet files byte-identical to v5 and v4
- an ASan + UBSan build that overwrites every recycled message with garbage and aborts if the queue
  ever returns an entry out of order: all 71 units clean

## v5: fewer memory allocations in the simulation core

| File | Before | After |
|---|---|---|
| `messages.hpp` | every message a `std::shared_ptr`: one `malloc`/`free` each, plus atomic reference counting because the binary links threads | a recycled pool with a plain, non-atomic counter. Same ids, same contents, same sharing rules |
| `kernel.hpp/.cpp` | `std::priority_queue`, top entry copied on every event | the same `push_heap`/`pop_heap` calls and comparator, top entry moved |
| `order_book.hpp` | a `std::deque` per price level, level volume re-summed on every quote, a temporary vector per limit order | a vector-based FIFO with recycled buffers, a running integer volume total, and the average fill price accumulated with the same floating-point operations in the same order |
| `agent.hpp` | open orders in a `std::map` plus a separate insertion-order list | two parallel vectors in insertion order (Python dict order) |

**Measured:** callgrind instructions down 25% on `t3-gb-mega-throughput` and 22% on
`t3-mr-cancel-replace-churn`, and `malloc`/`free` dropped out of the profile. Simulation time on
the 8 largest units went from 1.86 s to 1.49 s.

**Verified by:** all 184 Parquet files byte-identical to v4, and an ASan + UBSan build that
poisons recycled messages and re-sums every price level against the running total.

## v4: faster trace building, 4 threads, smaller files

Program time on all 71 units: 13.97 s → 9.72 s (1.44x). Largest unit: 3.20 s → 1.70 s.

1. **Trace built without re-sorting (`trace.hpp`).** Order events are built with a k-way merge of
   the agents' logs, which are already in time order, instead of a stable sort of everything.
   Each fast path checks its ordering assumption as it runs. If a check fails, the function returns
   the exact v3 result, whose code is kept verbatim. A randomized test of 4,000 cases, 2,514 of
   them with deliberately unsorted logs, showed 0 differences.
2. **Up to 4 threads for output (`par.hpp`).** The ledger and the trace are built at the same
   time, and each file's columns are encoded in parallel. Every task writes only its own
   pre-assigned region and the bytes are assembled in a fixed order, so the output never depends
   on thread timing (5 repeat runs, identical).
3. **Dictionary encoding (`parquet.hpp`).** Low-cardinality columns are written the way pyarrow
   writes them: a PLAIN dictionary page followed by RLE/bit-packed indices. A column is only
   dictionary-encoded if that makes it smaller. **Output is 61% smaller** (760 → 295 MiB across
   all units).

**Verified by:** byte-identical output for changes 1 and 2. For change 3, all 184 files decode
with DuckDB to identical values, row order, schema and pandas metadata, and the encoder was fuzzed
with 80 random files covering edge cases (0–200,000 rows, 65,535/65,536/65,537 distinct values,
null columns).

## v3: hardware SHA-256 and no teardown

1.09x vs. v2 (`t3-gb-horizon-240s`: 1.43 s → 0.87 s).

1. **Hardware SHA-256 (`sha256.hpp`).** Uses the x86-64 SHA instructions when CPUID reports them
   (5.2x faster: 1,243 vs. 241 MB/s), and falls back to portable code otherwise, including under
   sandboxes that hide the feature. Both paths produce identical digests. Compiler intrinsics
   only, so there are no new dependencies.
2. **No teardown at exit.** After every output file is written and closed, the single-scenario
   path flushes stdio and calls `std::_Exit(0)`. The OS frees memory at once instead of running
   millions of destructors.

**Verified by:** FIPS 180-2 known-answer tests on both paths with five chunkings, 114 random
inputs from 0 B to 3 MB, and all output identical to v2 on both the hardware and portable paths.

## v2: a faster output pipeline

1.45x vs. v1 (`t3-gb-mega-throughput`: 7.59 s → 1.91 s).

1. **No message ledger where the scorer doesn't read one.** The simulator reads the unit's
   `card.toml` and skips the ledger only when the scorer's own rule says it isn't required. A
   missing or unreadable card, or any doubt, means the ledger is written. Checked against the
   scorer's own function on all 65 real cards and nine edge cases.
2. **Kernel:** each queued message carries its ledger row, so delivery order is recorded directly
   instead of through a `std::map` with millions of entries.
3. **Trace building:** agents' logs are read in place, and `std::map` lookups are replaced with a
   flat array and a hash map.
4. **Parquet writer:** the same bytes, produced with string pointers instead of per-row
   `std::string`s, moved columns, and buffers sized once and filled with `memcpy`.
5. **`trace_sha256`** is computed while writing, instead of reading the file back.

## v1: a bit-exact C++ re-implementation

A C++20 rewrite of the Python reference simulator: the kernel event loop, the order book, the
exchange, four trading agents, the mean-reverting oracle, NumPy's legacy `RandomState`, the trace
and ledger builders, and a Parquet writer. It ships as a single static binary in a `FROM scratch`
image.

- 71/71 public units pass the gate, with Parquet written entirely from C++
- 930/930 RNG checks against NumPy, compared as raw bit patterns
- 65/65 units reproduce the shipped reference ledgers (7,115,390 latency values)
- 13/13 oracle cases against the real ABIDES oracle module
- 1,290,215 events/sec mean, **91x** the Python baseline: the whole roster simulates in 6.5 s
  instead of 582 s

See [docs/ENGINEERING-NOTES.md](docs/ENGINEERING-NOTES.md) for how exactness was achieved.
