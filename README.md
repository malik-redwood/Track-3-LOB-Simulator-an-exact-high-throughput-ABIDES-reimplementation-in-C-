# Track 3 Market Simulator ABIDES reimplementation (C++20)

A C++20 re-implementation of an ABIDES-based limit-order-book market simulator that reproduces
the Python reference **bit for bit**. It matches every random draw, every timestamp and every
fill, and it runs **91x faster** than the Python baseline. I built it for
[Agenthon 2026](https://github.com/Agenthon-2026) Track 3 (Simulation), where most units are
scored by exact match against reference traces and the leaderboard ranks throughput.

```
71/71       public units pass the scoring gate
930/930     RNG checks vs. NumPy, compared as raw IEEE-754 bit patterns
7,115,390   latency values reproduced from 65 reference ledgers
13/13       oracle cases vs. the real ABIDES module
1.35x       leaderboard score gain across iterations (120,913 → 162,985), then three more releases
```

The engine ships as one static binary in a `FROM scratch` Docker image, with no Python, NumPy or
pyarrow at runtime.

## Why this is hard

Tier A units compare the output trace against the reference **positionally**. The row count must
be equal, and every fill's order id, price and size must match in order. A single drifted random
number desynchronises everything after it. That means the C++ engine has to reproduce, exactly:

- **NumPy's legacy `RandomState`** (MT19937), including how many 32-bit words each call consumes.
  `normal()` uses 4 words on odd calls, 0 on even calls, and 4 more per polar rejection, so draws
  must be pulled lazily in event order.
- **Python's numeric semantics.** Nanosecond timestamps (~1.6e18) are past 2^53, where a `double`
  can't represent every integer. The oracle switches between exact `int` and `float` arithmetic,
  and CPython compares the two exactly. `oracle.hpp` reproduces this behaviour with a small
  `PyNum` type.
- **Floating-point evaluation order.** Building with `-ffp-contract=off` is mandatory. Without it,
  the compiler fuses `loc + scale * gauss()` into an FMA, the result drifts by 1 ULP, and that can
  flip an `int(round(x))`.

More detail is in [docs/ENGINEERING-NOTES.md](docs/ENGINEERING-NOTES.md).

## Architecture

```
scenario.json ─▶ Kernel ──────────────▶ Agents ─────────────▶ ExchangeAgent ─▶ OrderBook
                 event queue ordered     NoiseTrader            price-time priority,
                 by (deliver_at,         MarketMaker            vector FIFO per level
                 sender, recipient,      ValueTrader ◀── Oracle (mean-reverting,
                 message_id)             MomentumTrader          megashocks, jumps)
                     │
                     ▼
              Trace builder (k-way merge) ─▶ Parquet writer (4 threads) ─▶ trace.parquet
                                                                          message_trace.parquet
                                           SHA-256 (SHA-NI / portable) ─▶ events.json
```

| Component | File | Notes |
|---|---|---|
| Entry point | `simulate.cpp` | `simulate` (one scenario) and `simulate-batch` |
| Event kernel | `kernel.hpp`, `kernel.cpp` | 4-ary heap, plain-data entries, in-place requeue |
| Messages | `messages.hpp` | pooled, non-atomic reference counts |
| Order book | `order_book.hpp` | running volume totals, no per-order allocation |
| Agents | `agent.hpp`, `agents.hpp`, `exchange_agent.hpp` | the four trader types plus the exchange |
| RNG | `numpy_legacy_rng.hpp` | header-only NumPy `RandomState` |
| Oracle | `oracle.hpp` | sparse mean-reverting oracle, Python numeric semantics |
| Trace | `trace.hpp` | k-way merge, with a verbatim reference path as fallback |
| Output | `parquet.hpp`, `par.hpp`, `sha256.hpp` | dependency-free Parquet writer with dictionary encoding, a deterministic thread pool, hardware SHA-256 |
| Input | `json.hpp`, `scenario.hpp` | minimal JSON reader that keeps nanosecond integers exact |

## Performance history

Six versions, each measured against the last. Every version kept its decoded output identical to
the one before (v4 changed the file encoding only).

| Version | Change | Gain |
|---|---|---|
| v1 | Bit-exact C++ rewrite | 91x the Python baseline |
| v2 | Output pipeline: skip unread ledgers, flat arrays, `memcpy` Parquet | 1.45x |
| v3 | Hardware SHA-256 via CPUID, `_Exit` instead of teardown | 1.09x |
| v4 | k-way merge trace, 4 deterministic threads, dictionary encoding | 1.44x, 61% smaller files |
| v5 | Pooled messages, allocation-free order book | core ~20% faster |
| v6 | 4-ary heap, requeue in place | 14–32% fewer instructions |

Measurements and verification for each version are in [CHANGELOG.md](CHANGELOG.md).

## How correctness was protected

Speed only counted if the output stayed exactly the same, so every optimization was gated on:

- **Byte-identical output** across all 184 Parquet files from the 71 public units, compared by
  SHA-256 against the previous version
- **Differential tests**, for example 4.5M random queue operations compared against
  `std::priority_queue`, and 4,000 randomized trace-merge cases
- **AddressSanitizer and UndefinedBehaviorSanitizer** builds that poison recycled memory and
  re-check invariants on every event
- **Deterministic threading.** Each task writes a pre-assigned region, so repeat runs are
  byte-identical.
- **Fallback paths.** Fast paths check their own assumptions and fall back to the reference
  implementation if a check fails.

## Build

Requires a C++20 compiler (GCC 11+ or Clang 14+). There are no third-party dependencies.

```bash
# Native build
g++ -std=c++20 -O2 -ffp-contract=off -pthread -o simulate simulate.cpp kernel.cpp

# Static Linux binary for the container
g++ -std=c++20 -O2 -s -ffp-contract=off -static -pthread -o simulate_linux simulate.cpp kernel.cpp
docker build --platform=linux/amd64 -t track3-sim:latest .
```

**Never drop `-ffp-contract=off`.** A different compiler or libc can also change the last bit of
`exp`/`log`, so re-validate after changing toolchains.

## Run

The subcommand is the first argument, which is how the container receives it. A lone `--config`
implies `simulate`.

```bash
./simulate simulate       --config scenario.json --out out/trace.parquet [--seed N]
./simulate simulate-batch --batch-dir scenarios/ --out-dir out/

# in the container
docker run --rm -v "$PWD/in:/input:ro" -v "$PWD/out:/output" track3-sim:latest \
    simulate --config /input/scenario.json --out /output/trace.parquet
```

Each run writes `trace.parquet`, `message_trace.parquet` (when the unit's scorer needs it) and
`events.json` (throughput, peak memory and `trace_sha256`) next to the output path. Batch mode
also writes `batch_events.json`.

## Test

Self-contained, needing only NumPy:

```bash
g++ -std=c++20 -O2 -ffp-contract=off -o test_rng test_rng.cpp
python check_rng.py ./test_rng          # 930/930 bit-exact vs. NumPy
python gen_fixtures.py > fixtures.json  # regenerate the ground truth
```

`fixtures.json` was generated on Linux/glibc, the platform the reference traces came from. On
macOS or Windows, regenerate it locally first, because the platform math library can differ by 1
ULP.

The full validation needs the organizers' `track3-simulation-public` kit, which has the units,
reference traces and scorer:

| Tool | What it checks |
|---|---|
| `verify_units_cpp.py` | C++ RNG chain vs. 65 reference ledgers (7.1M values) |
| `check_oracle.py` | C++ oracle vs. the real patched ABIDES module |
| `check_trace.py`, `check_bootstrap.py` | `t3-s001` trace and ledger, row by row |
| `sweep.py`, `emit_unit.py` | every unit run and graded by the real scorer |
| `validate_image.sh` | Docker image under the platform's sandbox limits, timed the organizers' way |
| `bench_roster.py`, `bench.cpp` | throughput and the ranking statistic |
| `preflight.py` | static checks on the submission binary |

## Repository layout

```
.
├── *.hpp / *.cpp        engine (header-mostly; simulate.cpp + kernel.cpp are the translation units)
├── test_*.cpp           RNG, Parquet and bootstrap test drivers
├── run_unit.cpp         debug runner that prints a trace or ledger as text
├── bench.cpp            simulation-loop benchmark
├── *.py                 validation and benchmarking against NumPy, ABIDES and the scorer
├── build.sh             build + RNG validation
├── validate_image.sh    end-to-end Docker validation
├── Dockerfile           FROM scratch + one static binary
├── docs/ENGINEERING-NOTES.md
└── CHANGELOG.md
```

## Acknowledgements

The simulation semantics follow the competition's pinned fork of
[ABIDES](https://github.com/jpmorganchase/abides-jpmc-public) (J.P. Morgan AI Research). This is
an independent re-implementation and contains no ABIDES source.

## Acknowledgments

- **ABIDES** by J.P. Morgan Chase (BSD-3-Clause). The organizers' pinned fork (commit `f9cbe51`) is the reference this engine reproduces.
- **Agenthon 2026** organizers, for the Track 3 task, the public units, and the `qfbench2` toolkit.
- Public scenario data is distributed by the organizers under CC-BY-4.0.
