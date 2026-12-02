# Track 3 LOB Simulator: an exact, high-throughput ABIDES reimplementation in C++

A C++ reimplementation of the [ABIDES](https://github.com/jpmorganchase/abides-jpmc-public) agent-based limit order book simulator, built for **Agenthon 2026, Track 3 (Simulation)**. It reproduces the organizers' reference traces exactly and runs about **48× faster** than the reference Python baseline.

| | |
|---|---|
| Throughput vs. organizers' ABIDES baseline | **~48×** (13,793 → 668,167 events/sec, geometric mean over 65 public scenarios) |
| Best Development leaderboard score | **181,513 events/sec** (v6), up from 120,913 (v1) |
| Correctness | **71 / 71** public units admissible under the official scorer |
| Output equivalence across optimizations | **184 / 184** output files byte-identical version to version |
| Image | `FROM scratch` + one static binary, under 1 MB compressed |

> The 48× figure compares the organizers' recorded baseline runs with v6's own `events.json` on a different machine. v6's timer also covers writing the output files, while the baseline's covers only its simulation loop. See [Benchmarking](#benchmarking) for a same-machine comparison.

---

## Contents

- [What Track 3 asks for](#what-track-3-asks-for)
- [Architecture](#architecture)
- [Optimization history](#optimization-history)
- [Verification](#verification)
- [Building and running](#building-and-running)
- [Benchmarking](#benchmarking)
- [Submitting](#submitting)
- [Repository layout](#repository-layout)
- [Acknowledgments](#acknowledgments)

---

## What Track 3 asks for

The task is to build a faster market simulator that still behaves exactly like the reference exchange. A submission is a Docker image that the organizers run on each test unit:

```bash
<image> simulate       --config /input/scenario.json --out /output/trace.parquet
<image> simulate-batch --batch-dir /input/scenarios   --out-dir /output
```

Each run must write:

| File | Contents |
|---|---|
| `trace.parquet` | Every exchange event: `t_ns, agent_id, msg_type, side, price, size, order_id` |
| `message_trace.parquet` | The kernel's message ledger (required unless the unit's card says otherwise) |
| `events.json` | Event count, wall-clock time, events/sec, SHA-256 of the trace, peak memory |

A submission is ranked only if **every** unit passes the admissibility gates. Tier A families (matching-engine semantics, latency profiles, throughput, exchange protocol, reactive agents) require an exact match: the same rows, the same fills in the same order, Kendall-τ ≥ 0.999, and ±1 µs on timestamps. Tier B families are checked statistically. Among admissible submissions, the mean events/sec across units decides the ranking.

The runtime sandbox has a read-only root filesystem, runs as uid 65534, has no network, and allows 4 CPUs and 16 GB per unit.

---

## Architecture

```mermaid
flowchart TB
    IN["/input<br/>scenario.json · card.toml · batch.json"] --> LOAD["Load & set up<br/>parse scenario · ledger required?"]
    LOAD --> SEED["Create agents<br/>sub-seeds drawn in reference order"]
    SEED --> CORE

    subgraph CORE["Simulation core: single thread, strict event order"]
        Q["Event queue<br/>4-ary heap · (deliver_at, sender, recipient, message_id)"] --> K["Kernel loop<br/>deliver or requeue if agent busy"]
        K --> A["Agents & exchange<br/>Noise · MarketMaker · Value · Momentum · order book"]
        A -- "new messages + latency" --> Q
        A --> LOG["Event logs · message ledger"]
    end

    CORE --> BUILD["Build outputs<br/>k-way merge of agent logs · ledger by delivery order"]
    BUILD --> WRITE["Write Parquet<br/>up to 4 threads · dictionary encoding · SHA-256 (SHA-NI)"]
    WRITE --> OUT["/output<br/>trace.parquet · message_trace.parquet · events.json"]
    WRITE --> EXIT["_Exit(0)<br/>no teardown"]
```

### Exactness

The trace is a deterministic function of the random draws, so the engine reproduces the reference down to the bit:

- **NumPy's legacy `RandomState` (MT19937)**, reimplemented bit for bit, including how many 32-bit words each draw consumes. A normal draw uses 4 words on odd calls and 0 on even calls, and rejected draws use more.
- **Kernel ordering** `(deliver_at, sender_id, recipient_id, message_id)`. Message IDs come from a global counter assigned at construction. A message for a busy agent is requeued. The agent clock advances after a wakeup but before a message is handled.
- **The oracle follows Python's numeric rules.** Nanosecond timestamps (~1.6e18) exceed 2^53, so the code mixes exact integer and float arithmetic exactly as CPython does.
- **Compiled with `-ffp-contract=off`.** Fused multiply-adds shift the last bit of `normal`/`uniform` draws, and that flips `int(round(x))` at boundaries.

### No external dependencies

Only the C++ standard library and glibc. The JSON reader, Parquet writer, SHA-256 and RNG are all hand-written, because importing Python's data stack alone would cost about 500 ms per container start.

---

## Optimization history

Every version keeps the previous version's outputs **byte-identical**. The one exception is v4's re-encoding, which keeps them value-identical. Scores are from the Development leaderboard (mean events/sec over 71 units, including container start-up).

| Version | Change | Why | Dev score |
|---|---|---|---|
| **v1** | C++ engine with the reference semantics; packaging fixes (image label, digest pinning, `COPY --chmod=0755`) | Get admitted: the first uploads scored −1e9 | 120,913 |
| **v2** | Skip the ledger where `card.toml` says the scorer does not read it; each queued message carries its ledger row (no `std::map` join); trace built from logs in place; leaner Parquet writer; hash while writing | Output work outweighed the simulation on large units | (shipped with v3) |
| **v3** | SHA-256 on SHA-NI instructions (5.2× faster, CPUID fallback); `std::_Exit` after the files are flushed | Hashing and teardown were measurable costs | 162,985 (+35%) |
| **v4** | k-way merge instead of a full sort; output built and encoded on up to 4 threads into fixed slots (deterministic); Parquet dictionary encoding (output −61%) | Use the 4-CPU quota; less data to write | 173,986 (+6.7%) |
| **v5** | Pooled messages with non-atomic intrusive ref counts; move-out heap; recycled order-book level buffers and running totals; flat vectors for open orders | `malloc`/`free` took ~15% of core instructions and atomic ref counts ~6% | 168,866 (noise) |
| **v6** | 4-ary heap of plain-data entries; busy-recipient requeue done in place (one sift instead of two) | Re-sorting the queue took ~30% of core instructions; up to 72% of events are requeues | **181,513** |

v5's lower score is run-to-run variation on the leaderboard. Its output is byte-identical to v4, and the two time the same in local container tests.

Simulation-core instruction counts (Callgrind), v5 → v6:

| Unit | v5 | v6 | Change |
|---|---|---|---|
| `t3-gb-mega-throughput` | 1.768 G | 1.516 G | −14% |
| `t3-gb-pop-horizon-scale` | 1.095 G | 0.937 G | −14% |
| `t3-mr-cancel-replace-churn` | 0.433 G | 0.335 G | −23% |
| `t3-mr-deep-book-state-size` | 0.709 G | 0.485 G | −32% |

### Next step (built, not submitted)

**v7** tunes how memory is obtained. It sets `mallopt` to keep and reuse freed memory, reserves heap address space up front, and requests transparent huge pages with `madvise(MADV_HUGEPAGE)`. Page faults on the largest unit fell from about 107,000 to 556, and process time across all 71 units fell 18%. Its outputs are byte-identical to v6. It was finished after Development closed, so v6 went to the Final.

---

## Verification

| Check | Scope |
|---|---|
| RNG vs. NumPy, bit for bit | 930 / 930 cases |
| Message latencies vs. shipped reference ledgers | 65 units, 7,115,390 values |
| Oracle vs. the real patched ABIDES module | 13 / 13 cases |
| Official scorer (pyarrow), all public units | 71 / 71 admissible |
| Output fingerprints vs. previous version | 184 / 184 Parquet files identical |
| Repeat-run determinism | Identical on every version |
| Ledger-skip rule vs. scorer's own function | 65 cards + 9 edge cases, 0 mismatches |
| SHA-256 (both paths) | FIPS known-answer tests + 114 random inputs |
| Trace merge vs. reference method | 4,000 random cases (2,514 deliberately unsorted), 0 differences |
| Parquet dictionary encoder | 80 fuzzed files, 156 dictionary columns |
| Event queue vs. `std::priority_queue` | 4.5M random operations, identical order, no leaks |
| Sanitizer build (ASan + UBSan, poisoned recycled memory, self-checking totals and queue order) | 71 / 71 units clean |

Every fast path that relies on an ordering assumption checks that assumption at run time and falls back to the original method if it fails.

---

## Building and running

### Build the binary

Static x86-64 Linux, glibc:

```bash
cd engine
g++ -std=c++20 -O2 -s -ffp-contract=off -static -pthread \
    -o simulate_linux simulate.cpp kernel.cpp
```

`-ffp-contract=off` is **mandatory** for exact output. `-pthread` has been required since v4.

### Build the image

```dockerfile
FROM scratch
LABEL qfbench2.interface_version="2.0"
COPY --chmod=0755 simulate_linux /simulate
ENTRYPOINT ["/simulate"]
```

```bash
docker build --platform linux/amd64 -t track3-sim:local engine/
```

### Run one unit under the platform's sandbox

```bash
mkdir -p out && chmod 777 out
docker run --rm --read-only --user 65534:65534 --cap-drop=ALL \
  --security-opt no-new-privileges \
  --tmpfs /tmp:rw,noexec,nosuid,nodev,size=64m \
  --pids-limit 256 --ulimit nofile=1024:1024 \
  --cpus 4 --memory 16g --network=none \
  -v "$PWD/units/t3-s001-price-time-priority":/input:ro \
  -v "$PWD/out":/output \
  track3-sim:local simulate --config /input/scenario.json --out /output/trace.parquet
```

For batch units, use `simulate-batch --batch-dir /input/scenarios --out-dir /output`.

### Grade all 71 units with the real scorer

This requires a Python 3.13 environment with `qfbench2-common`, pandas and pyarrow:

```bash
bash check_v6_pyarrow.sh            # builds engine/ and grades every unit
bash check_v6_pyarrow.sh <image>    # grades an existing image
```

The script must print `ADMISSIBLE 71/71`.

---

## Benchmarking

`compare_abides_v6.py` builds the organizers' ABIDES baseline image from `baselines/`, then runs both images on every unit under the same sandbox, alternating their order. It reports both the board-style container score and the in-process events/sec:

```bash
python3 compare_abides_v6.py --repeats 2
```

The first run downloads Python 3.11, the pinned packages and ABIDES, so it needs network access. Results are saved to `abides_vs_v6.json`.

Measurement notes:

- **Container start-up dominates small units.** The Development metric includes roughly 0.3–0.5 s of container lifetime per unit, which caps the score near 234k however fast the engine is. The Final times from container start to exit (about 0.1 s overhead) and takes the median of repeated runs.
- **Use instruction counts for small changes.** `valgrind --tool=callgrind` counts are deterministic, while wall-clock timings on shared machines varied by up to 2× run to run.

---

## Submitting

1. Push the image under a new tag, then read its digest back:
   ```bash
   docker push <user>/track3-candidate:v6
   docker inspect --format '{{index .RepoDigests 0}}' <user>/track3-candidate:v6
   ```
2. Put that `sha256:…` digest in `submission.json` (`image.digest`). For the Final, set `competition_id` to `agenthon2026-simulation-final` and `phase` to `final`.
3. Pack the zip:
   ```bash
   qfbench2 submission pack --descriptor submission.json --team-number <N> --out submission.zip --force
   ```
   Enter the Team Key **only** at the hidden prompt. Never put it in a file, a command line or an issue.
4. Check the zip before uploading:
   ```bash
   python3 -c "import json, zipfile; z = zipfile.ZipFile('submission.zip'); d = json.loads(z.read('submission.json')); print(sorted(z.namelist()), d['competition_id'], d['phase'], d['image']['digest'])"
   ```

Keep pushed images public until results are published. The organizers pull them by digest.

---

## Repository layout

```
engine/
  simulate.cpp          entry point: simulate / simulate-batch, events.json
  sim.hpp               run setup: agents from the scenario, outputs
  kernel.hpp/.cpp       event loop, event queue (4-ary heap), message ledger
  messages.hpp          messages, orders, message pool
  agent.hpp             common agent state, open orders
  agents.hpp            NoiseTrader, MarketMaker, ValueTrader, MomentumTrader
  exchange_agent.hpp    the exchange
  order_book.hpp        price-time priority matching, STP, quotes
  oracle.hpp            sparse mean-reverting oracle with megashocks
  numpy_legacy_rng.hpp  bit-exact NumPy legacy RandomState
  scenario.hpp          scenario parsing
  json.hpp              minimal exact JSON reader
  trace.hpp             trace construction (k-way merge + reference fallback)
  parquet.hpp           Parquet writer (PLAIN + dictionary encoding)
  sha256.hpp            SHA-256 with SHA-NI fast path
  par.hpp               deterministic fixed-slot thread helper
  Dockerfile
  CHANGES.md            per-version change log and verification notes
check_v6_pyarrow.sh     grade all units with the official scorer
compare_abides_v6.py    same-machine benchmark against the ABIDES baseline
```

---

## Acknowledgments

- **ABIDES** by J.P. Morgan Chase (BSD-3-Clause). The organizers' pinned fork (commit `f9cbe51`) is the reference this engine reproduces.
- **Agenthon 2026** organizers, for the Track 3 task, the public units, and the `qfbench2` toolkit.
- Public scenario data is distributed by the organizers under CC-BY-4.0.
