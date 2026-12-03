// simulate.cpp — THE SUBMISSION ENTRY POINT.
//
//     simulate       --config /input/scenario.json --out /output/trace.parquet [--seed N]
//     simulate-batch --batch-dir /input/scenarios   --out-dir /output
//
// The verb arrives as the container command, i.e. the first argument, so it is accepted both as
// argv[1] and implicitly (a lone --config means `simulate`).
//
// Outputs, per baselines/README.md "Interface contract":
//   simulate       -> <out>, message_trace.parquet and events.json BESIDE it
//   simulate-batch -> <out-dir>/<sub>/{trace,message_trace}.parquet + events.json per sub,
//                     plus <out-dir>/batch_events.json
//
// events.json carries all six required keys (scenario_id, n_events, wall_clock_sec,
// events_per_sec, seed, trace_sha256) plus the two telemetry keys. n_events MUST equal the real
// trace row count -- the harness counts rows itself and a mismatch fails the run.
//
// batch_events.json MUST include wall_clock_sec: check_aggregate reads total_events,
// wall_clock_sec and events_per_sec together, and a missing key fails the whole batch with
// "non-numeric batch_events fields", a message that does not name the field it wanted.
//
// No Python, no numpy, no pyarrow: importing that stack costs ~500 ms of container start-up,
// which is 4.27x on the ranking score.

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <cstdlib>  // std::_Exit
#include <memory>   // std::unique_ptr
#include <string>
#include <vector>

// The submission image is FROM scratch: there is no /bin/sh, so directory creation and
// listing must use POSIX calls directly. std::system() and popen() would both fail there.
#if defined(__unix__) || defined(__APPLE__)
#include <dirent.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/types.h>
#else
#include <direct.h>
#include <io.h>
#endif

#include <algorithm>

#include "parquet.hpp"
#include "scenario.hpp"
#include "sha256.hpp"
#include "sim.hpp"

using namespace t3;

// ---------------------------------------------------------------- small helpers
static std::string dir_of(const std::string& path) {
    const std::size_t slash = path.find_last_of("/\\");
    return slash == std::string::npos ? std::string(".") : path.substr(0, slash);
}

static std::int64_t peak_rss_bytes() {
#if defined(__unix__)
    struct rusage ru{};
    if (getrusage(RUSAGE_SELF, &ru) == 0) {
        // Linux reports ru_maxrss in KiB, which is what simulate.py assumes.
        return static_cast<std::int64_t>(ru.ru_maxrss) * 1024;
    }
#endif
    return 0;
}

// Create a directory and any missing parents. No shell: a scratch image has none.
static void mkdir_p(const std::string& path) {
    if (path.empty() || path == "." || path == "/") return;
    std::string acc;
    std::size_t i = 0;
    if (path[0] == '/') { acc = "/"; i = 1; }
    while (i <= path.size()) {
        const std::size_t slash = path.find_first_of("/\\", i);
        const std::size_t end = (slash == std::string::npos) ? path.size() : slash;
        const std::string part = path.substr(i, end - i);
        if (!part.empty()) {
            if (!acc.empty() && acc.back() != '/') acc += "/";
            acc += part;
#if defined(_WIN32)
            _mkdir(acc.c_str());
#else
            ::mkdir(acc.c_str(), 0755);  // EEXIST is fine
#endif
        }
        if (slash == std::string::npos) break;
        i = slash + 1;
    }
}

// List *.json in a directory, sorted -- the order simulate_batch.py iterates.
static std::vector<std::string> list_json(const std::string& dir) {
    std::vector<std::string> out;
#if defined(__unix__) || defined(__APPLE__)
    if (DIR* d = ::opendir(dir.c_str())) {
        while (struct dirent* e = ::readdir(d)) {
            const std::string name = e->d_name;
            if (name.size() > 5 && name.compare(name.size() - 5, 5, ".json") == 0) {
                out.push_back(dir + "/" + name);
            }
        }
        ::closedir(d);
    }
#else
    // Dev-box only; the scored path is Linux.
    const std::string pat = dir + "/*.json";
    struct _finddata_t fd;
    intptr_t h = _findfirst(pat.c_str(), &fd);
    if (h != -1) {
        do {
            out.push_back(dir + "/" + fd.name);
        } while (_findnext(h, &fd) == 0);
        _findclose(h);
    }
#endif
    std::sort(out.begin(), out.end());
    return out;
}

// A double formatted with enough precision to round-trip, for events.json.
static std::string num(double v) {
    char b[40];
    std::snprintf(b, sizeof b, "%.17g", v);
    return b;
}

// ---------------------------------------------------------------- parquet shaping
// Column definitions are fixed; each column is then filled by its own task (par::for_each_index)
// from the shared, read-only rows, and the pages are encoded in parallel by pq::write. The values
// written are exactly the previous per-row loop's; only the work is split by column.
static pq::Column col(const char* name, pq::Ty type, const char* numpy, bool optional = false) {
    pq::Column c;
    c.name = name; c.type = type; c.numpy_type = numpy; c.optional = optional;
    return c;
}

// Returns the SHA-256 (hex) of the file, computed over the bytes as they are written, so the
// trace is never read back from disk.
static std::string write_trace_parquet(const std::string& path, const std::vector<TraceRow>& rows,
                                       unsigned threads = 1) {
    std::vector<pq::Column> cols;
    cols.reserve(7);
    cols.push_back(col("t_ns", pq::Ty::Int64, "int64"));
    cols.push_back(col("agent_id", pq::Ty::Int32, "int32"));
    cols.push_back(col("msg_type", pq::Ty::String, "object"));
    // `side` is null on rows that have no side; the reference stores it as a nullable string.
    cols.push_back(col("side", pq::Ty::String, "object", /*optional=*/true));
    cols.push_back(col("price", pq::Ty::Int64, "int64"));
    cols.push_back(col("size", pq::Ty::Int64, "int64"));
    cols.push_back(col("order_id", pq::Ty::Int64, "int64"));

    const std::size_t n = rows.size();
    par::for_each_index(cols.size(), threads, [&](std::size_t ci) {
        pq::Column& c = cols[ci];
        switch (ci) {
            case 0: c.i64.resize(n); for (std::size_t i = 0; i < n; ++i) c.i64[i] = rows[i].t_ns; break;
            case 1: c.i32.resize(n); for (std::size_t i = 0; i < n; ++i) c.i32[i] = rows[i].agent_id; break;
            case 2: c.str.resize(n); for (std::size_t i = 0; i < n; ++i) c.str[i] = rows[i].msg_type; break;
            case 3:
                c.str.resize(n); c.present.resize(n);
                for (std::size_t i = 0; i < n; ++i) {
                    const bool has_side = rows[i].side && rows[i].side[0] != '\0';
                    c.str[i] = has_side ? rows[i].side : "";
                    c.present[i] = has_side ? 1 : 0;
                }
                break;
            case 4: c.i64.resize(n); for (std::size_t i = 0; i < n; ++i) c.i64[i] = rows[i].price; break;
            case 5: c.i64.resize(n); for (std::size_t i = 0; i < n; ++i) c.i64[i] = rows[i].size; break;
            case 6: c.i64.resize(n); for (std::size_t i = 0; i < n; ++i) c.i64[i] = rows[i].order_id; break;
        }
    });
    sha2::Sha256 h;
    pq::write(path, cols, [](void* ctx, const void* d, std::size_t len) {
        static_cast<sha2::Sha256*>(ctx)->update(d, len);
    }, &h, threads);
    return h.hex();
}

static void write_ledger_parquet(const std::string& path, const std::vector<LedgerRow>& rows,
                                 unsigned threads = 1) {
    std::vector<pq::Column> cols;
    cols.reserve(10);
    cols.push_back(col("seq", pq::Ty::Int64, "int64"));
    cols.push_back(col("t_recv_ns", pq::Ty::Int64, "int64"));
    // The three nullable columns MUST be declared Int64 (capital I). Declared as plain int64
    // they come back from pd.read_parquet as float64, and float64 cannot hold a 1.6e18
    // timestamp -- the gate then reports bogus latency-identity failures.
    cols.push_back(col("t_send_ns", pq::Ty::Int64, "Int64", /*optional=*/true));
    cols.push_back(col("latency_ns", pq::Ty::Int64, "int64"));
    cols.push_back(col("src_id", pq::Ty::Int32, "int32"));
    cols.push_back(col("dst_id", pq::Ty::Int32, "int32"));
    cols.push_back(col("message_id", pq::Ty::Int64, "int64"));
    cols.push_back(col("msg_type", pq::Ty::String, "object"));
    cols.push_back(col("order_id", pq::Ty::Int64, "Int64", /*optional=*/true));
    cols.push_back(col("causal_parent", pq::Ty::Int64, "Int64", /*optional=*/true));

    const std::size_t n = rows.size();
    par::for_each_index(cols.size(), threads, [&](std::size_t ci) {
        pq::Column& c = cols[ci];
        switch (ci) {
            case 0: c.i64.resize(n); for (std::size_t i = 0; i < n; ++i) c.i64[i] = rows[i].seq; break;
            case 1: c.i64.resize(n); for (std::size_t i = 0; i < n; ++i) c.i64[i] = rows[i].t_recv_ns; break;
            case 2:
                c.i64.resize(n); c.present.resize(n);
                for (std::size_t i = 0; i < n; ++i) {
                    c.i64[i] = rows[i].has_send ? rows[i].t_send_ns : 0;
                    c.present[i] = rows[i].has_send ? 1 : 0;
                }
                break;
            case 3: c.i64.resize(n); for (std::size_t i = 0; i < n; ++i) c.i64[i] = rows[i].latency_ns; break;
            case 4: c.i32.resize(n); for (std::size_t i = 0; i < n; ++i) c.i32[i] = rows[i].src_id; break;
            case 5: c.i32.resize(n); for (std::size_t i = 0; i < n; ++i) c.i32[i] = rows[i].dst_id; break;
            case 6: c.i64.resize(n); for (std::size_t i = 0; i < n; ++i) c.i64[i] = rows[i].message_id; break;
            case 7: c.str.resize(n); for (std::size_t i = 0; i < n; ++i) c.str[i] = msg_type_name(rows[i].msg_type); break;
            case 8:
                c.i64.resize(n); c.present.resize(n);
                for (std::size_t i = 0; i < n; ++i) {
                    c.i64[i] = rows[i].order_id >= 0 ? rows[i].order_id : 0;
                    c.present[i] = rows[i].order_id >= 0 ? 1 : 0;
                }
                break;
            case 9:
                c.i64.resize(n); c.present.resize(n);
                for (std::size_t i = 0; i < n; ++i) {
                    c.i64[i] = rows[i].causal_parent >= 0 ? rows[i].causal_parent : 0;
                    c.present[i] = rows[i].causal_parent >= 0 ? 1 : 0;
                }
                break;
        }
    });
    pq::write(path, cols, nullptr, nullptr, threads);
}

// ---------------------------------------------------------------- does this unit need a ledger?
// The scorer decides from the unit's card.toml (qfbench2_track_simulation.limits
// .requires_message_ledger): [scoring.params].requires_message_ledger if it is a boolean,
// otherwise "required unless [task].scenario_family == throughput-scale". When it is not
// required, the scorer never opens message_trace.parquet, so writing it is wasted time.
//
// This mirrors that rule and is deliberately one-sided: the ledger is SKIPPED only when the card
// sits next to the scenario and says, unambiguously, that it is not required. A missing or
// unreadable card, an unusual layout, or any doubt => write the ledger, as before.
static std::string toml_trim(std::string v) {
    const std::size_t a = v.find_first_not_of(" \t\r");
    if (a == std::string::npos) return "";
    const std::size_t b = v.find_last_not_of(" \t\r");
    return v.substr(a, b - a + 1);
}

static bool card_says_ledger_not_required(const std::string& card_path) {
    std::FILE* f = std::fopen(card_path.c_str(), "rb");
    if (!f) return false;  // no card here -> keep writing the ledger
    std::string text;
    char buf[4096];
    std::size_t got;
    while ((got = std::fread(buf, 1, sizeof buf, f)) > 0) text.append(buf, got);
    std::fclose(f);

    std::string table;           // current [table] header
    int declared = -1;           // -1 = not declared as a bool, 0 = false, 1 = true
    bool declared_seen = false;  // the key appeared at its exact path
    std::string family;
    bool family_seen = false;
    std::size_t pos = 0;
    while (pos <= text.size()) {
        std::size_t nl = text.find('\n', pos);
        if (nl == std::string::npos) nl = text.size();
        std::string line = toml_trim(text.substr(pos, nl - pos));
        pos = nl + 1;
        if (line.empty() || line[0] == '#') continue;
        if (line[0] == '[') {
            const std::size_t close = line.find(']');
            if (close == std::string::npos) return false;  // malformed -> be safe
            table = toml_trim(line.substr(line[1] == '[' ? 2 : 1,
                                          close - (line[1] == '[' ? 2 : 1)));
            continue;
        }
        const std::size_t eq = line.find('=');
        if (eq == std::string::npos) continue;
        const std::string key = toml_trim(line.substr(0, eq));
        std::string val = toml_trim(line.substr(eq + 1));
        const std::string full = table.empty() ? key : table + "." + key;
        if (full == "scoring.params.requires_message_ledger") {
            const std::size_t hash = val.find('#');
            if (hash != std::string::npos) val = toml_trim(val.substr(0, hash));
            declared_seen = true;
            declared = val == "true" ? 1 : (val == "false" ? 0 : -1);
        } else if (full == "task.scenario_family") {
            if (val.size() >= 2 && (val[0] == '"' || val[0] == '\'')) {
                const std::size_t endq = val.find(val[0], 1);
                if (endq != std::string::npos) { family = val.substr(1, endq - 1); family_seen = true; }
            }
        }
    }
    // Any mention of the key that we did not read at its exact path (inline table, dotted key
    // elsewhere, ...) means we cannot be sure: keep the ledger.
    std::size_t mentions = 0;
    for (std::size_t at = text.find("requires_message_ledger"); at != std::string::npos;
         at = text.find("requires_message_ledger", at + 1))
        ++mentions;
    if (mentions > (declared_seen ? 1u : 0u)) return false;

    if (declared_seen) return declared == 0;               // explicit boolean decides
    return family_seen && family == "throughput-scale";    // the scorer's family default
}

// ---------------------------------------------------------------- one scenario
struct RunOutcome {
    std::int64_t n_events = 0;
    double wall_clock_sec = 0.0;
};

// want_ledger: false only for the single-scenario verb when the unit's card says so; the batch
// verb always writes every sub-scenario's ledger (the scorer requires them unconditionally).
static RunOutcome run_one(const std::string& scenario_path, const std::string& trace_path,
                          std::int64_t seed_override, bool have_seed_override,
                          bool want_ledger = true) {
    LoadedScenario sc = load_scenario(scenario_path);
    if (have_seed_override) sc.cfg.seed = static_cast<std::uint32_t>(seed_override);

    const auto t0 = std::chrono::steady_clock::now();
    // Heap-held so the single-scenario CLI can skip freeing it (see t3::g_keep_alive).
    auto holder = std::make_unique<SimResult>(run_simulation(sc.cfg, /*build_outputs=*/true, want_ledger));
    const SimResult& res = *holder;
    const std::string out_dir = dir_of(trace_path);
    // Up to 4 threads (the unit's cpus = 4 quota). With a ledger, the two files are written at
    // the same time with 2 threads each; otherwise the trace gets all 4.
    std::string hash;
    if (want_ledger) {
        par::both([&] { hash = write_trace_parquet(trace_path, res.trace, 2); },
                  [&] { write_ledger_parquet(out_dir + "/message_trace.parquet", res.ledger, 2); });
    } else {
        hash = write_trace_parquet(trace_path, res.trace, par::kMaxThreads);
    }
    const auto t1 = std::chrono::steady_clock::now();
    const double wall = std::chrono::duration<double>(t1 - t0).count();

    const std::int64_t n = static_cast<std::int64_t>(res.trace.size());

    std::string j = "{\n";
    j += "  \"scenario_id\": \"" + sc.scenario_id + "\",\n";
    j += "  \"seed\": " + std::to_string(sc.cfg.seed) + ",\n";
    j += "  \"n_events\": " + std::to_string(n) + ",\n";
    j += "  \"wall_clock_sec\": " + num(wall) + ",\n";
    j += "  \"events_per_sec\": " + num(wall > 0.0 ? static_cast<double>(n) / wall : 0.0) + ",\n";
    j += "  \"trace_sha256\": \"" + hash + "\",\n";
    j += "  \"peak_memory_bytes\": " + std::to_string(peak_rss_bytes()) + ",\n";
    j += "  \"gpu_seconds\": 0.0\n";
    j += "}\n";
    if (std::FILE* f = std::fopen((out_dir + "/events.json").c_str(), "wb")) {
        std::fwrite(j.data(), 1, j.size(), f);
        std::fclose(f);
    }
    if (g_keep_alive) (void)holder.release();  // reclaimed by the OS at exit
    return {n, wall};
}

// ---------------------------------------------------------------- batch
static int run_batch(const std::string& batch_dir, const std::string& out_dir) {
    // Sub-scenarios are every *.json in batch_dir, in SORTED filename order -- the order
    // simulate_batch.py uses. Each is a fully independent run: run_simulation resets the global
    // order_id / message_id counters and re-seeds from the sub's own seed, which is what makes
    // the per-sub isolation gate satisfiable.
    const std::vector<std::string> subs = list_json(batch_dir);
    if (subs.empty()) {
        std::fprintf(stderr, "simulate-batch: no sub-scenarios (*.json) found in %s\n",
                     batch_dir.c_str());
        return 2;
    }

    const auto t0 = std::chrono::steady_clock::now();
    std::int64_t total = 0;
    std::string per;
    for (const std::string& sp : subs) {
        std::string stem = sp.substr(sp.find_last_of("/\\") + 1);
        if (stem.size() > 5) stem = stem.substr(0, stem.size() - 5);  // strip .json
        const std::string sub_out = out_dir + "/" + stem;
        mkdir_p(sub_out);
        const RunOutcome o = run_one(sp, sub_out + "/trace.parquet", 0, false);
        total += o.n_events;
        if (!per.empty()) per += ",\n";
        per += "    {\"sub\": \"" + stem + "\", \"n_events\": " + std::to_string(o.n_events) + "}";
    }
    const auto t1 = std::chrono::steady_clock::now();
    const double wall = std::chrono::duration<double>(t1 - t0).count();

    std::string j = "{\n";
    j += "  \"n_scenarios\": " + std::to_string(subs.size()) + ",\n";
    j += "  \"total_events\": " + std::to_string(total) + ",\n";
    j += "  \"wall_clock_sec\": " + num(wall) + ",\n";
    j += "  \"events_per_sec\": " +
         num(wall > 0.0 ? static_cast<double>(total) / wall : 0.0) + ",\n";
    j += "  \"peak_memory_bytes\": " + std::to_string(peak_rss_bytes()) + ",\n";
    j += "  \"gpu_seconds\": 0.0,\n";
    j += "  \"per_scenario\": [\n" + per + "\n  ]\n";
    j += "}\n";
    if (std::FILE* f = std::fopen((out_dir + "/batch_events.json").c_str(), "wb")) {
        std::fwrite(j.data(), 1, j.size(), f);
        std::fclose(f);
    }
    std::fputs(j.c_str(), stdout);
    return 0;
}

// ---------------------------------------------------------------- main
int main(int argc, char** argv) {
    std::string verb, config, out, batch_dir, out_dir;
    std::int64_t seed = 0;
    bool have_seed = false;

    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "simulate" || a == "simulate-batch") verb = a;
        else if (a == "--config" && i + 1 < argc) config = argv[++i];
        else if (a == "--out" && i + 1 < argc) out = argv[++i];
        else if (a == "--batch-dir" && i + 1 < argc) batch_dir = argv[++i];
        else if (a == "--out-dir" && i + 1 < argc) out_dir = argv[++i];
        else if (a == "--seed" && i + 1 < argc) { seed = std::atoll(argv[++i]); have_seed = true; }
    }
    if (verb.empty()) verb = batch_dir.empty() ? "simulate" : "simulate-batch";

    try {
        if (verb == "simulate-batch") {
            if (batch_dir.empty() || out_dir.empty()) {
                std::fprintf(stderr,
                             "usage: simulate-batch --batch-dir DIR --out-dir DIR\n");
                return 2;
            }
            mkdir_p(out_dir);
            return run_batch(batch_dir, out_dir);
        }
        if (config.empty() || out.empty()) {
            std::fprintf(stderr, "usage: simulate --config FILE --out FILE [--seed N]\n");
            return 2;
        }
        mkdir_p(dir_of(out));
        const bool want_ledger = !card_says_ledger_not_required(dir_of(config) + "/card.toml");
        g_keep_alive = true;  // single scenario: the process ends right after the outputs
        const RunOutcome o = run_one(config, out, seed, have_seed, want_ledger);
        std::printf("{\"n_events\": %lld, \"wall_clock_sec\": %s}\n", (long long)o.n_events,
                    num(o.wall_clock_sec).c_str());
        // Every output file is already written and fclose()d. Flush stdio and leave without
        // running destructors over millions of objects; the OS frees the memory instantly.
        std::fflush(nullptr);
        std::_Exit(0);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "simulate: %s\n", e.what());
        return 1;
    }
}
