// par.hpp -- a tiny, deterministic parallel helper for the output stage.
//
// Track 3 grants each unit a 4-CPU quota (card cpus = 4; DEVELOPMENT-RUNTIME.md). The simulation
// itself is sequential (every event depends on the previous one), but building and encoding the
// output files is independent per column / per file, so it can use the other cores.
//
// Determinism: tasks only ever write to their own, pre-assigned slot (one column, one page, one
// file). Results are assembled afterwards in a fixed order, so the bytes written never depend on
// thread timing -- the Final reruns each unit and requires byte-identical traces.
//
// Robustness: if a thread cannot be started (e.g. a process limit), the remaining tasks simply
// run on the calling thread. No task is ever skipped or run twice.

#ifndef PAR_HPP
#define PAR_HPP

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <functional>
#include <thread>
#include <vector>

namespace par {

// Upper bound on threads used by any one call, including the caller. Matches the unit's
// cpus = 4 quota; more threads would only queue for the same CPU time.
inline constexpr unsigned kMaxThreads = 4;

// Run fn(i) for i in [0, n) using up to `threads` threads (the caller counts as one).
inline void for_each_index(std::size_t n, unsigned threads, const std::function<void(std::size_t)>& fn) {
    if (n == 0) return;
    threads = std::max(1u, std::min<unsigned>(threads, kMaxThreads));
    if (threads == 1 || n == 1) {
        for (std::size_t i = 0; i < n; ++i) fn(i);
        return;
    }
    std::atomic<std::size_t> next{0};
    auto worker = [&] {
        for (std::size_t i = next.fetch_add(1); i < n; i = next.fetch_add(1)) fn(i);
    };
    std::vector<std::thread> pool;
    const std::size_t extra = std::min<std::size_t>(threads - 1, n - 1);
    pool.reserve(extra);
    for (std::size_t t = 0; t < extra; ++t) {
        try {
            pool.emplace_back(worker);
        } catch (...) {
            break;  // could not start another thread: the ones we have (and the caller) finish the work
        }
    }
    worker();
    for (auto& th : pool) th.join();
}

// Run two independent jobs, the second on another thread when possible.
inline void both(const std::function<void()>& a, const std::function<void()>& b) {
    std::thread th;
    bool started = false;
    try {
        th = std::thread(b);
        started = true;
    } catch (...) {
    }
    a();
    if (started) th.join();
    else b();
}

}  // namespace par

#endif  // PAR_HPP
