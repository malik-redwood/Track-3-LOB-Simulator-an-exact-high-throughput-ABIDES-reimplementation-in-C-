// trace.hpp — build the canonical 7-column trace from the agent event logs.
//
// Mirrors abides_fork/trace.py::extract_trace.
//
// ROW ORDER IS DERIVED, NOT CHOSEN, AND IT MATTERS FOR TIER A:
//
//  * parse_logs_df concatenates agents in ID ORDER, each agent's log chronological. That is the
//    "file order" every subsequent STABLE sort falls back on for ties.
//
//  * Order events are stable-sorted by EventTime, then the LAST ORDER_EXECUTED per order_id (in
//    that sorted order) becomes ORDER_FILLED and the earlier ones PARTIAL_FILL. This is
//    positional, not quantity based -- an order partially filled and then cancelled still ends
//    in ORDER_FILLED.
//
//  * QUOTE_UPDATE rows come from BEST_BID / BEST_ASK, deduplicated per (t_ns, side) keeping the
//    LAST value, but ordered by each key's FIRST appearance.
//
//  * Final sort is (t_ns, order_id), stable. Quotes carry order_id = -1, so every QUOTE_UPDATE
//    sorts BEFORE every order event at the same nanosecond.
//
//  * Emitting two quote rows for one (t_ns, side) is instantly inadmissible: mid_price_series
//    indexes on t_ns and raises ValueError, which the official gate converts to T3_PARSE_ERROR.

#ifndef TRACE_HPP
#define TRACE_HPP

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <map>
#include <unordered_map>
#include <utility>
#include <climits>
#include <cstdint>
#include <string>
#include <vector>

#include "agent.hpp"

namespace t3 {

struct TraceRow {
    std::int64_t t_ns = 0;
    int agent_id = 0;
    const char* msg_type = "";
    const char* side = "";  // "BID" / "ASK" / "" for null
    std::int64_t price = 0;
    std::int64_t size = 0;
    std::int64_t order_id = -1;
};

inline const char* side_str(Side s) { return s == Side::Bid ? "BID" : "ASK"; }

// `events` must already be the parse_logs_df concatenation: agents in id order, each agent's log
// in chronological order.
// `logs` are the agents' own logs in the SAME order the previous version concatenated them
// (exchange first, then traders in id order). Iterating them in place gives exactly the
// sequence the concatenated vector had, without copying millions of events.
inline std::vector<TraceRow> extract_trace_reference(const std::vector<const std::vector<LogEvent>*>& logs) {
    std::size_t total = 0;
    for (const auto* l : logs) total += l->size();

    // ---- order-lifecycle events -----------------------------------------
    struct Pending {
        const LogEvent* e;
        std::size_t file_pos;  // position in the concatenated sequence (stable-sort fallback)
        bool is_exec;
    };
    std::vector<Pending> orders;
    orders.reserve(total);
    std::int64_t max_order_id = -1;
    {
        std::size_t i = 0;
        for (const auto* l : logs) {
            for (const LogEvent& e : *l) {
                const bool is_exec = std::strcmp(e.event_type, "ORDER_EXECUTED") == 0;
                const bool keep = is_exec || std::strcmp(e.event_type, "ORDER_SUBMITTED") == 0 ||
                                  std::strcmp(e.event_type, "ORDER_ACCEPTED") == 0 ||
                                  std::strcmp(e.event_type, "ORDER_CANCELLED") == 0 ||
                                  std::strcmp(e.event_type, "ORDER_REPLACED") == 0;
                if (keep && e.order_id >= 0) {
                    orders.push_back({&e, i, is_exec});
                    if (e.order_id > max_order_id) max_order_id = e.order_id;
                }
                ++i;
            }
        }
    }
    std::stable_sort(orders.begin(), orders.end(), [](const Pending& a, const Pending& b) {
        return a.e->event_time < b.e->event_time;
    });

    // The last ORDER_EXECUTED per order_id, in the sorted order, is the ORDER_FILLED.
    // order_ids come from a counter starting at 0, so a flat array replaces the std::map.
    std::vector<std::int64_t> last_exec_pos(static_cast<std::size_t>(max_order_id + 1), -1);
    for (std::size_t i = 0; i < orders.size(); ++i) {
        if (orders[i].is_exec)
            last_exec_pos[static_cast<std::size_t>(orders[i].e->order_id)] =
                static_cast<std::int64_t>(i);
    }

    std::vector<TraceRow> out;
    out.reserve(orders.size() + 64);
    for (std::size_t i = 0; i < orders.size(); ++i) {
        const LogEvent& e = *orders[i].e;
        TraceRow r;
        r.t_ns = e.event_time;
        r.agent_id = e.agent_id;
        r.side = side_str(e.side);
        r.size = e.quantity;
        r.order_id = e.order_id;
        if (orders[i].is_exec) {
            const bool final_exec =
                last_exec_pos[static_cast<std::size_t>(e.order_id)] == static_cast<std::int64_t>(i);
            r.msg_type = final_exec ? "ORDER_FILLED" : "PARTIAL_FILL";
            r.price = e.fill_price;  // executions carry the fill price
        } else {
            r.msg_type = e.event_type;
            r.price = e.limit_price;
        }
        out.push_back(r);
    }

    // ---- quote events ----------------------------------------------------
    // Built from the RAW (unsorted) event order, which for quotes is the exchange's own
    // chronological log. keep=last per (t_ns, side), ordered by the key's first appearance.
    std::vector<TraceRow> quotes;
    struct KeyHash {
        std::size_t operator()(const std::pair<std::int64_t, int>& k) const {
            std::uint64_t x = static_cast<std::uint64_t>(k.first) * 0x9E3779B97F4A7C15ULL;
            return static_cast<std::size_t>(x ^ (x >> 29) ^ static_cast<std::uint64_t>(k.second));
        }
    };
    std::unordered_map<std::pair<std::int64_t, int>, std::size_t, KeyHash> slot;
    for (const auto* l : logs) {
        for (const LogEvent& e : *l) {
            const bool is_bid = std::strcmp(e.event_type, "BEST_BID") == 0;
            const bool is_ask = !is_bid && std::strcmp(e.event_type, "BEST_ASK") == 0;
            if (!is_bid && !is_ask) continue;
            TraceRow r;
            r.t_ns = e.event_time;
            r.agent_id = e.agent_id;
            r.msg_type = "QUOTE_UPDATE";
            r.side = is_bid ? "BID" : "ASK";
            r.price = e.quote_price;
            r.size = e.quote_volume;
            r.order_id = -1;
            const std::pair<std::int64_t, int> key{e.event_time, is_bid ? 0 : 1};
            auto ins = slot.emplace(key, quotes.size());
            if (ins.second) {
                quotes.push_back(r);               // first appearance fixes the position
            } else {
                quotes[ins.first->second] = r;     // keep=last fixes the value
            }
        }
    }
    out.insert(out.end(), quotes.begin(), quotes.end());

    // ---- final canonical sort -------------------------------------------
    // (t_ns, order_id), STABLE, so order events keep their relative order and quotes (order_id
    // -1) land ahead of order events sharing a timestamp.
    std::stable_sort(out.begin(), out.end(), [](const TraceRow& a, const TraceRow& b) {
        if (a.t_ns != b.t_ns) return a.t_ns < b.t_ns;
        return a.order_id < b.order_id;
    });
    return out;
}


// ---------------------------------------------------------------------------------------------
// extract_trace (v4): same result as extract_trace_reference, without re-sorting everything.
//
// The reference does three things that the inputs make unnecessary when they are already in
// time order (which the simulator produces: every agent logs at its own non-decreasing clock,
// and the exchange's quote log is chronological):
//   1. a stable_sort of all order events by time   -> a k-way merge of the per-log sequences,
//      ties broken by log position, which is exactly what a stable sort of the concatenation does;
//   2. a hash map for quote keep-last/first-position -> a buffer for the current timestamp only;
//   3. a final stable_sort by (t_ns, order_id)      -> a linear merge of the two time-ordered
//      streams, sorting only inside runs of equal t_ns.
// Each step CHECKS its ordering assumption as it goes. If any check fails, the whole function
// returns extract_trace_reference(logs) instead, so the output is identical in every case.
// ---------------------------------------------------------------------------------------------
namespace detail {
inline bool is_order_event(const char* t, bool& is_exec) {
    is_exec = std::strcmp(t, "ORDER_EXECUTED") == 0;
    return is_exec || std::strcmp(t, "ORDER_SUBMITTED") == 0 || std::strcmp(t, "ORDER_ACCEPTED") == 0 ||
           std::strcmp(t, "ORDER_CANCELLED") == 0 || std::strcmp(t, "ORDER_REPLACED") == 0;
}
}  // namespace detail

inline std::vector<TraceRow> extract_trace(const std::vector<const std::vector<LogEvent>*>& logs) {
    struct Pending { const LogEvent* e; bool is_exec; };
    const std::size_t k = logs.size();

    // ---- 1. order events: k-way stable merge by event_time --------------------------------
    // Per log, the kept order events in log order; each must be non-decreasing in time.
    std::vector<std::vector<Pending>> per(k);
    std::size_t total_orders = 0;
    std::int64_t max_order_id = -1;
    for (std::size_t li = 0; li < k; ++li) {
        std::int64_t last_t = INT64_MIN;
        auto& v = per[li];
        for (const LogEvent& e : *logs[li]) {
            bool is_exec = false;
            if (!detail::is_order_event(e.event_type, is_exec) || e.order_id < 0) continue;
            if (e.event_time < last_t) return extract_trace_reference(logs);  // not time-ordered
            last_t = e.event_time;
            v.push_back({&e, is_exec});
            if (e.order_id > max_order_id) max_order_id = e.order_id;
        }
        total_orders += v.size();
    }
    std::vector<Pending> orders;
    orders.reserve(total_orders);
    {
        // Min-heap on (time, log index): equal times come out in log order, and within one log
        // in position order -- the same order a stable sort of the concatenation produces.
        std::vector<std::size_t> pos(k, 0);
        std::vector<std::pair<std::int64_t, std::size_t>> heap;
        heap.reserve(k);
        auto cmp = [](const std::pair<std::int64_t, std::size_t>& a,
                      const std::pair<std::int64_t, std::size_t>& b) { return a > b; };
        for (std::size_t li = 0; li < k; ++li)
            if (!per[li].empty()) heap.emplace_back(per[li][0].e->event_time, li);
        std::make_heap(heap.begin(), heap.end(), cmp);
        while (!heap.empty()) {
            std::pop_heap(heap.begin(), heap.end(), cmp);
            const std::size_t li = heap.back().second;
            heap.pop_back();
            const auto& v = per[li];
            std::size_t& p = pos[li];
            // Take every event of this log that still precedes all other logs' heads.
            const std::int64_t bound_t = heap.empty() ? INT64_MAX : heap.front().first;
            const std::size_t bound_li = heap.empty() ? 0 : heap.front().second;
            do {
                orders.push_back(v[p]);
                ++p;
            } while (p < v.size() &&
                     (v[p].e->event_time < bound_t ||
                      (v[p].e->event_time == bound_t && li < bound_li)));
            if (p < v.size()) {
                heap.emplace_back(v[p].e->event_time, li);
                std::push_heap(heap.begin(), heap.end(), cmp);
            }
        }
    }

    // The last ORDER_EXECUTED per order_id, in the merged order, is the ORDER_FILLED.
    std::vector<std::int64_t> last_exec_pos(static_cast<std::size_t>(max_order_id + 1), -1);
    for (std::size_t i = 0; i < orders.size(); ++i)
        if (orders[i].is_exec)
            last_exec_pos[static_cast<std::size_t>(orders[i].e->order_id)] = static_cast<std::int64_t>(i);

    std::vector<TraceRow> a;  // order rows, time-ordered
    a.reserve(orders.size());
    for (std::size_t i = 0; i < orders.size(); ++i) {
        const LogEvent& e = *orders[i].e;
        TraceRow r;
        r.t_ns = e.event_time;
        r.agent_id = e.agent_id;
        r.side = side_str(e.side);
        r.size = e.quantity;
        r.order_id = e.order_id;
        if (orders[i].is_exec) {
            const bool final_exec =
                last_exec_pos[static_cast<std::size_t>(e.order_id)] == static_cast<std::int64_t>(i);
            r.msg_type = final_exec ? "ORDER_FILLED" : "PARTIAL_FILL";
            r.price = e.fill_price;
        } else {
            r.msg_type = e.event_type;
            r.price = e.limit_price;
        }
        a.push_back(r);
    }

    // ---- 2. quotes: keep-last per (t_ns, side), ordered by first appearance ------------------
    // In the raw (concatenated) order. With non-decreasing times, a key can only repeat inside
    // the run of its own timestamp, so only that run's (at most two) slots are tracked.
    std::vector<TraceRow> b;  // quote rows, time-ordered
    {
        std::int64_t cur_t = INT64_MIN;
        std::size_t slot_bid = SIZE_MAX, slot_ask = SIZE_MAX;
        for (const auto* l : logs) {
            for (const LogEvent& e : *l) {
                const bool is_bid = std::strcmp(e.event_type, "BEST_BID") == 0;
                const bool is_ask = !is_bid && std::strcmp(e.event_type, "BEST_ASK") == 0;
                if (!is_bid && !is_ask) continue;
                if (e.event_time < cur_t) return extract_trace_reference(logs);  // not ordered
                if (e.event_time != cur_t) { cur_t = e.event_time; slot_bid = slot_ask = SIZE_MAX; }
                TraceRow r;
                r.t_ns = e.event_time;
                r.agent_id = e.agent_id;
                r.msg_type = "QUOTE_UPDATE";
                r.side = is_bid ? "BID" : "ASK";
                r.price = e.quote_price;
                r.size = e.quote_volume;
                r.order_id = -1;
                std::size_t& slot = is_bid ? slot_bid : slot_ask;
                if (slot == SIZE_MAX) { slot = b.size(); b.push_back(r); }   // first appearance
                else { b[slot] = r; }                                         // keep last value
            }
        }
    }

    // ---- 3. final order: (t_ns, order_id), stable, over the concatenation [a..., b...] ------
    // b rows have order_id -1 and a rows >= 0, so at each timestamp: b rows (in b order), then a
    // rows stable-sorted by order_id. Both streams are time-ordered, so this is a linear merge.
    std::vector<TraceRow> out;
    out.reserve(a.size() + b.size());
    std::size_t i = 0, j = 0;
    while (i < a.size() || j < b.size()) {
        const std::int64_t t = (j < b.size() && (i >= a.size() || b[j].t_ns <= a[i].t_ns))
                                   ? b[j].t_ns : a[i].t_ns;
        while (j < b.size() && b[j].t_ns == t) out.push_back(b[j++]);
        const std::size_t run_begin = out.size();
        bool sorted = true;
        while (i < a.size() && a[i].t_ns == t) {
            if (out.size() > run_begin && a[i].order_id < out.back().order_id) sorted = false;
            out.push_back(a[i++]);
        }
        if (!sorted)
            std::stable_sort(out.begin() + static_cast<std::ptrdiff_t>(run_begin), out.end(),
                             [](const TraceRow& x, const TraceRow& y) { return x.order_id < y.order_id; });
    }
    return out;
}

// Compatibility overload for callers that already hold one concatenated event vector
// (e.g. test_bootstrap.cpp). Same result: one log iterated in order.
inline std::vector<TraceRow> extract_trace(const std::vector<LogEvent>& events) {
    const std::vector<const std::vector<LogEvent>*> logs{&events};
    return extract_trace(logs);
}

}  // namespace t3

#endif  // TRACE_HPP
