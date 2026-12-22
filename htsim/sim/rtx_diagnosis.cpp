#include "rtx_diagnosis.h"

#include <algorithm>
#include <cmath>
#include <stdexcept>
#include "uecpacket.h"

std::unique_ptr<RtxDiagnosis> RtxDiagnosis::_instance;

namespace {
using ull = unsigned long long;
int gapBucket(simtime_picosec ps) {
    int bucket = 0;
    for (auto us = ps / 1000000; us && bucket < RtxDiagnosis::kGapBuckets - 1; us >>= 1) ++bucket;
    return bucket;
}
// Previous hop: 0 = the sending host's NIC, told apart by host; otherwise queue id + 1.
constexpr uint32_t kHostBase = 1u << 20;
uint32_t upstreamOf(const UecDataPacket& p) {
    return p.previous_queue() ? p.previous_queue() - 1 : kHostBase + p.src();
}
}

void RtxDiagnosis::enable(const std::string& prefix, uint32_t window_us, uint32_t sample_every) {
    if (prefix.empty() || !window_us || !sample_every) throw std::invalid_argument("Invalid rtx diagnosis settings");
    if (_instance) throw std::logic_error("Rtx diagnosis is already enabled");
    _instance.reset(new RtxDiagnosis(prefix, window_us, sample_every));
}

std::FILE* RtxDiagnosis::open(const char* suffix, const char* header) {
    const std::string path = _prefix + suffix;
    std::FILE* file = std::fopen(path.c_str(), "w");
    if (!file) throw std::runtime_error("Cannot open " + path);
    std::fprintf(file, "%s\n", header);
    return file;
}

RtxDiagnosis::RtxDiagnosis(const std::string& prefix, uint32_t window_us, uint32_t sample_every)
    : _prefix(prefix), _window_ps(simtime_picosec{window_us} * 1000000), _sample_every(sample_every) {
    _flow_file = open("_flows.csv",
        "transport_flow_id,goal_flow_id,src_host,dst_host,flow_bytes,path_id,minimal_routes,valiant_routes,rerouted,"
        "service_priority,new_pkts,rtx_pkts,rtx_rto,trims_first,trims_rtx,evicted,retrim_same_queue,retrim_other_queue,"
        "stale_nacks,pkts_trim1,pkts_trim2,pkts_trim3,pkts_trim4_7,pkts_trim8,max_trims,"
        "ack_quick,ack_fair,ack_prop,ack_decrease,ack_noop,bytes_quick,bytes_fair,bytes_prop,bytes_decrease,bytes_noop,"
        "ecn_acks,delay_samples,delay_ns,fifo_delay_ns,noop_fifo_decrease,decrease_fifo_noop,prop_fifo_fair,fair_fifo_prop,"
        "sends,cwnd_mean,cwnd_max,in_flight_mean,inc_fair,inc_prop,inc_fast,inc_eta,dec_multi,dec_quick,dec_nack,"
        "rts_samples,nscc_delay_ns");
    _window_file = open("_windows.csv",
        "queue,window,first,rtx,trim_first,trim_rtx,served,peak_bytes,mean_bytes");
    _event_file = open("_events.csv", "time_ps,event,goal_flow_id,transport_flow_id,epsn,attempt,queue,value");
}

RtxDiagnosis::QueueState& RtxDiagnosis::queue(const std::string& name, mem_b ecn_min) {
    _queues.push_back(std::make_unique<QueueState>());
    auto& q = *_queues.back();
    q.id = _queues.size() - 1;
    q.name = name;
    q.ecn_min = ecn_min;
    q.fabric = name.find("-G->") != std::string::npos || name.find("-I->") != std::string::npos;
    return q;
}

void RtxDiagnosis::emit(QueueState& q) {
    if (!q.fabric || !q.window.any()) return;
    const auto& w = q.window;
    std::fprintf(_window_file, "%s,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%.0f\n", q.name.c_str(), (ull)w.index,
        (ull)w.first, (ull)w.rtx, (ull)w.trim_first, (ull)w.trim_rtx, (ull)w.served, (ull)w.peak,
        w.occupancy_ps / _window_ps);
}

void RtxDiagnosis::advance(QueueState& q, simtime_picosec now) {
    while (now / _window_ps != q.window.index) {
        const simtime_picosec end = (q.window.index + 1) * _window_ps;
        q.window.occupancy_ps += double(q.occupancy) * (end - q.last_change);
        emit(q);
        // An idle queue skips straight to the current window.
        const uint64_t next = q.occupancy ? q.window.index + 1 : now / _window_ps;
        q.window = Window{};
        q.window.index = next;
        q.window.peak = q.occupancy;
        q.last_change = next * _window_ps;
    }
}

void RtxDiagnosis::occupancy(QueueState& q, mem_b bytes, simtime_picosec now) {
    advance(q, now);
    q.window.occupancy_ps += double(q.occupancy) * (now - q.last_change);
    q.last_change = now;
    q.occupancy = bytes;
    q.window.peak = std::max<uint64_t>(q.window.peak, bytes);
    if (bytes < q.ecn_min) q.last_below = now;
    if (bytes == 0) {
        q.last_empty = now;
        close(q);
    }
}

void RtxDiagnosis::close(QueueState& q) {
    auto& e = q.episode;
    if (!e.active) return;
    ++q.busy_periods;
    if (e.first_trim) {
        ++q.episodes;
        q.buildup_ps += e.first_trim - e.start;
        q.duration_ps += q.last_change - e.start;
        q.episode_flows += e.flows.size();
        q.pre[0] += e.pre_first; q.pre[1] += e.pre_rtx;
        q.post[0] += e.post_first; q.post[1] += e.post_rtx;
        q.episode_trims[0] += e.trim_first; q.episode_trims[1] += e.trim_rtx;
        const double total = e.pre_first + e.pre_rtx;
        int strong = 0;
        for (const auto& [id, counts] : e.upstream) {
            strong += (counts[0] + counts[1]) >= 0.2 * total;
            auto& sum = q.upstream_pre[id];
            sum[0] += counts[0]; sum[1] += counts[1];
        }
        ++q.upstreams_hist[std::clamp(strong, 1, 3) - 1];
        const double share = total ? e.pre_rtx / total : 0;
        ++q.rtx_share_hist[share == 0 ? 0 : share < 0.1 ? 1 : share < 0.5 ? 2 : 3];
    }
    e.upstream.clear();
    e.flows.clear();
    e.active = false;
    e.first_trim = 0;
    e.pre_first = e.pre_rtx = e.post_first = e.post_rtx = e.trim_first = e.trim_rtx = 0;
}

void RtxDiagnosis::arrival(QueueState& q, UecDataPacket& p, simtime_picosec now) {
    advance(q, now);
    p.set_return_cell(0);
    const bool rtx = p.retransmitted();
    ++q.arrivals[rtx];
    ++(rtx ? q.window.rtx : q.window.first);
    auto& e = q.episode;
    if (!e.active) {
        e.active = true;
        e.start = now;
    }
    if (!e.first_trim) {
        ++(rtx ? e.pre_rtx : e.pre_first);
        const auto from = upstreamOf(p);
        auto found = std::find_if(e.upstream.begin(), e.upstream.end(), [&](const auto& u) { return u.first == from; });
        if (found == e.upstream.end()) found = e.upstream.insert(found, {from, {0, 0}});
        ++found->second[rtx];
        e.flows.insert(p.flow_id());
    } else {
        ++(rtx ? e.post_rtx : e.post_first);
    }
    if (rtx) {
        const auto f = _flows.find(p.flow_id());
        if (f != _flows.end()) {
            const auto t = f->second.packets.find(p.epsn());
            if (t != f->second.packets.end() && t->second.last_queue == q.id) {
                const auto since = t->second.last_time;
                const auto state = q.last_empty > since ? EMPTIED : q.last_below > since ? BELOW_ECN_MIN : STAYED_CONGESTED;
                const int gap = gapBucket(now - since);
                ++q.returns[state][gap].arrivals;
                p.set_return_cell(1 + state * kGapBuckets + gap);
            }
        }
    }
    event("arrive", p, &q, q.occupancy, now);
}

void RtxDiagnosis::trimmed(QueueState& q, const UecDataPacket& p, bool evicted, simtime_picosec now) {
    advance(q, now);
    const bool rtx = p.retransmitted();
    ++(evicted ? q.trims_evicted : q.trims_arriving)[rtx];
    ++(rtx ? q.window.trim_rtx : q.window.trim_first);
    ++(rtx ? q.episode.trim_rtx : q.episode.trim_first);
    if (!q.episode.first_trim) q.episode.first_trim = now;
    if (const int cell = p.return_cell()) ++q.returns[(cell - 1) / kGapBuckets][(cell - 1) % kGapBuckets].trims;
    event(evicted ? "trim_evicted" : "trim_arriving", p, &q, q.occupancy, now);
    const auto found = _flows.find(p.flow_id());
    if (found == _flows.end()) { // a duplicate copy of a flow that already completed
        ++_late_trims;
        return;
    }
    auto& f = found->second;
    ++(rtx ? f.trims_rtx : f.trims_first);
    f.evicted += evicted;
    auto& t = f.packets[p.epsn()];
    if (t.count) {
        if (t.last_queue == q.id) {
            ++f.retrim_same_queue;
        } else {
            ++f.retrim_other_queue;
        }
    }
    ++t.count;
    t.last_queue = q.id;
    t.last_time = now;
}

void RtxDiagnosis::served(QueueState& q, const UecDataPacket& p, int64_t wait_ps, int64_t fifo_wait_ps, simtime_picosec now) {
    advance(q, now);
    const bool rtx = p.retransmitted();
    ++q.served[rtx];
    ++q.window.served;
    q.wait_ps[rtx] += wait_ps;
    q.fifo_wait_ps[rtx] += fifo_wait_ps;
    q.wait_error_ps += std::abs(double(wait_ps - fifo_wait_ps));
    ++q.wait_hist[rtx][gapBucket(std::max<int64_t>(wait_ps, 0))];
    event("served", p, &q, wait_ps, now);
}

void RtxDiagnosis::routed(uint32_t flow_id, uint64_t goal_flow_id, uint32_t path_id, bool valiant, const long double* priority) {
    auto& f = flow(flow_id);
    ++(valiant ? f.valiant_routes : f.minimal_routes);
    if (f.routed) return;
    f.routed = true;
    f.goal_flow_id = goal_flow_id;
    f.path_id = path_id;
    f.scored = priority != nullptr;
    if (priority) f.priority = *priority;
}

void RtxDiagnosis::event(const char* what, const UecDataPacket& p, const QueueState* q, int64_t value, simtime_picosec now) {
    if (!p.messagelet() || p.messagelet()->key.flow_id % _sample_every) return;
    std::fprintf(_event_file, "%llu,%s,%llu,%u,%llu,%u,%s,%lld\n", (ull)now, what, (ull)p.messagelet()->key.flow_id,
        p.flow_id(), (ull)p.epsn(), p.attempt(), q ? q->name.c_str() : "", (long long)value);
}

void RtxDiagnosis::finished(uint32_t flow_id, uint32_t src, uint32_t dst, uint64_t bytes, uint64_t new_pkts,
                            uint64_t rtx_pkts, uint64_t rtx_rto, const std::array<double, 7>& window_changes) {
    const auto found = _flows.find(flow_id);
    if (found == _flows.end()) return;
    const auto& f = found->second;
    uint64_t hist[5] = {}, most = 0;
    for (const auto& [seq, t] : f.packets) {
        ++hist[t.count >= 8 ? 4 : t.count >= 4 ? 3 : t.count - 1];
        most = std::max<uint64_t>(most, t.count);
    }
    std::fprintf(_flow_file, "%u,%llu,%u,%u,%llu,%u,%u,%u,%u,", flow_id, (ull)f.goal_flow_id, src, dst, (ull)bytes,
        f.path_id, f.minimal_routes, f.valiant_routes, f.rerouted);
    if (f.scored) std::fprintf(_flow_file, "%.12Lg", f.priority);
    for (const uint64_t v : {new_pkts, rtx_pkts, rtx_rto, f.trims_first, f.trims_rtx, f.evicted, f.retrim_same_queue,
                             f.retrim_other_queue, f.stale_nacks, hist[0], hist[1], hist[2], hist[3], hist[4], most})
        std::fprintf(_flow_file, ",%llu", (ull)v);
    for (const auto v : f.acks) std::fprintf(_flow_file, ",%llu", (ull)v);
    for (const auto v : f.bytes) std::fprintf(_flow_file, ",%llu", (ull)v);
    const double samples = std::max<uint64_t>(f.delay_samples, 1), sends = std::max<uint64_t>(f.sends, 1);
    std::fprintf(_flow_file, ",%llu,%llu,%.1f,%.1f,%llu,%llu,%llu,%llu,%llu,%.0f,%llu,%.0f", (ull)f.ecn_acks,
        (ull)f.delay_samples, f.delay_ps / samples / 1000, f.fifo_delay_ps / samples / 1000, (ull)f.noop_fifo_decrease,
        (ull)f.decrease_fifo_noop, (ull)f.prop_fifo_fair, (ull)f.fair_fifo_prop, (ull)f.sends, f.cwnd_sum / sends,
        (ull)f.cwnd_max, f.in_flight_sum / sends);
    for (const double v : window_changes) std::fprintf(_flow_file, ",%.0f", v);
    uint64_t acks = 0;
    for (const auto v : f.acks) acks += v;
    std::fprintf(_flow_file, ",%llu,%.1f\n", (ull)f.rts_samples, f.nscc_delay_ps / std::max<uint64_t>(acks, 1) / 1000);
    _flows.erase(found);
}

RtxDiagnosis::~RtxDiagnosis() {
    const auto name = [&](uint32_t id) {
        return id >= kHostBase ? "host" + std::to_string(id - kHostBase) : _queues.at(id)->name;
    };
    std::FILE* queues = open("_queues.csv",
        "queue,arrive_first,arrive_rtx,trim_arriving_first,trim_arriving_rtx,trim_evicted_first,trim_evicted_rtx,"
        "served_first,served_rtx,wait_first_ns,wait_rtx_ns,fifo_wait_first_ns,fifo_wait_rtx_ns,wait_abs_error_ns,"
        "busy_periods,episodes,episode_flows,buildup_ns,duration_ns,pre_first,pre_rtx,post_first,post_rtx,"
        "episode_trim_first,episode_trim_rtx,upstreams_1,upstreams_2,upstreams_3,rtx_share_0,rtx_share_lt10,"
        "rtx_share_lt50,rtx_share_ge50");
    std::FILE* upstreams = open("_upstreams.csv", "queue,upstream,pre_first,pre_rtx");
    std::FILE* returns = open("_returns.csv", "queue,drained,gap_us_log2,arrivals,trims");
    std::FILE* waits = open("_waits.csv", "queue,rtx,wait_us_log2,packets");
    static const char* drained[] = {"emptied", "below_ecn_min", "stayed_congested"};
    for (auto& item : _queues) {
        auto& q = *item;
        emit(q);
        close(q);
        const double all = std::max<uint64_t>(q.served[0] + q.served[1], 1);
        const double n0 = std::max<uint64_t>(q.served[0], 1), n1 = std::max<uint64_t>(q.served[1], 1);
        const double episodes = std::max<uint64_t>(q.episodes, 1);
        std::fprintf(queues, "%s,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%.1f,%.1f,%.1f,%.1f,%.1f,%llu,%llu,%.2f,%.1f,%.1f",
            q.name.c_str(), (ull)q.arrivals[0], (ull)q.arrivals[1], (ull)q.trims_arriving[0], (ull)q.trims_arriving[1],
            (ull)q.trims_evicted[0], (ull)q.trims_evicted[1], (ull)q.served[0], (ull)q.served[1],
            q.wait_ps[0] / n0 / 1e3, q.wait_ps[1] / n1 / 1e3, q.fifo_wait_ps[0] / n0 / 1e3, q.fifo_wait_ps[1] / n1 / 1e3,
            q.wait_error_ps / all / 1e3, (ull)q.busy_periods, (ull)q.episodes, q.episode_flows / episodes,
            q.buildup_ps / episodes / 1e3, q.duration_ps / episodes / 1e3);
        for (const uint64_t v : {q.pre[0], q.pre[1], q.post[0], q.post[1], q.episode_trims[0], q.episode_trims[1],
                                 q.upstreams_hist[0], q.upstreams_hist[1], q.upstreams_hist[2], q.rtx_share_hist[0],
                                 q.rtx_share_hist[1], q.rtx_share_hist[2], q.rtx_share_hist[3]})
            std::fprintf(queues, ",%llu", (ull)v);
        std::fputc('\n', queues);
        for (const auto& [id, counts] : q.upstream_pre)
            std::fprintf(upstreams, "%s,%s,%llu,%llu\n", q.name.c_str(), name(id).c_str(), (ull)counts[0], (ull)counts[1]);
        for (int state = 0; state < DRAINED_STATES; ++state)
            for (int gap = 0; gap < kGapBuckets; ++gap) {
                const auto& cell = q.returns[state][gap];
                if (cell.arrivals || cell.trims)
                    std::fprintf(returns, "%s,%s,%d,%llu,%llu\n", q.name.c_str(), drained[state], gap,
                        (ull)cell.arrivals, (ull)cell.trims);
            }
        for (int rtx = 0; rtx < 2; ++rtx)
            for (int bucket = 0; bucket < kGapBuckets; ++bucket)
                if (q.wait_hist[rtx][bucket])
                    std::fprintf(waits, "%s,%d,%d,%llu\n", q.name.c_str(), rtx, bucket, (ull)q.wait_hist[rtx][bucket]);
    }
    std::FILE* summary = open("_summary.csv", "key,value");
    std::fprintf(summary, "late_trims,%llu\nunfinished_flows,%llu\n", (ull)_late_trims, (ull)_flows.size());
    for (auto* file : {queues, upstreams, returns, waits, summary, _flow_file, _window_file, _event_file}) std::fclose(file);
}
