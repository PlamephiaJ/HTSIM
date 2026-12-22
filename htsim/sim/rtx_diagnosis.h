#ifndef RTX_DIAGNOSIS_H
#define RTX_DIAGNOSIS_H

#include <array>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include "config.h"

class UecDataPacket;

// Opt-in, read-only diagnosis of trimming and retransmission (logging.rtx_diagnosis = file
// prefix). It aggregates in memory instead of writing one row per packet, draws no random
// numbers and schedules no events, so it cannot change simulated behaviour. Outputs:
//   _flows.csv      one row per completed flow: trims per packet, congestion-control branches
//   _queues.csv     per queue: arrivals and trims split first/retransmitted, congestion episodes
//   _upstreams.csv  per queue and previous queue: arrivals before the first trim of an episode
//   _returns.csv    retransmissions returning to the queue that last trimmed them, by whether
//                   that queue had drained and by the time since the trim, both on arrival;
//                   trims counts how many of these arrivals were trimmed there again
//   _windows.csv    per switch-switch queue and time window: arrivals, trims, service, occupancy
//   _waits.csv      per queue: histogram of waiting time
//   _events.csv     every event of a fixed sample of GOAL flows
class RtxDiagnosis {
public:
    enum Branch { QUICK_ADAPT, FAIR_INCREASE, PROPORTIONAL_INCREASE, DECREASE, NOOP, BRANCHES };

    struct PacketTrims { uint32_t count = 0, last_queue = 0; simtime_picosec last_time = 0; };
    struct FlowState {
        std::unordered_map<uint64_t, PacketTrims> packets; // only packets trimmed at least once
        uint64_t trims_first = 0, trims_rtx = 0, evicted = 0;
        uint64_t retrim_same_queue = 0, retrim_other_queue = 0, stale_nacks = 0;
        // Congestion control: acknowledgements and bytes per NSCC branch, and how the branch
        // would change if the delay sample were the one FIFO queues would have produced.
        std::array<uint64_t, BRANCHES> acks{}, bytes{};
        uint64_t ecn_acks = 0, delay_samples = 0, rts_samples = 0;
        uint64_t noop_fifo_decrease = 0, decrease_fifo_noop = 0, prop_fifo_fair = 0, fair_fifo_prop = 0;
        double delay_ps = 0, fifo_delay_ps = 0; // over delay_samples: ACKs of data packets only
        double nscc_delay_ps = 0;               // delay given to NSCC, over all acks
        uint64_t sends = 0, cwnd_sum = 0, cwnd_max = 0, in_flight_sum = 0;
        // Entry decisions: the first path and score, and how many decisions chose a detour.
        bool routed = false;
        uint64_t goal_flow_id = 0;
        uint32_t path_id = 0, minimal_routes = 0, valiant_routes = 0, rerouted = 0;
        bool scored = false;
        long double priority = 0;
    };

    struct ReturnCell { uint64_t arrivals = 0, trims = 0; };
    static constexpr int kGapBuckets = 16; // log2 of microseconds; 0 = below 1 us
    enum Drained { EMPTIED, BELOW_ECN_MIN, STAYED_CONGESTED, DRAINED_STATES };

    struct Episode { // one busy period: from an arrival at an empty queue until it is empty again
        bool active = false;
        simtime_picosec start = 0, first_trim = 0;
        uint64_t pre_first = 0, pre_rtx = 0, post_first = 0, post_rtx = 0, trim_first = 0, trim_rtx = 0;
        std::vector<std::pair<uint32_t, std::array<uint64_t, 2>>> upstream;
        std::unordered_set<uint32_t> flows;
    };
    struct Window {
        uint64_t index = 0, first = 0, rtx = 0, trim_first = 0, trim_rtx = 0, served = 0, peak = 0;
        double occupancy_ps = 0; // integral of queued bytes over time
        bool any() const { return first || rtx || trim_first || trim_rtx || served || occupancy_ps > 0; }
    };
    struct QueueState {
        uint32_t id = 0;
        std::string name;
        bool fabric = false;
        mem_b ecn_min = 0, occupancy = 0;
        simtime_picosec last_change = 0, last_empty = 0, last_below = 0;
        uint64_t arrivals[2] = {}, trims_arriving[2] = {}, trims_evicted[2] = {}, served[2] = {};
        double wait_ps[2] = {}, fifo_wait_ps[2] = {}, wait_error_ps = 0;
        std::array<uint64_t, kGapBuckets> wait_hist[2] = {};
        Episode episode;
        Window window;
        uint64_t busy_periods = 0, episodes = 0, episode_flows = 0;
        uint64_t pre[2] = {}, post[2] = {}, episode_trims[2] = {};
        double buildup_ps = 0, duration_ps = 0;
        std::array<uint64_t, 3> upstreams_hist{};  // upstreams with >= 20% of build-up arrivals: 1, 2, 3+
        std::array<uint64_t, 4> rtx_share_hist{};  // build-up share of retransmissions: 0, <10%, <50%, >=50%
        std::map<uint32_t, std::array<uint64_t, 2>> upstream_pre;
        ReturnCell returns[DRAINED_STATES][kGapBuckets];
    };

    static void enable(const std::string& prefix, uint32_t window_us, uint32_t sample_every);
    static RtxDiagnosis* get() { return _instance.get(); } // null when off
    ~RtxDiagnosis();

    QueueState& queue(const std::string& name, mem_b ecn_min);
    void arrival(QueueState& q, UecDataPacket& p, simtime_picosec now); // marks p with its return cell
    void trimmed(QueueState& q, const UecDataPacket& p, bool evicted, simtime_picosec now);
    void occupancy(QueueState& q, mem_b bytes, simtime_picosec now);
    // fifo_wait_ps estimates the wait under first-come-first-served order.
    void served(QueueState& q, const UecDataPacket& p, int64_t wait_ps, int64_t fifo_wait_ps, simtime_picosec now);

    FlowState& flow(uint32_t flow_id) { return _flows[flow_id]; } // created by the first send
    FlowState* find(uint32_t flow_id) { // null once the flow has completed
        const auto found = _flows.find(flow_id);
        return found == _flows.end() ? nullptr : &found->second;
    }
    void routed(uint32_t flow_id, uint64_t goal_flow_id, uint32_t path_id, bool valiant, const long double* priority);
    void finished(uint32_t flow_id, uint32_t src, uint32_t dst, uint64_t bytes, uint64_t new_pkts,
                  uint64_t rtx_pkts, uint64_t rtx_rto, const std::array<double, 7>& window_changes);
    void event(const char* what, const UecDataPacket& p, const QueueState* q, int64_t value, simtime_picosec now);

private:
    RtxDiagnosis(const std::string& prefix, uint32_t window_us, uint32_t sample_every);
    void advance(QueueState& q, simtime_picosec now);
    void emit(QueueState& q);
    void close(QueueState& q);
    std::FILE* open(const char* suffix, const char* header);

    static std::unique_ptr<RtxDiagnosis> _instance;
    std::string _prefix;
    simtime_picosec _window_ps;
    uint32_t _sample_every;
    uint64_t _late_trims = 0;
    std::FILE *_flow_file, *_window_file, *_event_file;
    std::vector<std::unique_ptr<QueueState>> _queues;
    std::unordered_map<uint32_t, FlowState> _flows;
};

#endif // RTX_DIAGNOSIS_H
