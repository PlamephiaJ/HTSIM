#ifndef ATLAHS_HTSIM_API_H
#define ATLAHS_HTSIM_API_H

#include "atlahs_api.h"
#include <iostream>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include "compute_event.h"
#include "null_event.h"
#include "atlahs_event.h"
#include "rank_placement.h"

// Forward declarations
class EventList;
class UecRtxTimerScanner;
class FatTreeTopology;
class FatTreeTopologyCfg;
class LogSimInterface;
class EventOver;
class EqdsPullPacer;
class EqdsNIC;
class NdpPullPacer;
class UecNIC;
class UecPullPacer;
class UecMultipath;
class Parser;
//class ComputeEvent;

// Added FlowInfo class
class FlowInfo {
public:
    // Default constructor
    FlowInfo() 
        : flowStartTime(0), flowEndTime(0), completionTime(0), flowSize(0), numNacks(0), finalCwnd(0) 
    {}

    // Parameterized constructor
    FlowInfo(simtime_picosec start, simtime_picosec end, simtime_picosec completion,
                uint64_t size, uint64_t nacks, uint64_t cwnd)
        : flowStartTime(start), flowEndTime(end), completionTime(completion),
            flowSize(size), numNacks(nacks), finalCwnd(cwnd)
    {}

    simtime_picosec flowStartTime;
    simtime_picosec flowEndTime;
    simtime_picosec completionTime;
    uint64_t flowSize;
    uint64_t numNacks;
    uint64_t finalCwnd;
};

class AtlahsHtsimApi : public AtlahsApi {
public:
    enum class GoalRankMapping {
        GpuRank,
        UniqueNic,
    };

    AtlahsHtsimApi() = default;
    virtual ~AtlahsHtsimApi() = default;
    
    virtual void Send(const SendEvent &event, graph_node_properties node) override;
    virtual void Recv(const RecvEvent &event) override;
    virtual void Calc(const ComputeAtlahsEvent &event) override;
    virtual void Setup() override;
    virtual void EventFinished(const EventOver &event) override;
    virtual void initializeGoalGraph(const Parser&) {}
    virtual void reportTaskProgress(uint32_t rank, uint32_t task_offset, bool finished,
                                    uint64_t event_time_ns, uint8_t nic) {}

    // Getter and setter for EventList
    void setEventList(EventList* eventlist) { _eventlist = eventlist; }
    EventList* getEventList() const { return _eventlist; }
    
    // Getter and setter for UecRtxTimerScanner
    void setUecRtxScanner(UecRtxTimerScanner* scanner) { _uecRtxScanner = scanner; }
    UecRtxTimerScanner* getUecRtxScanner() const { return _uecRtxScanner; }
    
    // Getter and setter for FatTreeTopology
    void setTopology(FatTreeTopology* topo) { _topo = topo; }
    FatTreeTopology* getTopology() const { return _topo; }

    // Getter and setter for FatTreeTopology Cfg
    void setTopologyCfg(FatTreeTopologyCfg* topo) { _topo_cfg = topo; }
    FatTreeTopologyCfg* getTopologyCfg() const { return _topo_cfg; }

    // Getter and setter for LogSimInterface
    void setLogSimInterface(LogSimInterface* logsim_interface) { _logsim_interface = logsim_interface; }
    LogSimInterface* getLogSimInterface() const { return _logsim_interface; }

    // Getter and setter for ComputeEvent
    void setComputeEvent(ComputeEvent* compute_event) { 
        compute_events_handler = compute_event; 
        compute_events_handler->set_compute_over_hook(
            std::bind(&AtlahsHtsimApi::compute_over_intermediate, this, std::placeholders::_1));
    }
    ComputeEvent* getComputeEvent() const { return compute_events_handler; }

    void setNullEvent(NullEvent* Null_event) { 
        null_events_handler = Null_event; 
        null_events_handler->set_null_over_hook(
            std::bind(&AtlahsHtsimApi::null_over_intermediate, this, std::placeholders::_1));
    }
    NullEvent* getNullEvent() const { return null_events_handler; }


    void compute_over_intermediate(int i) {
        EventOver event;
        event.event_type = AtlahsEventType::COMPUTE_EVENT_OVER;
        this->EventFinished(event);
        return;
    }


    void null_over_intermediate(int i) {
        EventOver event;
        event.event_type = AtlahsEventType::COMPUTE_EVENT_OVER;
        this->EventFinished(event);
        return;
    }

    void setSenderCwnd(int cwnd) { sender_cwnd = cwnd; }
    int getSenderCwnd() const { return sender_cwnd; }
    
    void setSenderRtt(int rtt) { sender_rtt = rtt; }
    int getSenderRtt() const { return sender_rtt; }
    
    void setSenderBdp(int bdp) { sender_bdp = bdp; }
    int getSenderBdp() const { return sender_bdp; }

    void setNumberNic(int nic) { number_nics = nic; }
    int getNumberNic() const { return number_nics; }

    void setGoalRankMapping(GoalRankMapping mapping) { goal_rank_mapping = mapping; }
    // Overrides the layout inferred from the GOAL header. GpuRank on a file with
    // several NICs per rank places all of a rank's NICs on one host (shared access).
    void forceGoalRankMapping(GoalRankMapping mapping) { forced_rank_mapping = mapping; }
    GoalRankMapping getGoalRankMapping() const { return goal_rank_mapping; }

    void setGoalRankMappingFromBinaryHeader(uint32_t rank_count, int cpu_count, int nic_count) {
        setNumberNic(nic_count);

        // The binary GOAL format does not store the generator version. Infer
        // the layout from the parsed schedule header instead: V1 unique-nic
        // files keep ranks at node granularity and use several NICs per rank,
        // while V2 files keep ranks at GPU/HTSIM-node granularity.
        const bool looks_like_v2_gpu_rank =
            nic_count == 1 ||
            (nic_count == 2 && rank_count > static_cast<uint32_t>(nic_count) && cpu_count <= 8);
        goal_rank_mapping = forced_rank_mapping.value_or(
            looks_like_v2_gpu_rank ? GoalRankMapping::GpuRank : GoalRankMapping::UniqueNic);

        if (rank_placement) {
            const uint64_t effective_rank_count =
                usesUniqueNicRankMapping()
                    ? static_cast<uint64_t>(rank_count) * static_cast<uint64_t>(nic_count)
                    : rank_count;
            if (effective_rank_count > UINT32_MAX) {
                throw std::runtime_error("Effective GOAL rank count exceeds placement limits");
            }
            if (!rank_placement_topology_set) {
                throw std::logic_error("Rank placement topology dimensions were not configured");
            }
            rank_placement->resolveAndValidate(static_cast<uint32_t>(effective_rank_count),
                                               placement_hosts_per_switch,
                                               placement_switches_per_group,
                                               placement_group_count);
        }
    }

    bool usesUniqueNicRankMapping() const {
        return goal_rank_mapping == GoalRankMapping::UniqueNic;
    }

    const char* getGoalRankMappingName() const {
        switch (goal_rank_mapping) {
            case GoalRankMapping::UniqueNic:
                return "unique-nic";
            case GoalRankMapping::GpuRank:
                return "gpu-rank";
        }
        return "unknown";
    }

    void setNumberNacks(int nacks) { number_of_nacks += nacks; }
    uint64_t getNumberNacks() const { return number_of_nacks; }

    simtime_picosec getGlobalTimePs() const { return _eventlist->now(); }
    simtime_picosec getGlobalTimeNs() const { return _eventlist->now() / 1000; }

    void loadRankPlacement(const std::string& filename) {
        rank_placement = RankPlacement::loadFromFile(filename);
    }

    void setRankPlacementTopology(uint32_t hosts_per_switch,
                                  uint32_t switches_per_group,
                                  uint32_t group_count) {
        placement_hosts_per_switch = hosts_per_switch;
        placement_switches_per_group = switches_per_group;
        placement_group_count = group_count;
        rank_placement_topology_set = true;
    }

    bool hasRankPlacement() const { return rank_placement.has_value(); }

    int getHtsimNodeNumber(int lgs_host, int lgs_nic) const {
        const uint32_t effective_rank = usesUniqueNicRankMapping()
                                            ? lgs_host * number_nics + lgs_nic
                                            : lgs_host;
        return rank_placement ? rank_placement->hostForRank(effective_rank) : effective_rank;
    }

    linkspeed_bps linkspeed; // TO DO
    int linkspeed_gbps = 100; // TO DO
    double htsim_G; // TO DO
    int total_nodes; // TO DO
    bool send_done_return_control = false; // TO DO
    std::vector<FlowInfo> flowInfos;
    bool print_stats_flows = false;

    std::vector<UecNIC*> uec_nics; // TO DO
    std::vector<UecPullPacer*> uec_pacers; // TO DO
    uint64_t cwnd_b = 0; // TO DO

    // Generate Setter and getter for multipathing
    // Replace single-instance setter with a factory to create a new instance per flow
    void setMultipathFactory(std::function<std::unique_ptr<UecMultipath>()> f) { mp_factory = std::move(f); }

protected:
    std::unique_ptr<UecMultipath> createMultipath() {
        if (!mp_factory) {
            throw std::logic_error("Multipath factory not set");
        }
        return mp_factory();
    }

private:
    EventList* _eventlist = nullptr;
    UecRtxTimerScanner* _uecRtxScanner = nullptr;
    FatTreeTopology* _topo = nullptr;
    FatTreeTopologyCfg* _topo_cfg = nullptr;
    LogSimInterface* _logsim_interface = nullptr;
    ComputeEvent *compute_events_handler = nullptr;
    NullEvent *null_events_handler = nullptr;

    // LGS Specific
    int number_nics = 1;
    GoalRankMapping goal_rank_mapping = GoalRankMapping::GpuRank;
    std::optional<GoalRankMapping> forced_rank_mapping;
    std::optional<RankPlacement> rank_placement;
    uint32_t placement_hosts_per_switch = 0;
    uint32_t placement_switches_per_group = 0;
    uint32_t placement_group_count = 0;
    bool rank_placement_topology_set = false;

    // EQDS Specific 
    vector<EqdsPullPacer*> pacersEQDS;
    vector<EqdsNIC*> nics;
    int initial_cwnd = 100000000;

    // NDP Specific
    vector<NdpPullPacer*> pacersNDP;

    // Sender Specific
    int sender_cwnd = 0;
    int sender_rtt = 0;
    int sender_bdp = 0;

    // Networking Stats
    uint64_t number_of_nacks = 0;

    // Specific MP
    std::function<std::unique_ptr<UecMultipath>()> mp_factory = nullptr;
};

#endif // ATLAHS_HTSIM_API_H
