#ifndef MESSAGELET_RUNTIME_H
#define MESSAGELET_RUNTIME_H

#include <cstdint>
#include <memory>
#include <map>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "measured_work.h"
#include "messagelet_config.h"
#include "flow_routing_config.h"
#include "network_decision.h"
#include "messagelet.h"

class AtlahsDragonflyApi;
class EventOver;
class SendEvent;
class UecSrc;
class graph_node_properties;
class Parser;
class OnlineFctPredictor;

// Boundary between the GOAL scheduler and Dragonfly's HTSim transport.
// Host communication submissions and execution observations enter here;
// this runtime owns all corresponding switch/GRA interactions.
//
// One GOAL send owns one UecSrc and one FlowState. In label mode, UecSrc
// consults this runtime at messagelet boundaries. Transparent mode uses the
// original UEC routing hooks. Both preserve GOAL completion handling.
class MessageletRuntime {
public:
    using RouteInfo = NetworkRoute;
    using Granularity = MessageletConfig::Granularity;

    struct FlowState {
        uint64_t dag_id = 0;
        uint64_t flow_id = 0;
        bool has_flow_id = false;
        uint32_t from = 0;
        uint32_t to = 0;
        uint32_t tag = 0;
        uint64_t flow_size = 0;
        uint64_t original_payload_sent = 0;
        uint64_t messagelet_size = 0;
        Granularity granularity = Granularity::Flow;
        RouteInfo default_route;
        std::vector<RouteInfo> messagelet_routes;
        std::unordered_set<uint64_t> finalized_routes;
        std::unordered_set<uint64_t> route_overrides;
        std::unordered_map<uint64_t, MessageletInfo> messagelets;
    };

    explicit MessageletRuntime(AtlahsDragonflyApi& goal_runtime);

    void submit(const SendEvent& event, graph_node_properties node);
    void eventFinished(const EventOver& event);
    void reportNetworkFlowCompletion(const UecSrc& source, uint64_t start_ps, uint64_t end_ps);
    void reportTaskProgress(uint32_t rank, uint32_t task_offset, bool finished,
                            uint64_t event_time_ns, uint8_t nic);

    void loadConfig(const std::string& filename);
    void loadRoutingConfig(const std::string& filename);
    void loadFlowMetadata(const std::string& filename);
    void validateRoutingComplete() const;
    void initializeGoalGraph(const Parser& parser);
    const MessageletConfig& config() const { return _config; }
    bool transparent() const { return _config.runtime.mode == MessageletConfig::Mode::Transparent; }
    bool entrySwitchRouting() const {
        return _config.runtime.routing_mode == MessageletConfig::RoutingMode::ENTRY_SWITCH;
    }

    uint64_t messageletSize(const UecSrc& source) const;
    Granularity granularity(const UecSrc& source) const;
    uint32_t pathIdForMessagelet(const UecSrc& source, uint64_t messagelet_index);
    const MessageletInfo& messageletInfo(const UecSrc& source, uint64_t messagelet_index);
    // Score of a flow at its sender NIC, see scheduling.nic_order. None for a flow outside the graph.
    std::optional<long double> nicScore(const UecSrc& source);
    static long double randomRank(uint64_t flow_id); // in [0, 1), from the routing seed

    void bindPacket(const UecSrc& source, uint64_t messagelet_index, uint64_t seqno, uint64_t payload_bytes);
    // Cancellation of pre-routing demand only; transport cancellation is owned
    // by the caller. The current GOAL scheduler has no cancellation events.
    void cancelMessageletReady(const UecSrc& source, uint64_t messagelet_index);

    // Replacement affects only messagelets that have not yet been labelled.
    // A null policy restores static/default routing for future messagelets.
    void setNetworkDecision(std::unique_ptr<NetworkDecision> decision);

    // Per-flow policy and inspection hooks for later routing decisions.
    // Changes apply when the next messagelet starts; active labels stay fixed.
    void setGranularity(const UecSrc& source, Granularity granularity, uint64_t size_bytes = 0);
    void setMessageletSize(const UecSrc& source, uint64_t size);
    void setMessageletRoute(const UecSrc& source,
                            uint64_t messagelet_index,
                            RouteInfo route_info);
    const FlowState& flowState(const UecSrc& source) const;

private:
    void registerFlow(UecSrc& source,
                      uint64_t flow_size,
                      uint32_t from,
                      uint32_t to,
                      uint32_t tag,
                      uint64_t dag_id,
                      const FlowRoutingConfig::Entry* routing);
    RouteInfo minimumRoute(uint32_t from, uint32_t to) const;
    RouteInfo valiantRoute(uint32_t from, uint32_t to, uint64_t flow_id) const;
    FlowState& mutableFlowState(const UecSrc& source);
    void reportMessageletReady(const UecSrc& source, uint64_t messagelet_index);
    uint64_t dagId() const { return _config.runtime.dag_id.value_or(_flow_metadata.dag_id.value_or(0)); }
    uint64_t dagForRank(uint32_t rank) const {
        return _flow_metadata.rank_dags.empty() ? dagId() : _flow_metadata.rank_dags.at(rank);
    }

    AtlahsDragonflyApi& _goal_runtime;
    MessageletConfig _config;
    FlowRoutingConfig _routing_config;
    bool _routing_config_loaded = false;
    FlowRoutingConfig _flow_metadata;
    bool _flow_metadata_loaded = false;
    FlowRoutingConfig _graph_identities;
    bool _goal_graph_checked = false;       // the workload is fixed: no further configuration or initialization
    bool _static_graph_initialized = false; // stays false for native runs, which keep no graph
    std::unique_ptr<NetworkDecision> _network_decision;
    std::unordered_map<const UecSrc*, FlowState> _flows;
    uint64_t _decision_index = 0;
    std::map<uint32_t, uint64_t> _rank_progress_versions;
    std::shared_ptr<OnlineFctPredictor> _fct_predictor;
    std::shared_ptr<MeasuredWork> _measured_work; // scheduling.speed_evidence
};

#endif // MESSAGELET_RUNTIME_H
