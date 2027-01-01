// -*- c-basic-offset: 4; indent-tabs-mode: nil -*-
#ifndef DRAGONFLY_H
#define DRAGONFLY_H
#include <ostream>
#include <map>
#include <memory>
#include "group_routing_agent.h"
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include "config.h"
#include "dragonfly_switch.h"
#include "eventlist.h"
#include "logfile.h"
#include "loggers.h"
#include "main.h"
#include "network.h"
#include "pipe.h"
#include "randomqueue.h"
#include "switch.h"
#include "topology.h"
#include "traffic_planner.h"

// Dragonfly parameters
//  p = number of hosts per switch
//  a = number of switches per group
//  h = number of links used to connect to other groups
//
//  Dragonfly parameters a, p, and h can have any value
//  To balance channel load on load-balanced traffic: a = 2p = 2h; p = h;

#ifndef QT
#define QT
typedef enum {UNDEFINED, RANDOM, ECN, COMPOSITE, PRIORITY,
              CTRL_PRIO, FAIR_PRIO, LOSSLESS, LOSSLESS_INPUT, LOSSLESS_INPUT_ECN,
              COMPOSITE_ECN, COMPOSITE_ECN_LB, SWIFT_SCHEDULER, ECN_PRIO, AEOLUS, AEOLUS_ECN} queue_type;
#endif

class DragonflyTopology : public Topology {
public:
    std::vector<Switch*> switches;

    std::vector<std::vector<Pipe*>> pipes_host_switch;
    std::vector<std::vector<Pipe*>> pipes_switch_switch;
    std::vector<std::vector<Pipe*>> pipes_switch_host;

    std::vector<std::vector<Queue*>> queues_host_switch;
    std::vector<std::vector<Queue*>> queues_switch_switch;
    std::vector<std::vector<Queue*>> queues_switch_host;

    DragonflyTopology(queue_type queue_type,
                      mem_b queue_size,
                      QueueLoggerFactory* logger_factory,
                      EventList* event_list);

    void construct_topology(uint32_t p, uint32_t a, uint32_t h);
    void load_topology(std::string path);

    virtual std::vector<const Route*>* get_bidir_paths(uint32_t src, uint32_t dest, bool reverse);
    virtual std::vector<uint32_t>* get_neighbours(uint32_t src) { return NULL; };

    uint32_t no_of_nodes() const override { return _no_hosts; }

    uint32_t get_host_switch(uint32_t src) { return (src / _p); }
    GroupRoutingAgent& groupRoutingAgent(uint32_t group) { return *_group_agents.at(group); }
    // Every group receives every report at once, so all views always agree. share_progress keeps one
    // view for all groups instead of a copy each. It requires that no group reacts to single
    // reports, i.e. no demand policy (Soft Claim).
    void initializeGraStaticGraphs(std::vector<GraStaticGraph::Dag> dags, bool share_progress = false,
                                   GraStaticGraph::Work work = GraStaticGraph::Work::PATH);
    void enablePriorityDequeue();
    // routing.traffic_plan: spreads the bytes of the static graph over the network, see TrafficPlanner; null when off.
    void planTrafficOfStaticGraph(TrafficPlanner::Scope scope = TrafficPlanner::Scope::JOB, simtime_picosec delay = 0);
    TrafficPlanner* trafficPlanner() const { return _traffic_planner.get(); }
    // scheduling.speed_evidence: shared by the GRAs of all groups; the caller reports the flows that end.
    std::shared_ptr<MeasuredWork> measureWork(double evidence);
    // Of the ways from one switch to another, in the order of DragonflySwitch::waysTo(); nullptr without a plan or without
    // traffic between them.
    const std::vector<double>* plannedShares(uint32_t src_switch, uint32_t dst_switch) const {
        const auto* shares = _traffic_planner ? _traffic_planner->shares({src_switch, dst_switch}) : nullptr;
        return shares ? shares->get() : nullptr;
    }
    void reportHostProgress(uint32_t host, const GraProgressReport& report);
    uint32_t get_p() { return _p; }
    uint32_t get_a() { return _a; }
    uint32_t get_h() { return _h; }
    uint32_t get_no_groups() { return _no_groups; }
    uint32_t get_no_hosts() { return _no_hosts; }

    uint32_t get_group_switch(uint32_t src_group, uint32_t dst_group);
    uint32_t get_target_switch(uint32_t src_switch, uint32_t global_link);

    simtime_picosec get_max_rtt(DragonflySwitch::RoutingStrategy routing_strategy,
                                uint32_t data_packet_size,
                                uint32_t ack_packet_size);
    linkspeed_bps get_linkspeed();
    std::string get_link_latencies();

    static void set_ecn(bool enable_ecn, mem_b ecn_low, mem_b ecn_high) {
        _enable_ecn = enable_ecn;
        _ecn_low = ecn_low;
        _ecn_high = ecn_high;
    }

    static double _fail_percentage;
    static int _fail_packet_rate;

private:
    std::vector<std::unique_ptr<GroupRoutingAgent>> _group_agents;
    bool _shared_progress = false;
    std::unique_ptr<TrafficPlanner> _traffic_planner;
    void init_group_agents();
    uint32_t _p, _a, _h;
    mem_b _queue_size;
    QueueLoggerFactory* _logger_factory;
    EventList* _event_list;
    queue_type _queue_type;
    uint32_t _no_groups, _no_switches, _no_hosts;

    void init_link_latencies();
    void init_pipes_queues();
    void init_network();

    inline void set_link_latency(uint32_t src_switch, uint32_t dst_switch, simtime_picosec latency);
    inline simtime_picosec get_link_latency(uint32_t src_switch, uint32_t dst_switch);

    Queue* alloc_host_queue(QueueLogger* queue_logger, linkspeed_bps linkspeed);
    Queue* alloc_switch_queue(QueueLogger* queue_logger,
                              linkspeed_bps linkspeed,
                              mem_b queue_size,
                              bool is_failing);

    std::vector<std::unordered_map<uint32_t, simtime_picosec>> _link_latencies;

    static bool _enable_ecn;
    static mem_b _ecn_low;
    static mem_b _ecn_high;

    static linkspeed_bps _link_speed_global;
    static linkspeed_bps _link_speed_local;
    static linkspeed_bps _link_speed_host;

    static simtime_picosec _link_latency_global;
    static simtime_picosec _link_latency_local;
    static simtime_picosec _link_latency_host;

    static simtime_picosec _switch_latency;
};

#endif
