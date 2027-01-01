// -*- c-basic-offset: 4; indent-tabs-mode: nil -*-
#ifndef _DRAGONFLY_SWITCH_H
#define _DRAGONFLY_SWITCH_H

#include <random>
#include <functional>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include "callback_pipe.h"
#include "switch.h"
#include "messagelet_config.h"
#include "network_decision.h"
#include "messagelet.h"

class DragonflyTopology;
class UecDataPacket;

class DragonflySwitch : public Switch {
public:
    enum SwitchType { NONE = 0, GENERAL = 1 };
    enum RoutingStrategy { MINIMAL = 0, VALIANT = 1, UGAL_L = 2, SOURCE = 3, ENTRY_SWITCH = 4, UGAL_G = 5 };

    DragonflySwitch(EventList& event_list,
                    std::string name,
                    SwitchType type,
                    uint32_t id,
                    simtime_picosec delay,
                    DragonflyTopology* topo);

    virtual void receivePacket(Packet& pkt);
    virtual Route* getNextHop(Packet& pkt, BaseQueue* ingress_port);
    virtual void addHostPort(int addr, int flowid, PacketSink* transport_port);
    virtual void permute_paths(vector<FibEntry*>* uproutes);
    virtual uint32_t getType() { return _type; }

    struct UgalDecision {
        uint32_t next_min = 0;
        uint32_t next_val = 0;
        uint32_t next_switch = 0;
        uint32_t second_switch = 0;
        mem_b q_min = 0;
        mem_b q_val = 0;
        uint32_t h_min = 0;
        uint32_t h_val = 0;
        bool compared = false;
        bool use_valiant = false;
        // Egress-aware decisions only: non-minimal candidates evaluated, and the
        // 1-based evaluation index of the cheapest one (pressure call order).
        uint32_t candidates = 0;
        uint32_t val_index = 0;
    };

    // Shared by per-packet UGAL_L and messagelet network decisions. Uses this
    // switch's RNG (seed 33 by default) and live local egress queue sizes.
    using PressureQuery = std::function<double(uint32_t first, uint32_t second)>;
    UgalDecision ugalDecision(uint32_t src_switch, uint32_t dst_switch,
                              const PressureQuery& pressure = {});
    // Demand prediction must not consume the actual routing RNG sequence.
    UgalDecision previewUgalDecision(uint32_t src_switch, uint32_t dst_switch,
                                     const PressureQuery& pressure);
    // Entry-switch commitment decisions between groups: compare the minimal path with
    // up to `candidates` distinct non-minimal global egresses of the source group
    // (all of them when `candidates` reaches their count). Each candidate leaves the
    // group through its egress and then routes minimally; cost = pressure * hops,
    // and the cheapest candidate replaces minimal only when strictly cheaper.
    // Sampling uses a dedicated RNG, so the native UGAL sequence is untouched.
    UgalDecision egressUgalDecision(uint32_t src_switch, uint32_t dst_switch,
                                    const PressureQuery& pressure, uint32_t candidates);
    // UGAL-G (Kim et al., ISCA 2008), decided once per packet at the source switch: compare
    // the minimal path with one random non-minimal one by hop count times the queue of
    // the global channel each uses, wherever in the source group that channel attaches.
    // Reading other switches' queues has no delay: an idealised baseline, not a protocol.
    UgalDecision globalUgalDecision(uint32_t src_switch, uint32_t dst_switch);
    // routing.live_packets: path label of the cheapest way from this switch to dst_switch, see live_hops for the
    // cost. The ways: minimal; through every other global link of this group, minimal after it; within a
    // group, through every third switch. F = max over the way's queues in this group of the bytes that
    // matter to this packet (BaseQueue::queuesizeFor) and those in the delay pipe of the queue's switch: a full
    // queue anywhere trims, however short the others are. Queues of other groups are not read.
    // routing.live_queue "whole": F counts all bytes. planned (routing.traffic_plan): F is at least what this switch has
    // sent to dst_switch on the way beyond its share. The packet is added to its way.
    uint32_t liveWay(uint32_t dst_switch, const Packet& packet, bool planned = false);

    static void set_config(RoutingStrategy routing_strategy,
                           bool trim_disable,
                           uint16_t trim_size) {
        _routing_strategy = routing_strategy;
        _trim_disable = trim_disable;
        _trim_size = trim_size;
    }
    static uint16_t get_trim_disable() { return _trim_disable; }
    static uint16_t get_trim_size() { return _trim_size; }
    static RoutingStrategy get_routing_strategy() { return _routing_strategy; }
    // Set before constructing switches; preserve HTSim's default seed 33.
    static void set_routing_seed(uint32_t seed) { _routing_seed = seed; }
    static void configureEntryRouting(const MessageletConfig& config) { _entry_config = config; }
    // scheduling.priority_source "file": the score of every flow, by its ID in the workload DAG.
    static long double randomPriority(const MessageletKey& key);
    static void loadFlowScores(const std::string& path);
    // The links of every way from this switch to another one, also those of other groups; in the order of waysTo().
    std::vector<std::vector<const BaseQueue*>> linksTo(uint32_t dst_switch);

private:
    SwitchType _type;
    DragonflyTopology* _topo;
    uint32_t _a;
    uint32_t _h;
    uint32_t _no_groups;

    Pipe* _pipe;
    std::vector<std::pair<simtime_picosec, uint64_t>> _list_sent;
    std::unordered_map<Packet*, bool> _packets;
    // queues: those of the own group, the only ones that are read. others: the rest of the way, known by number only.
    struct Way { uint32_t path_id; std::vector<BaseQueue*> queues; uint32_t hops; mem_b delay; std::vector<const BaseQueue*> others; };
    std::unordered_map<uint32_t, std::vector<Way>> _ways; // by destination switch, the minimal way first
    const std::vector<Way>& waysTo(uint32_t dst_switch);
    // routing.traffic_plan: what was sent beyond the shares, resent bytes again, by destination switch and in the order of
    // waysTo(). One account for all flows, as the plan is for all of them: with one per flow, each flow may exceed a share
    // by as much as a queue holds, always on the same ways, and that adds up without limit. For the same reason the
    // account goes on when the plan changes: what was beyond the last plan is kept, only new bytes count with the new one.
    struct Account {
        std::shared_ptr<const std::vector<double>> shares;
        std::vector<uint64_t> sent;  // with these shares
        std::vector<double> beyond;  // before
        uint64_t total() const;
        void follow(const std::shared_ptr<const std::vector<double>>& next);
    };
    std::unordered_map<uint32_t, Account> _accounts;
    // routing.dag_ways: the way on which `bytes` more bytes of the packet's flow arrive first, and when that is
    // in ns; `only`: that of this path label.
    struct Arrival { long double time; const Way* way; };
    Arrival dagWay(uint32_t dst_switch, const UecDataPacket& packet, uint64_t bytes, const uint32_t* only = nullptr);
    void routeByDeadline(UecDataPacket& packet);
    // Bytes routed to a queue that still wait in the delay pipe of its switch; kept with live_packets and dag_ways only.
    static std::unordered_map<const BaseQueue*, mem_b> _in_pipe;

    std::mt19937 _generator;
    std::mt19937 _egress_generator;
    std::uniform_int_distribution<> _dist_a;
    std::uniform_int_distribution<> _dist_h;

    std::unordered_set<uint32_t> _neighbours;
    std::unordered_map<uint32_t, FibEntry*> _fib_entries;

    uint32_t get_next_switch_minimal(uint32_t this_switch, uint32_t dst_switch);
    uint32_t get_next_switch_valiant(uint32_t this_switch,
                                     uint32_t src_switch,
                                     uint32_t dst_switch);
    uint32_t get_next_switch_ugal_g(Packet& pkt, uint32_t src_switch, uint32_t dst_switch);
    uint32_t get_next_switch_source(uint32_t this_switch,
                                    uint32_t src_switch,
                                    uint32_t dst_switch,
                                    uint32_t hop_one_switch,
                                    uint32_t hop_two_switch);
    FibEntry* get_fib_entry(uint32_t next_switch);

    static bool _trim_disable;
    static uint16_t _trim_size;
    static RoutingStrategy _routing_strategy;
    static uint32_t _routing_seed;
    static MessageletConfig _entry_config;
    std::unique_ptr<NetworkDecision> _entry_decision;
    struct EntryRoute {
        NetworkRoute route;
        MessageletMeta meta;
        uint32_t src, dst;
        uint64_t transport_flow_id;
        std::optional<long double> service_priority;
        uint64_t work_version = 0; // of the MeasuredWork behind service_priority
    };
    std::map<MessageletKey, EntryRoute> _entry_routes;
    static std::unordered_map<uint64_t, double> _flow_scores;
    // The score of a flow whose scheduling.priority_source is not "strategy".
    long double diagnosticPriority(const MessageletInfo& info) const;
    void routeEntryPacket(Packet& packet);
};

#endif
