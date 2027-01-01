#ifdef NDEBUG
#undef NDEBUG
#endif

#include <cassert>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <set>
#include <memory>
#include <map>
#include <stdexcept>
#include <vector>
#include <unistd.h>

#include "network_decision.h"
#include "online_fct_predictor.h"
#include "compositequeue.h"
#include "atlahs_dragonfly_api.h"
#include "logsim-interface.h"
#include "datacenter/dragonfly_topology.h"
#include "messagelet_runtime.h"
#include "uec.h"
#include "uec_mp.h"

namespace {
class SizedQueue : public Queue {
public:
    SizedQueue(EventList& events, mem_b bytes)
        : Queue(speedFromGbps(200), 1000000, events, nullptr), bytes(bytes) {}
    mem_b queuesize() const override { return bytes; }
    mem_b bytes;
};

void checkUgalCosts() {
    auto& events = EventList::getTheEventList();
    DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
    topology.construct_topology(2, 4, 2);
    // Independent switch objects restart HTSim's seed-33 candidate sequence.
    // Src switch 0 reaches dst switch 12 through local switch 1 in three
    // hops. Its first random Valiant choice is global switch 11.
    SizedQueue min_queue(events, 0);
    SizedQueue val_queue(events, 0);
    topology.queues_switch_switch[0][1] = &min_queue;
    topology.queues_switch_switch[0][11] = &val_queue;
    auto decide = [&]() {
        DragonflySwitch source(events, "test", DragonflySwitch::GENERAL, 0, 0, &topology);
        return source.ugalDecision(0, 12);
    };
    const auto idle = decide();
    assert(idle.compared && idle.next_min == 1 && idle.next_val == 11);
    assert(idle.h_min == 3 && idle.h_val > idle.h_min);
    assert(!idle.use_valiant && idle.next_switch == 1);

    min_queue.bytes = 1000;
    const auto congested = decide();
    assert(congested.use_valiant && congested.next_switch == 11);
    assert(topology.queues_switch_switch[11][congested.second_switch] != nullptr);

    // A smaller queue alone does not justify the longer path. Exercise both
    // sides of the hop-weighted boundary and the nonzero equal-cost case.
    min_queue.bytes = idle.h_val * 100;
    val_queue.bytes = idle.h_min * 100;
    assert(!decide().use_valiant);
    min_queue.bytes++;
    assert(decide().use_valiant);
    min_queue.bytes -= 2;
    assert(!decide().use_valiant);

    // Policy encoding freezes the very same candidate used for hop counting.
    min_queue.bytes = 1000;
    val_queue.bytes = 0;
    UgalLNetworkDecision policy;
    const auto route = policy.decide({topology, 0, 24, 7, 100000, 8192, 0});
    assert(route.description == "valiant");
    assert(route.path_id == (congested.next_switch << 16 | congested.second_switch));
    assert(route.log_info.at("q_min_bytes") == "1000");
    assert(policy.decide({topology, 0, 1, 7, 100000, 8192, 1}).path_id == 0);

    // Walk a seeded sequence in lockstep with a separate HTSim switch. This
    // covers sampling a second/global hop after a local Valiant first hop.
    DragonflySwitch reference(events, "reference", DragonflySwitch::GENERAL, 0, 0, &topology);
    DragonflySwitch actual(events, "actual", DragonflySwitch::GENERAL, 0, 0, &topology);
    auto* original_source = topology.switches[0];
    topology.switches[0] = &actual;
    bool saw_local_valiant = false;
    for (unsigned index = 0; index < 64; ++index) {
        const auto expected = reference.ugalDecision(0, 12);
        const auto selected = policy.decide({topology, 0, 24, 7, 100000, 8192, index});
        assert(selected.path_id == (expected.next_switch << 16 | expected.second_switch));
        if (expected.use_valiant && expected.next_switch < topology.get_a()) {
            saw_local_valiant = true;
            assert(expected.second_switch >= topology.get_a());
            assert(topology.queues_switch_switch[expected.next_switch][expected.second_switch]);
        }
    }
    assert(saw_local_valiant);
    topology.switches[0] = original_source;

    // Exercise the no-comparison fast path with a == 1, h == 1.
    DragonflyTopology tiny(COMPOSITE, 1000000, nullptr, &events);
    tiny.construct_topology(2, 1, 1);
    auto* source = static_cast<DragonflySwitch*>(tiny.switches[0]);
    const auto same_candidate = source->ugalDecision(0, 1);
    assert(!same_candidate.compared && !same_candidate.use_valiant);
    assert(same_candidate.next_min == same_candidate.next_val);
    assert(policy.decide({tiny, 0, 2, 7, 4096, 4096, 0}).path_id == (1u << 16));

    // Two-switch same-group traffic must terminate, including nonzero groups.
    DragonflyTopology pair(COMPOSITE, 1000000, nullptr, &events);
    pair.construct_topology(2, 2, 1);
    assert(policy.decide({pair, 4, 6, 7, 4096, 4096, 0}).path_id == (3u << 16));
}

void checkGroupCommitments() {
    auto& events = EventList::getTheEventList();
    events.setEndtime(1); // admission-only test: do not schedule queue departures
    DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
    topology.construct_topology(2, 4, 2);
    auto& gra = topology.groupRoutingAgent(0);
    const GroupRoutingAgent::Corridor corridor{1, 14};
    assert(gra.corridorForRoute(0, 24, (1u << 16) | 14u) == corridor);
    assert(!gra.corridorForRoute(0, 2, 1u << 16));
    PacketFlow first(nullptr), second(nullptr);
    const GroupRoutingAgent::Messagelet m1{0, first.flow_id(), 0}, m2{0, second.flow_id(), 0};
    gra.commit(m1, corridor, 8192);
    gra.commit(m2, corridor, 4096);
    gra.bindPacket(m1, 0, 4096);
    gra.bindPacket(m1, 1, 4096);
    gra.bindPacket(m2, 0, 4096);
    assert(gra.query(corridor).r_bytes == 12288);
    assert(gra.snapshot().messagelets.size() == 2);
    // The source has an empty local queue while the commitment belongs to
    // switch 1's global queue: exercise the a > 1 mapping explicitly.
    UgalLNetworkDecision aware(true, 1.0);
    const auto selected = aware.decide({topology, 0, 24, 7, 8192, 8320, 0});
    assert(selected.description == "valiant");
    assert(selected.log_info.at("r_min_bytes") == "12288");
    assert(selected.log_info.at("min_egress_switch") == "1");
    auto& queue = *static_cast<CompositeQueue*>(topology.queues_switch_switch[1][14]);
    Route route;
    auto packet = [&](PacketFlow& flow, uint64_t seq, bool retransmit = false) {
        return UecDataPacket::newpkt(flow, route, seq, 4160,
            retransmit ? UecDataPacket::DATA_RTX : UecDataPacket::DATA_PULL, 0, 24);
    };
    queue.set_fail_rate(0);
    queue.receivePacket(*packet(first, 0)); // dropped before admission
    assert(gra.remaining(m1) == 8192);
    queue.set_fail_rate(100000);
    auto* trimmed = packet(first, 0);
    trimmed->strip_payload(64);
    queue.receivePacket(*trimmed); // header admission does not consume payload
    assert(gra.remaining(m1) == 8192);
    queue.receivePacket(*packet(first, 0, true)); // first successful data entry
    assert(gra.remaining(m1) == 4096);
    queue.receivePacket(*packet(first, 0, true)); // repeated retransmit is free
    assert(gra.remaining(m1) == 4096);
    queue.receivePacket(*packet(second, 0)); // same seqno, different flow
    assert(gra.query(corridor).r_bytes == 4096);
    queue.receivePacket(*packet(first, 1));
    assert(gra.query(corridor).r_bytes == 0 && gra.remaining(m1) == 0);
    assert(gra.snapshot().messagelets.empty());
    // Already-admitted data must not reappear in R after later trimming.
    assert(gra.snapshot().version == 5); // two commits, three unique admissions
    // Packet records are dropped with a finished messagelet. A late copy, and a rerouted
    // retransmission binding again, must still change nothing.
    queue.receivePacket(*packet(first, 0, true));
    gra.bindPacketOnce(m1, 0, 4096);
    queue.receivePacket(*packet(first, 0, true));
    assert(gra.query(corridor).r_bytes == 0 && gra.snapshot().version == 5);
    // Two messagelets of one flow: finishing the first keeps the records of the second.
    PacketFlow shared(nullptr);
    const GroupRoutingAgent::Messagelet part0{0, shared.flow_id(), 0}, part1{0, shared.flow_id(), 1};
    gra.commit(part0, corridor, 4096);
    gra.commit(part1, corridor, 4096);
    gra.bindPacketOnce(part0, 0, 4096);
    gra.bindPacketOnce(part1, 1, 4096);
    queue.receivePacket(*packet(shared, 0));
    assert(gra.remaining(part0) == 0 && gra.remaining(part1) == 4096);
    queue.receivePacket(*packet(shared, 0, true));
    assert(gra.remaining(part1) == 4096);
    queue.receivePacket(*packet(shared, 1));
    assert(gra.remaining(part1) == 0 && gra.query(corridor).r_bytes == 0);
    events.setEndtime(0);
}

void checkGrowingModularVector() {
    GrowingModularVector<uint8_t, 1024> growing(7);
    ModularVector<uint8_t, 1024> fixed(7);
    assert(growing.allocated() == 0);
    growing[3] = fixed[3] = 1;
    assert(growing.allocated() == 64);
    growing[200] = fixed[200] = 2;
    assert(growing.allocated() == 256);
    growing[1024 + 5] = fixed[1024 + 5] = 3; // sequence numbers wrap around
    assert(growing.allocated() == 256);
    growing[4294967295u] = fixed[4294967295u] = 4;
    assert(growing.allocated() == 1024);
    for (unsigned i = 0; i < 4096; ++i) assert(growing[i] == fixed[i]);
}

// p4a2h2 (5 groups): host 4 on SW1 sends to host 12 on SW3. Minimal is SW1 -> SW0 -> SW3,
// leaving group 0 on SW0 -> SW3. Group 0's other global egresses are SW0 -> SW5 (shares the
// minimal first hop, 4 hops), SW1 -> SW6 (4 hops) and SW1 -> SW8 (2 hops: SW8 -> SW3).
void checkEgressCandidates() {
    auto& events = EventList::getTheEventList();
    events.setEndtime(1); // admission-only test: do not schedule queue departures
    using Corridor = GroupRoutingAgent::Corridor;
    const Corridor min_c{0, 3}, shared{0, 5}, own6{1, 6}, own8{1, 8};
    std::vector<std::unique_ptr<PacketFlow>> flows;
    // A fresh topology per scenario; R (alpha = 1) sets each egress's pressure.
    auto scenario = [&](std::map<Corridor, uint64_t> r, uint32_t k, uint32_t decisions = 1) {
        auto topology = std::make_unique<DragonflyTopology>(COMPOSITE, 1000000, nullptr, &events);
        topology->construct_topology(4, 2, 2);
        auto& gra = topology->groupRoutingAgent(0);
        for (const auto& [c, bytes] : r) {
            flows.push_back(std::make_unique<PacketFlow>(nullptr));
            gra.commit({0, flows.back()->flow_id(), 0}, c, bytes);
        }
        UgalLNetworkDecision policy(true, 1.0, std::nullopt, k);
        std::vector<std::pair<NetworkRoute, Corridor>> out;
        for (uint32_t i = 0; i < decisions; ++i) {
            auto route = policy.decide({*topology, 4, 12, 7, 4096, 4096, i});
            const auto c = *gra.corridorForRoute(4, 12, route.path_id);
            out.emplace_back(std::move(route), c);
        }
        return out;
    };
    const uint64_t busy = 100 * 1024;

    // The shared-first-hop egress wins once it is a candidate (all three compared).
    auto all = scenario({{min_c, busy}, {own6, busy}, {own8, busy}}, 3).at(0);
    assert(all.first.description == "valiant" && all.second == shared);
    assert(all.first.path_id == ((0u << 16) | 5u));
    assert(all.first.log_info.at("valiant_candidates") == "3");
    assert(all.first.log_info.at("val_egress_switch") == "0" && all.first.log_info.at("val_remote_switch") == "5");
    assert(all.first.log_info.at("h_min") == "2" && all.first.log_info.at("h_val") == "4");
    // K larger than the candidate set means "all".
    assert(scenario({{min_c, busy}, {own6, busy}, {own8, busy}}, 100).at(0).second == shared);

    // HTSim's native candidate never reaches SW0 -> SW5 from SW1 (same first hop).
    for (const auto& [route, c] : scenario({{min_c, busy}, {own6, busy}, {own8, busy}}, 0, 64))
        assert(!(c == shared));

    // Reversed pressure and all-equal cost both keep minimal (ties choose minimal).
    auto reversed = scenario({{shared, busy}, {own6, busy}, {own8, busy}}, 3).at(0);
    assert(reversed.first.description == "minimum" && reversed.second == min_c);
    assert(reversed.first.path_id == ((0u << 16) | 3u));
    auto idle = scenario({}, 3).at(0);
    assert(idle.first.description == "minimum" && idle.first.log_info.at("compared") == "true");

    // Hop weighting: SW1 -> SW8 has minimal's hop count, so slightly less pressure wins,
    // while SW0 -> SW5 (4 hops) with half the pressure ties 2 * 10K and stays out.
    auto hops = scenario({{min_c, 10000}, {shared, 5000}, {own6, busy}, {own8, 9999}}, 3).at(0);
    assert(hops.first.description == "valiant" && hops.second == own8);
    assert(hops.first.path_id == ((8u << 16) | 3u));
    auto tie = scenario({{min_c, 10000}, {shared, 5000}, {own6, busy}, {own8, 10000}}, 3).at(0);
    assert(tie.first.description == "minimum");

    // K = 1 samples one distinct egress per decision; over many decisions each appears.
    std::set<Corridor> seen;
    for (const auto& [route, c] : scenario({{min_c, busy}}, 1, 64)) {
        assert(route.log_info.at("valiant_candidates") == "1" && route.description == "valiant");
        seen.insert(c);
    }
    assert((seen == std::set<Corridor>{shared, own6, own8}));

    // Same-group traffic keeps the native path; only commitment-aware UGAL accepts K.
    {
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(4, 2, 2);
        UgalLNetworkDecision policy(true, 1.0, std::nullopt, 3);
        assert(policy.decide({topology, 0, 4, 7, 4096, 4096, 0}).log_info.count("valiant_candidates"));
    }
    bool rejected = false;
    try {
        makeNetworkDecision("ugal_l", 1.0, std::nullopt, 2);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    assert(rejected && makeNetworkDecision("commitment_aware_ugal", 1.0, std::nullopt, 2));
    events.setEndtime(0);
}

// Same p4a2h2 case as above, driven through getNextHop() with real queue occupancy.
void checkUgalG() {
    auto& events = EventList::getTheEventList();
    DragonflySwitch::set_config(DragonflySwitch::UGAL_G, false, 64);
    using Channel = std::pair<uint32_t, uint32_t>;
    const Channel min_c{0, 3}, shared{0, 5}, own6{1, 6}, own8{1, 8};
    const mem_b busy = 100 * 1024;
    PacketFlow flow(nullptr);
    Route empty;
    // Global channels used by `packets` packets from host 4 (SW1) to host 12 (SW3).
    auto channels = [&](const std::map<Channel, mem_b>& sizes, unsigned packets = 200) {
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(4, 2, 2);
        std::vector<std::unique_ptr<SizedQueue>> owned;
        for (const auto& [c, bytes] : sizes) {
            auto*& queue = topology.queues_switch_switch[c.first][c.second];
            owned.push_back(std::make_unique<SizedQueue>(events, bytes));
            owned.back()->setRemoteEndpoint(queue->getRemoteEndpoint());
            queue = owned.back().get();
        }
        auto next = [&](uint32_t at, Packet& packet) {
            auto* first = topology.switches[at]->getNextHop(packet, nullptr)->at(0);
            for (uint32_t to = 0; to < 10; ++to)
                if (topology.queues_switch_switch[at][to] == first) return to;
            throw std::logic_error("packet left the switch fabric");
        };
        std::map<Channel, unsigned> used;
        for (unsigned i = 0; i < packets; ++i) {
            auto* packet = UecDataPacket::newpkt(flow, empty, i, 4160, UecDataPacket::DATA_PULL, 0, 12);
            packet->set_src(4);
            packet->set_pathid(i);
            uint32_t at = 1, hops = 0;
            while (at != 3) {
                const uint32_t to = next(at, *packet);
                if (at / 2 == 0 && to / 2 != 0) ++used[{at, to}];
                at = to;
                assert(++hops <= 5);
            }
            assert(packet->pathid() == i); // transport entropy is untouched
            packet->free();
        }
        unsigned total = 0;
        for (const auto& item : used) total += item.second;
        assert(total == packets); // each packet leaves the source group exactly once
        return used;
    };
    // Congestion only on SW0's channel, which SW1 cannot see locally: every packet leaves it,
    // and the one random candidate covers all three alternatives.
    const auto detour = channels({{min_c, busy}});
    assert(detour.size() == 3 && !detour.count(min_c));
    // The local queue SW1 -> SW0 is not a global channel and must not matter.
    assert(channels({{Channel{1, 0}, busy}}) == (std::map<Channel, unsigned>{{min_c, 200}}));
    // All idle, or all equally busy: ties and longer paths stay minimal.
    assert(channels({}).at(min_c) == 200);
    assert(channels({{min_c, busy}, {shared, busy}, {own6, busy}, {own8, busy}}).at(min_c) == 200);
    // Hop weighting: 2 hops minimal, SW1 -> SW8 2 hops, SW0 -> SW5 4 hops.
    const auto weighted = channels({{min_c, 10000}, {shared, 5000}, {own6, busy}, {own8, 9999}});
    assert(weighted.size() == 2 && weighted.count(min_c) && weighted.count(own8));
    // Same-group and ACK traffic is minimal whatever the queues say.
    DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
    topology.construct_topology(4, 2, 2);
    auto* local = UecDataPacket::newpkt(flow, empty, 0, 4160, UecDataPacket::DATA_PULL, 0, 0);
    local->set_src(4);
    assert(topology.switches[1]->getNextHop(*local, nullptr)->at(0) == topology.queues_switch_switch[1][0]);
    // An egress switch must never guess a channel, including for a recycled packet.
    local->free();
    auto* stray = UecDataPacket::newpkt(flow, empty, 0, 4160, UecDataPacket::DATA_PULL, 0, 12);
    stray->set_src(4);
    bool rejected = false;
    try { topology.switches[0]->getNextHop(*stray, nullptr); }
    catch (const std::logic_error&) { rejected = true; }
    assert(rejected);
    stray->free();
}

struct PacketRecord {
    uint64_t seqno;
    uint32_t path_id;
    bool retransmitted;
    std::optional<MessageletInfo> messagelet;
};

class CaptureQueue : public Queue {
public:
    CaptureQueue(EventList& events, Queue& downstream)
        : Queue(speedFromGbps(200), 1000000, events, nullptr), downstream(downstream) {
        setRemoteEndpoint(downstream.getRemoteEndpoint());
    }
    void receivePacket(Packet& packet) override {
        assert(packet.type() == UECDATA);
        auto& data = static_cast<UecDataPacket&>(packet);
        records.push_back({data.epsn(), data.has_pathid() ? data.pathid() : UINT32_MAX,
                           data.retransmitted(), data.messagelet()});
        // Force a real retransmission after later messagelets have been sent.
        if (records.size() == 1) {
            packet.free();
            return;
        }
        downstream.receivePacket(packet);
    }
    Queue& downstream;
    std::vector<PacketRecord> records;
};

class AlternatingPolicy : public NetworkDecision {
public:
    explicit AlternatingPolicy(std::vector<uint64_t>& calls) : calls(calls) {}
    NetworkRoute decide(const NetworkDecisionContext& context) override {
        calls.push_back(context.messagelet_index);
        // Src 0 -> dst 8: either minimal via 11 or a detour via 1 -> 14.
        NetworkRoute route;
        route.path_id = context.messagelet_index % 2 == 0 ?
                            (11u << 16) : (1u << 16 | 14u);
        return route;
    }
    std::vector<uint64_t>& calls;
};

class CountingMultipath : public UecMultipath {
public:
    explicit CountingMultipath(uint32_t& calls) : UecMultipath(false), calls(calls) {}
    uint32_t nextEntropy(uint64_t, uint64_t) override { return calls++; }
    void processEv(uint32_t, PathFeedback) override {}
    uint32_t& calls;
};

class DepartureSink : public PacketSink {
public:
    void receivePacket(Packet& packet) override {
        departures.emplace_back(packet.id(), packet.header_only());
        packet.free();
    }
    const std::string& nodename() override { return name; }

    std::vector<std::pair<packetid_t, bool>> departures;
    const std::string name = "departures";
};

void checkPriorityDequeue() {
    auto& events = EventList::getTheEventList();
    for (bool enabled : {false, true}) {
        CompositeQueue queue(speedFromGbps(200), 1000000, events, nullptr, 64);
        if (enabled) queue.enablePriorityDequeue();
        DepartureSink sink;
        Route route;
        route.push_back(&sink);
        PacketFlow flow(nullptr);
        auto enqueue = [&](packetid_t id, std::optional<long double> priority, bool header = false) {
            auto* packet = UecDataPacket::newpkt(flow, route, id, 4160, UecBasePacket::DATA_PULL, 0);
            packet->set_service_priority(priority);
            if (header) packet->strip_payload(64);
            queue.receivePacket(*packet);
        };
        enqueue(0, std::nullopt); // already in service when urgent data arrives
        enqueue(1, -0.7L);
        enqueue(2, -0.2L);
        enqueue(3, -0.2L);
        enqueue(4, std::nullopt);
        enqueue(5, std::nullopt, true);
        assert(queue.queuesize() == 5 * 4160 + 64);
        // Bytes ahead of an arrival: the header, the packet in service and equal or higher scores.
        auto ahead = [&](std::optional<long double> priority) {
            auto* packet = UecDataPacket::newpkt(flow, route, 9, 4160, UecBasePacket::DATA_PULL, 0);
            packet->set_service_priority(priority);
            const auto bytes = queue.queuesizeFor(*packet);
            packet->free();
            return bytes;
        };
        assert(ahead(-0.1L) == (enabled ? 1 : 5) * 4160 + 64 && ahead(-0.2L) == (enabled ? 3 : 5) * 4160 + 64);
        assert(ahead(-0.7L) == (enabled ? 4 : 5) * 4160 + 64 && ahead(std::nullopt) == 5 * 4160 + 64);
        while (events.doNextEvent()) {}
        assert(queue.queuesize() == 0);
        const std::vector<std::pair<packetid_t, bool>> expected = enabled ?
            decltype(expected){{0, false}, {5, true}, {2, false}, {3, false}, {1, false}, {4, false}} :
            decltype(expected){{0, false}, {5, true}, {1, false}, {2, false}, {3, false}, {4, false}};
        assert(sink.departures == expected);
    }

    // With a one-packet buffer the in-service packet cannot be evicted.
    CompositeQueue queue(speedFromGbps(200), 4160, events, nullptr, 64);
    queue.enablePriorityDequeue();
    DepartureSink sink;
    Route route;
    route.push_back(&sink);
    PacketFlow flow(nullptr);
    for (packetid_t id : {0, 1}) {
        auto* packet = UecDataPacket::newpkt(flow, route, id, 4160, UecBasePacket::DATA_PULL, 0);
        packet->set_service_priority(id);
        queue.receivePacket(*packet);
    }
    assert(queue.queuesize() == 4160 + 64);
    { // a full queue counts whole, however urgent the arrival is
        auto* packet = UecDataPacket::newpkt(flow, route, 9, 4160, UecBasePacket::DATA_PULL, 0);
        packet->set_service_priority(5);
        assert(queue.queuesizeFor(*packet) == 4160 + 64);
        packet->free();
    }
    while (events.doNextEvent()) {}
    assert((sink.departures == decltype(sink.departures){{0, false}, {1, true}}));
}

void checkTrimVictim() {
    // Room for the packet in service and two waiting ones; scores 1 and 2 wait when 3 arrives, then 0.
    auto& events = EventList::getTheEventList();
    using Victim = CompositeQueue::TrimVictim;
    auto run = [&](Victim victim) {
        CompositeQueue::setTrimVictim(victim);
        CompositeQueue queue(speedFromGbps(200), 3 * 4160, events, nullptr, 64);
        queue.enablePriorityDequeue();
        DepartureSink sink;
        Route route;
        route.push_back(&sink);
        PacketFlow flow(nullptr);
        for (packetid_t score : {9, 1, 2, 3, 0}) {
            auto* packet = UecDataPacket::newpkt(flow, route, score, 4160, UecBasePacket::DATA_PULL, 0);
            packet->set_service_priority(score);
            queue.receivePacket(*packet);
        }
        while (events.doNextEvent()) {}
        assert(queue.queuesize() == 0);
        CompositeQueue::setTrimVictim(Victim::NEWEST);
        return sink.departures;
    };
    using Departures = decltype(DepartureSink::departures);
    // 3 replaces 1, the least urgent waiting packet although it is the oldest; 0 is trimmed on arrival.
    assert((run(Victim::LEAST_URGENT) == Departures{{9, false}, {1, true}, {0, true}, {3, false}, {2, false}}));
    std::set<packetid_t> trimmed;
    for (int i = 0; i < 200; ++i) {
        const auto departures = run(Victim::RANDOM);
        assert(departures.size() == 5);
        size_t full = 0;
        for (const auto& [id, header] : departures) header ? (void)trimmed.insert(id) : (void)++full;
        assert(full == 3);
    }
    assert((trimmed == std::set<packetid_t>{0, 1, 2, 3})); // never the packet in service
}

void checkServicePriorityCommit() {
    auto& events = EventList::getTheEventList();
    DragonflySwitch::set_config(DragonflySwitch::ENTRY_SWITCH, false, 64);
    MessageletConfig config;
    config.runtime.routing_mode = MessageletConfig::RoutingMode::ENTRY_SWITCH;
    config.scheduling.priority_dequeue = true;
    config.validate();
    DragonflySwitch::configureEntryRouting(config);
    DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
    topology.construct_topology(2, 1, 1);
    using G = GraStaticGraph;
    topology.initializeGraStaticGraphs({{0, {
        {G::Type::COMM, 10, 8192, {}}, {G::Type::COMM, 20, 8192, {2}},
        {G::Type::COMP, 0, 100000, {}}}}});
    auto& gra = topology.groupRoutingAgent(0);
    gra.setPriorityStrategy(makeRoutingPriorityStrategy("global_slack", gra.staticGraph()));
    auto& entry = *topology.switches[0];
    PacketFlow low_flow(nullptr), high_flow(nullptr);
    Route route;
    auto tag = [&](PacketFlow& flow, uint64_t flow_id, uint64_t index, UecBasePacket::PacketType type) {
        auto* packet = UecDataPacket::newpkt(flow, route, index, 4160, type, 0, 2);
        packet->set_src(0);
        packet->set_messagelet({{0, flow_id, index}, {4096, 2}});
        entry.getNextHop(*packet, nullptr);
        return packet;
    };
    auto* low = tag(low_flow, 10, 0, UecBasePacket::DATA_PULL);
    auto* high = tag(high_flow, 20, 0, UecBasePacket::DATA_PULL);
    assert(low->service_priority() && high->service_priority() && low->pathid() == high->pathid());
    assert(*high->service_priority() > *low->service_priority());
    gra.setPriorityStrategy(makeRoutingPriorityStrategy("dag_downstream", gra.staticGraph()));
    auto* retry = tag(low_flow, 10, 0, UecBasePacket::DATA_RTX);
    auto* next = tag(low_flow, 10, 1, UecBasePacket::DATA_PULL);
    assert(retry->service_priority() == low->service_priority());
    assert(next->service_priority() == gra.staticGraph().dTable().at({0, 10}));
    for (auto* packet : {low, high, retry, next}) packet->free();
    auto* probe = UecDataPacket::newpkt(low_flow, route, 2, 64, UecBasePacket::DATA_PROBE, 0, 2);
    assert(!probe->service_priority());
    probe->free();
}

void checkJoinSlackServicePriority() {
    auto& events = EventList::getTheEventList();
    DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
    topology.construct_topology(2, 1, 1);
    using G = GraStaticGraph;
    G::Dag dag{0, {
        {G::Type::COMM, 10, 8192, {3}}, {G::Type::COMM, 20, 4096, {3}},
        {G::Type::COMM, 30, 4096, {4}}, {G::Type::COMP, 0, 0, {}},
        {G::Type::COMP, 0, 1, {6}}, {G::Type::COMP, 0, 1, {6}}, {G::Type::COMP, 0, 0, {}}}};
    dag.tasks.emplace(G::TaskKey{4, 0}, G::TaskBinding{4, G::Event::START});
    dag.tasks.emplace(G::TaskKey{5, 0}, G::TaskBinding{5, G::Event::START});
    topology.initializeGraStaticGraphs({dag});
    auto& gra = topology.groupRoutingAgent(0);
    // Both branch ends of the second Join are visible, while flow 30's own
    // FINISH has not been received by the GRA.
    for (uint32_t rank : {4, 5}) {
        gra.receiveProgress({0, rank, 0, GraTaskEvent::START, 1, 100});
        gra.receiveProgress({0, rank, 0, GraTaskEvent::FINISH, 2, 101});
    }
    const MessageletKey urgent{0, 10, 0}, ordinary{0, 20, 0}, no_open_join{0, 30, 0};
    const std::shared_ptr<const RoutingPriorityStrategy> strategy =
        makeRoutingPriorityStrategy("join_slack", gra.staticGraph());
    const auto estimates = strategy->evaluate(gra.executionProgress(), 101, {
        {urgent, {urgent, 0, 2, 4096, 0}}, {ordinary, {ordinary, 0, 2, 4096, 0}},
        {no_open_join, {no_open_join, 0, 2, 4096, 0}}});
    const auto& neutral = estimates.at(no_open_join);
    assert(neutral.scope == "no_open_join" && !neutral.relative_slack);
    assert(estimates.at(urgent).priority > neutral.priority && neutral.priority > estimates.at(ordinary).priority);

    gra.setPriorityStrategy(strategy);
    const auto score = [&](MessageletKey key) { return gra.servicePriority(key, 0, 2, 4096, 101); };
    const auto ordinary_score = score(ordinary);
    assert(score(urgent) > 0.0L);
    assert(score(no_open_join) == 0.0L);
    assert(ordinary_score && *ordinary_score < 0.0L);
}

// Flow 10 has the longer path to the end of the DAG, flow 20 is decided 50 us later. The frozen slack of
// flow 10 ignores those 50 us, so flow 20 overtakes it; the remaining path and the latest finish keep the order
// that both flows' slacks have at any one moment. Flow 30 shares the position of flow 20: its long FCT raises the
// remaining path of flow 20, but not its latest finish.
void checkFrozenKeys() {
    auto& events = EventList::getTheEventList();
    DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
    topology.construct_topology(2, 1, 1);
    using G = GraStaticGraph;
    G::Dag dag{0, {
        {G::Type::COMM, 10, 4096, {2}, 0, 0}, {G::Type::COMM, 20, 4096, {3}, 0, 1},
        {G::Type::COMP, 0, 100000, {}}, {G::Type::COMP, 0, 90000, {}}, {G::Type::COMP, 0, 200000, {}},
        {G::Type::COMM, 30, 4096, {}, 0, 1}}};
    dag.tasks.emplace(G::TaskKey{4, 0}, G::TaskBinding{4, G::Event::START});
    topology.initializeGraStaticGraphs({dag});
    auto& gra = topology.groupRoutingAgent(0);
    gra.receiveProgress({0, 4, 0, GraTaskEvent::START, 1, 0}); // the DAG ends at 200 us
    const MessageletKey longer{0, 10, 0}, shorter{0, 20, 0};
    using Key = GroupRoutingAgent::PriorityKey;
    const auto score = [&](MessageletKey key, uint64_t now) { return *gra.servicePriority(key, 0, 2, 4096, now); };
    for (const std::string strategy : {"global_slack", "global_slack_online"})
        for (const bool incremental : {false, true}) {
            if (incremental && strategy == "global_slack") continue;
            const auto predictor = std::make_shared<OnlineFctPredictor>(gra.staticGraph());
            const std::shared_ptr<const RoutingPriorityStrategy> estimator =
                makeRoutingPriorityStrategy(strategy, gra.staticGraph(), predictor, incremental);
            gra.setPriorityStrategy(estimator);
            assert(score(longer, 0) > score(shorter, 0));
            assert(score(longer, 0) < score(shorter, 50000));
            gra.setPriorityStrategy(std::shared_ptr<const RoutingPriorityStrategy>(
                makeRoutingPriorityStrategy(strategy, gra.staticGraph(), predictor, incremental)), Key::REMAINING_PATH);
            const auto first = score(longer, 0);
            assert(first > score(shorter, 0) && first > score(shorter, 50000));
            assert(std::fabs(first - score(longer, 50000)) < 1e-6L && first > 100000 && first < 110000);
            const auto fresh = [&] {
                return std::shared_ptr<const RoutingPriorityStrategy>(
                    makeRoutingPriorityStrategy(strategy, gra.staticGraph(), predictor, incremental));
            };
            gra.setPriorityStrategy(fresh(), Key::LATEST_FINISH);
            for (const uint64_t now : {0, 50000}) {
                assert(std::fabs(score(longer, now) + 100000) < 1e-6L);
                assert(std::fabs(score(shorter, now) + 110000) < 1e-6L);
            }
            if (strategy == "global_slack") continue;
            predictor->observeCompletion({0, 30}, 0, 40000000, 40000000);
            gra.setPriorityStrategy(fresh(), Key::REMAINING_PATH);
            assert(score(longer, 40000) < score(shorter, 40000));
            gra.setPriorityStrategy(fresh(), Key::LATEST_FINISH);
            assert(std::fabs(score(longer, 40000) + 100000) < 1e-6L);
            assert(std::fabs(score(shorter, 40000) + 110000) < 1e-6L);
        }
    MessageletConfig config;
    config.runtime.routing_mode = MessageletConfig::RoutingMode::ENTRY_SWITCH;
    const auto rejected = [](MessageletConfig c) {
        try { c.validate(); } catch (const std::invalid_argument&) { return true; }
        return false;
    };
    for (const std::string key : {"latest_finish", "remaining_path"}) {
        config.scheduling.priority_key = key;
        assert(rejected(config)); // without priority dequeue
    }
    config.scheduling.priority_dequeue = true;
    config.routing.soft_claim.priority = "global_slack_online";
    assert(!rejected(config));
    config.scheduling.priority_source = "random";
    assert(rejected(config));
    config.scheduling.priority_source = "strategy";
    config.scheduling.priority_key = "x";
    assert(rejected(config));
    config.scheduling.priority_key = "slack";
    config.estimation.cold_start = "size_class";
    assert(!rejected(config));
    config.routing.soft_claim.priority = "global_slack";
    assert(rejected(config));
}

void checkEntryCommitBeforeAdmission() {
    auto& events = EventList::getTheEventList();
    events.setEndtime(1);
    DragonflySwitch::set_config(DragonflySwitch::ENTRY_SWITCH, false, 64);
    MessageletConfig config;
    config.runtime.routing_mode = MessageletConfig::RoutingMode::ENTRY_SWITCH;
    config.routing.network_decision = "commitment_aware_ugal";
    DragonflySwitch::configureEntryRouting(config);
    DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
    topology.construct_topology(2, 1, 2); // source is itself the global egress
    auto& entry = *static_cast<DragonflySwitch*>(topology.switches[0]);
    auto& gra = topology.groupRoutingAgent(0);
    PacketFlow flow(nullptr), other_dag(nullptr);
    Route empty;
    auto packet = [&](PacketFlow& transport, MessageletKey key, uint64_t seq, bool retry = false) {
        auto* p = UecDataPacket::newpkt(transport, empty, seq, 4160,
            retry ? UecDataPacket::DATA_RTX : UecDataPacket::DATA_PULL, 0, 2);
        p->set_src(0);
        p->set_messagelet({key, {8192, 2}});
        return p;
    };
    const MessageletKey key{0, 41, 0};
    auto* first = packet(flow, key, 0);
    entry.receivePacket(*first);
    const auto corridor = *gra.corridorForRoute(0, 2, first->pathid());
    // Selection and commit happen synchronously; the switch pipe has not
    // released the first packet to the directly connected global queue.
    assert(gra.remaining(key) == 8192 && gra.query(corridor).q_bytes == 0);
    auto* second = packet(flow, key, 1);
    entry.getNextHop(*second, nullptr);
    assert(second->pathid() == first->pathid());
    assert(gra.snapshot().version == 1); // same mlet does not recommit
    gra.admitted(corridor, *second);
    assert(gra.remaining(key) == 4096);
    auto* retry = packet(flow, key, 1, true);
    entry.getNextHop(*retry, nullptr);
    gra.admitted(corridor, *retry);
    assert(gra.remaining(key) == 4096 && retry->pathid() == first->pathid());
    auto* trimmed = packet(flow, key, 0, true);
    trimmed->strip_payload(64);
    entry.getNextHop(*trimmed, nullptr);
    gra.admitted(corridor, *trimmed);
    assert(gra.remaining(key) == 4096);
    gra.admitted(corridor, *first);
    assert(gra.remaining(key) == 0);
    entry.getNextHop(*retry, nullptr);
    gra.admitted(corridor, *retry);
    assert(gra.snapshot().messagelets.empty() && retry->pathid() == first->pathid());
    // A distinct DAG or messagelet index must have its own frozen decision.
    auto* different_dag = packet(other_dag, {1, 41, 0}, 0);
    auto* different_mlet = packet(flow, {0, 41, 1}, 2);
    entry.getNextHop(*different_dag, nullptr);
    entry.getNextHop(*different_mlet, nullptr);
    assert(gra.snapshot().messagelets.size() == 2); // completed key is omitted
    assert(gra.remaining({1, 41, 0}) == 8192 && gra.remaining({0, 41, 1}) == 8192);
    auto* corrupt = packet(flow, key, 2);
    corrupt->set_messagelet({key, {1, 2}});
    bool rejected = false;
    try { entry.getNextHop(*corrupt, nullptr); }
    catch (const std::logic_error&) { rejected = true; }
    assert(rejected);
    second->free(); retry->free(); trimmed->free();
    different_dag->free(); different_mlet->free(); corrupt->free();
    // PacketDB reuse must not leak metadata into probes or native traffic.
    auto* reused = UecDataPacket::newpkt(flow, empty, 3, 64, UecBasePacket::DATA_PROBE, 0, 2);
    assert(!reused->messagelet());
    reused->free();
}

// The wait a packet would have had in arrival order, minus its actual wait (scheduling.fifo_delay_feedback).
// Packets come from a pool. An ACK reusing the object of an RTS response must not claim to be one,
// because the source ignores the RTT sample of such an ACK.
void checkPooledAckReset() {
    PacketFlow flow(nullptr);
    auto newAck = [&] { return UecAckPacket::newpkt(flow, nullptr, 0, 0, 0, 0, false, 0, 0); };
    auto* ack = newAck();
    ack->set_is_rts(true);
    ack->free();
    auto* reused = newAck();
    assert(reused == ack && !reused->is_rts());
    reused->free();
}

void checkFifoDelayCorrection() {
    auto& events = EventList::getTheEventList();
    events.setEndtime(timeFromMs(10));
    CompositeQueue::enableWaitTracking();
    class Corrections : public PacketSink {
    public:
        void receivePacket(Packet& packet) override {
            values.emplace_back(packet.id(), static_cast<UecDataPacket&>(packet).fifo_delay_correction());
            packet.free();
        }
        const std::string& nodename() override { return name; }
        std::vector<std::pair<packetid_t, int64_t>> values;
        const std::string name = "corrections";
    };
    const int64_t drain = 4160 * 8 * 5; // 200 Gbps: 5 ps per bit
    for (bool priority : {false, true}) {
        CompositeQueue queue(speedFromGbps(200), 1000000, events, nullptr, 64);
        if (priority) queue.enablePriorityDequeue();
        Corrections sink;
        Route route;
        route.push_back(&sink);
        PacketFlow flow(nullptr);
        for (int id : {0, 1, 2, 3}) { // packet 0 is in service; then 3, 2, 1 by score
            auto* packet = UecDataPacket::newpkt(flow, route, id, 4160, UecBasePacket::DATA_PULL, 0);
            packet->set_service_priority(id);
            queue.receivePacket(*packet);
        }
        while (events.doNextEvent()) {}
        using Values = decltype(sink.values);
        assert(sink.values == (priority ? Values{{0, 0}, {3, 2 * drain}, {2, 0}, {1, -2 * drain}} :
                                          Values{{0, 0}, {1, 0}, {2, 0}, {3, 0}}));
    }
}

void checkRandomPriorityAndReroute() {
    auto& events = EventList::getTheEventList();
    events.setEndtime(1);
    DragonflySwitch::set_config(DragonflySwitch::ENTRY_SWITCH, false, 64);
    MessageletConfig config;
    config.runtime.routing_mode = MessageletConfig::RoutingMode::ENTRY_SWITCH;
    config.routing.network_decision = "commitment_aware_ugal";
    config.routing.valiant_candidates = 3;
    config.routing.reroute_retransmissions = true;
    config.scheduling.priority_dequeue = true;
    config.scheduling.priority_source = "random";
    config.validate();
    DragonflySwitch::configureEntryRouting(config);
    DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
    topology.construct_topology(4, 2, 2);
    auto& entry = *static_cast<DragonflySwitch*>(topology.switches[1]);
    auto& gra = topology.groupRoutingAgent(0);
    PacketFlow flow(nullptr), other(nullptr), load(nullptr);
    Route empty;
    auto route = [&](PacketFlow& transport, uint64_t flow_id, uint64_t seq, bool retry) {
        auto* p = UecDataPacket::newpkt(transport, empty, seq, 4160,
            retry ? UecDataPacket::DATA_RTX : UecDataPacket::DATA_PULL, 0, 12);
        p->set_src(4);
        p->set_messagelet({{0, flow_id, 0}, {8192, 1}});
        entry.getNextHop(*p, nullptr);
        return p;
    };
    auto* first = route(flow, 7, 0, false);
    auto* second = route(flow, 7, 1, false);
    auto* another = route(other, 8, 0, false);
    // No DAG or estimator is installed: one random score per flow.
    assert(first->service_priority() && first->service_priority() == second->service_priority());
    assert(*first->service_priority() >= 0 && *first->service_priority() < 1);
    assert(first->service_priority() != another->service_priority());
    const auto original = *gra.corridorForRoute(4, 12, first->pathid());
    assert(second->pathid() == first->pathid() && gra.remaining({0, 7, 0}) == 8192);

    // Packet 0 was trimmed before its corridor, which is now congested: its next copy takes another
    // path and leaves the original commitment, while the flow's new packets keep the frozen path.
    gra.commit({9, 9, 0}, original, 100000000, load.flow_id());
    const auto pressure = gra.query(original).r_bytes;
    std::map<GroupRoutingAgent::Corridor, uint64_t> before;
    for (const auto& c : gra.snapshot().corridors) before[c.corridor] = c.r_bytes;
    auto* retry = route(flow, 7, 0, true);
    const auto next = *gra.corridorForRoute(4, 12, retry->pathid());
    assert(gra.query(next).r_bytes == before.at(next)); // released, not moved
    assert(next != original && retry->service_priority() == first->service_priority());
    assert(gra.remaining({0, 7, 0}) == 4096 && gra.query(original).r_bytes == pressure - 4096);
    gra.admitted(next, *retry); // already released: no second reduction, no underflow
    gra.admitted(original, *second);
    assert(gra.remaining({0, 7, 0}) == 0);
    // A copy of a packet that did enter the corridor changes no accounting.
    auto* later = route(flow, 7, 1, true);
    assert(gra.remaining({0, 7, 0}) == 0 && gra.query(original).r_bytes == pressure - 8192);
    for (auto* p : {first, second, another, retry, later}) p->free();

    const auto invalid = [](auto change) {
        MessageletConfig config;
        config.runtime.routing_mode = MessageletConfig::RoutingMode::ENTRY_SWITCH;
        change(config);
        try { config.validate(); } catch (const std::invalid_argument&) { return true; }
        return false;
    };
    assert(invalid([](auto& c) { c.scheduling.priority_source = "random"; }));
    assert(invalid([](auto& c) { c.scheduling.priority_dequeue = true; c.scheduling.priority_source = "x"; }));
    assert(invalid([](auto& c) { c.scheduling.fifo_delay_feedback = true; }));
    assert(invalid([](auto& c) { c.routing.reroute_retransmissions = true; }));
    assert(invalid([](auto& c) { c.logging.rtx_diagnosis = "d"; c.logging.rtx_diagnosis_window_us = 0; }));
    assert(!invalid([](auto& c) { c.logging.rtx_diagnosis = "d"; }));
}

// routing.live_packets on p4a2h2: host 4 (SW1) to host 12 (SW3). The ways are SW1-SW0-SW3, SW1-SW0-SW5-..,
// SW1-SW6-.. and SW1-SW8-SW3.
void checkDagWays() {
    auto& events = EventList::getTheEventList();
    events.setEndtime(1); // admission-only test: do not schedule queue departures
    DragonflySwitch::set_config(DragonflySwitch::ENTRY_SWITCH, false, 64);
    MessageletConfig config;
    config.runtime.routing_mode = MessageletConfig::RoutingMode::ENTRY_SWITCH;
    config.routing.network_decision = "commitment_aware_ugal";
    config.routing.valiant_candidates = 3;
    config.routing.reroute_retransmissions = true;
    config.scheduling.priority_dequeue = true;
    config.scheduling.priority_source = "flow_start"; // score = minus the start time: serves as the deadline
    const uint64_t packets = 4;
    std::vector<std::unique_ptr<PacketFlow>> flows;
    for (const std::string ways : {"finish", "size"}) {
        config.routing.dag_ways = ways;
        config.validate();
        DragonflySwitch::configureEntryRouting(config);
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(4, 2, 2);
        auto& gra = topology.groupRoutingAgent(0);
        auto* to_exit = topology.queues_switch_switch[1][0]; // on the minimal way SW1-SW0-SW3
        // Whether packet `seq` of a flow from SW1 to SW3 leaves SW1 on the minimal way.
        auto minimal = [&](uint64_t flow, uint64_t deadline, uint64_t seq, bool retry = false) {
            while (flows.size() <= flow) flows.push_back(std::make_unique<PacketFlow>(nullptr));
            Route empty;
            auto* p = UecDataPacket::newpkt(*flows[flow], empty, seq, 4096 + UecSrc::_hdr_size,
                retry ? UecDataPacket::DATA_RTX : UecDataPacket::DATA_PULL, 0, 12);
            p->set_src(4);
            MessageletInfo info{{0, flow, 0}, {packets * 4096, 1}};
            info.flow_start_ps = deadline;
            p->set_messagelet(info);
            auto* hop = static_cast<DragonflySwitch*>(topology.switches[1])->getNextHop(*p, nullptr);
            p->free();
            return hop->at(0) == to_exit;
        };
        const auto assigned = [&](uint64_t flow) {
            const auto& list = gra.assignedTo(to_exit);
            const auto found = list.find({0, flow, 0});
            return found == list.end() ? 0 : found->second->bytes;
        };
        // A flow is charged in full to every link of its way in this group and leaves the list as it is sent.
        assert(minimal(0, 50, 0) && assigned(0) == 3 * 4096);
        assert(gra.assignedTo(topology.queues_switch_switch[0][3]).size() == 1);
        assert(minimal(0, 50, 1, true) && assigned(0) == 3 * 4096); // another copy of a packet sends nothing new
        for (uint64_t seq = 1; seq < packets; ++seq) assert(minimal(0, 50, seq));
        assert(!assigned(0) && gra.assignedTo(topology.queues_switch_switch[0][3]).empty());
        // A large flow that has yet to come: only those that must wait for it avoid its way, "size" always does.
        gra.assign({0, 100, 0}, {-50.0L, 1000000, {to_exit}});
        assert(!minimal(1, 60, 0) && !minimal(2, 50, 0)); // later or equal deadline
        assert(minimal(3, 40, 0) == (ways == "finish"));
        // The way is kept although the large flow is gone; resent copies choose for themselves.
        gra.sent({0, 100, 0}, 1000000);
        assert(!minimal(1, 60, 1) && minimal(1, 60, 0, true));
        // dag_move: the rest of the flow follows, is charged to the new way only, and stays there while ways are alike.
        config.routing.dag_move = true;
        DragonflySwitch::configureEntryRouting(config);
        assert(minimal(1, 60, 2) && assigned(1) == 4096 && minimal(1, 60, 3) && !assigned(1));
        gra.assign({0, 101, 0}, {-50.0L, 1000000, {to_exit}});
        assert(minimal(4, 40, 0) == (ways == "finish")); // the first packet of a flow chooses as before
        assert(!minimal(5, 60, 0) && !assigned(5) && !minimal(5, 60, 1)); // still blocked: no way back
        gra.sent({0, 101, 0}, 1000000);
        config.routing.dag_move = false;
        bool rejected = false;
        try { gra.sent({0, 100, 0}, 1); } catch (const std::logic_error&) { rejected = true; }
        assert(rejected);
    }
    // Scores that are no deadlines are refused.
    config.scheduling.priority_source = "strategy";
    config.scheduling.priority_key = "relative_slack";
    bool rejected = false;
    try { config.validate(); } catch (const std::invalid_argument&) { rejected = true; }
    assert(rejected);
}

void checkLiveWays() {
    auto& events = EventList::getTheEventList();
    events.setEndtime(1); // admission-only test: do not schedule queue departures
    DragonflySwitch::set_config(DragonflySwitch::ENTRY_SWITCH, false, 64);
    using Link = std::pair<uint32_t, uint32_t>;
    using Load = std::map<Link, mem_b>;
    MessageletConfig config;
    config.runtime.routing_mode = MessageletConfig::RoutingMode::ENTRY_SWITCH;
    config.routing.network_decision = "commitment_aware_ugal";
    config.routing.valiant_candidates = 3;
    config.routing.reroute_retransmissions = true;
    std::vector<std::unique_ptr<SizedQueue>> queues;
    std::vector<std::unique_ptr<PacketFlow>> flows;
    // The switches visited by one packet of a new flow, walked hop by hop through getNextHop().
    auto walk = [&](DragonflyTopology& topology, const Load& load, uint32_t from, uint32_t to, bool retry) {
        for (const auto& [link, bytes] : load) {
            auto*& queue = topology.queues_switch_switch[link.first][link.second];
            if (auto* sized = dynamic_cast<SizedQueue*>(queue)) { // switches keep pointers: change, do not replace
                sized->bytes = bytes;
                continue;
            }
            queues.push_back(std::make_unique<SizedQueue>(events, bytes));
            queues.back()->setRemoteEndpoint(queue->getRemoteEndpoint());
            queue = queues.back().get();
        }
        flows.push_back(std::make_unique<PacketFlow>(nullptr));
        Route empty;
        auto* p = UecDataPacket::newpkt(*flows.back(), empty, 0, 4160,
            retry ? UecDataPacket::DATA_RTX : UecDataPacket::DATA_PULL, 0, to);
        p->set_src(from);
        p->set_messagelet({{0, flows.back()->flow_id(), 0}, {4096, 1}});
        std::vector<uint32_t> visited{topology.get_host_switch(from)};
        while (visited.back() != topology.get_host_switch(to)) {
            auto* hop = static_cast<DragonflySwitch*>(topology.switches[visited.back()])->getNextHop(*p, nullptr);
            const auto length = visited.size();
            for (uint32_t next = 0; next < topology.switches.size() && visited.size() == length; ++next)
                if (topology.queues_switch_switch[visited.back()][next] == hop->at(0)) visited.push_back(next);
            assert(visited.size() == length + 1 && visited.size() < 8);
        }
        p->free();
        return visited;
    };
    using Way = std::vector<uint32_t>;
    const mem_b full = 188 * 1024;
    auto fresh = [&](const char* packets, const Load& load, uint32_t from = 4, uint32_t to = 12, bool retry = false) {
        config.routing.live_packets = packets;
        config.validate();
        DragonflySwitch::configureEntryRouting(config);
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(4, 2, 2);
        const auto way = walk(topology, load, from, to, retry);
        for (const auto& c : topology.groupRoutingAgent(topology.get_host_switch(from) / 2).snapshot().corridors)
            assert(!c.r_bytes || !config.routing.liveAll()); // live packets commit nothing
        return way;
    };
    // Idle, or the same everywhere: minimal.
    assert((fresh("all", {}) == Way{1, 0, 3}));
    assert((fresh("all", {{{1, 0}, full}, {{1, 6}, full}, {{1, 8}, full}}) == Way{1, 0, 3}));
    // The local queue on the way to the exit counts, not only the exit.
    assert((fresh("all", {{{1, 0}, full}, {{1, 6}, full}}) == Way{1, 8, 3}));
    // The fullest queue decides, not the sum: two halves beat one that is full.
    assert((fresh("all", {{{1, 0}, full / 2}, {{0, 3}, full / 2}, {{1, 6}, full}, {{1, 8}, full}}) == Way{1, 0, 3}));
    // The detour through SW6 has 4 hops. With links of 1000 ns between and 500 ns inside groups at 200 Gb/s its
    // own delay exceeds that of the minimal way by 1500 ns = 37500 bytes and 2 packets, 11.01 packets in all.
    const auto sixth = [&](mem_b packets) {
        return fresh("all", {{{1, 0}, 40 * 4160}, {{1, 8}, full}, {{1, 6}, packets * 4160}})[1] == 6;
    };
    assert(sixth(28) && !sixth(29));
    // "multiply": 40 * 2 hops against 4 hops and the same extra delay.
    config.routing.live_hops = "multiply";
    assert(sixth(17) && !sixth(18));
    config.routing.live_hops = "add";
    // Queues of other groups are never read: SW8-SW3 is full, SW1-SW8 is not.
    assert((fresh("all", {{{0, 3}, full}, {{0, 5}, full}, {{1, 6}, full}, {{8, 3}, full}}) == Way{1, 8, 3}));
    // "retransmissions": a first copy keeps the committed decision, which does not see SW1-SW0.
    const Load local{{{1, 0}, full}};
    assert((fresh("retransmissions", local) == Way{1, 0, 3}));
    assert((fresh("retransmissions", local, 4, 12, true) == Way{1, 8, 3}));
    assert((fresh("none", local, 4, 12, true) == Way{1, 0, 3}));
    // Same switch and same group (a = 2 has no third switch).
    assert((fresh("all", {}, 4, 5) == Way{1}));
    assert((fresh("all", {{{1, 0}, full}}, 4, 0) == Way{1, 0}));

    // Four switches per group: a full link inside the group is avoided through a third switch.
    config.routing.live_packets = "all";
    DragonflySwitch::configureEntryRouting(config);
    {
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(4, 4, 2);
        assert((walk(topology, {{{0, 1}, full}, {{0, 2}, full}}, 0, 4, false) == Way{0, 3, 1}));
        // The second link inside the group counts too, although it belongs to another switch.
        DragonflyTopology other(COMPOSITE, 1000000, nullptr, &events);
        other.construct_topology(4, 4, 2);
        assert((walk(other, {{{0, 1}, full}, {{2, 1}, full}}, 0, 4, false) == Way{0, 3, 1}));
        // The label of every way leads getNextHop() along the way whose queues were read.
        DragonflyTopology idle(COMPOSITE, 1000000, nullptr, &events);
        idle.construct_topology(4, 4, 2);
        std::set<Way> all;
        Load load;
        for (uint32_t egress = 0; egress < 4; ++egress)
            for (uint32_t link = 0; link < 2; ++link) load[{egress, idle.get_target_switch(egress, link)}] = 0;
        assert(load.size() == 8);
        for (int i = 0; i < 8; ++i) { // block the global link just used
            const auto way = walk(idle, load, 0, 20, false);
            assert(way.back() == 5 && all.insert(way).second);
            for (size_t h = 0; h + 1 < way.size(); ++h)
                if (way[h] / 4 == 0 && way[h + 1] / 4 != 0) load[{way[h], way[h + 1]}] = full;
        }
        assert(all.size() == 8); // every global link of the group was used once
    }

    // Packets still in the switch's delay pipe count, although no queue holds them yet.
    {
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(4, 2, 2);
        flows.push_back(std::make_unique<PacketFlow>(nullptr));
        std::vector<uint32_t> first_hops;
        for (uint64_t seq = 0; seq < 5; ++seq) {
            Route empty;
            auto* p = UecDataPacket::newpkt(*flows.back(), empty, seq, 4160, UecDataPacket::DATA_PULL, 0, 12);
            p->set_src(4);
            p->set_messagelet({{0, flows.back()->flow_id(), 0}, {5 * 4096, 1}});
            topology.switches[1]->receivePacket(*p);
            first_hops.push_back(p->pathid() >> 16);
        }
        // SW1-SW8-SW3 has two global links, 500 ns = 12500 bytes more than minimal: four packets outweigh it.
        assert((first_hops == std::vector<uint32_t>{0, 0, 0, 0, 8}));
    }
    // routing.live_queue: the minimal way is full of packets that would let this one pass.
    class LaxQueue : public SizedQueue { public: using SizedQueue::SizedQueue; mem_b queuesizeFor(const Packet&) const override { return 0; } };
    for (const std::string count : {"ahead", "whole"}) {
        config.routing.live_queue = count;
        config.validate();
        DragonflySwitch::configureEntryRouting(config);
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(4, 2, 2);
        LaxQueue queue(events, full);
        queue.setRemoteEndpoint(topology.queues_switch_switch[1][0]->getRemoteEndpoint());
        topology.queues_switch_switch[1][0] = &queue;
        assert(walk(topology, {}, 4, 12, false)[1] == (count == "whole" ? 8 : 0));
    }
    // routing.traffic_plan: from SW1 to SW3 with idle queues. A flow from SW8 fills SW8-SW3, which SW1 cannot see.
    config.routing.traffic_plan = true;
    config.validate();
    DragonflySwitch::configureEntryRouting(config);
    std::vector<uint32_t> through_eight;
    for (const bool other : {false, true}) {
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(4, 2, 2);
        using G = GraStaticGraph;
        const uint64_t packets = 200, id = 1000000;
        std::vector<G::Node> nodes{{G::Type::COMM, id, packets * 4096, {}, {}, {}, 4, 12}, {G::Type::COMM, id + 1, 4096, {}, {}, {}, 4, 5}};
        if (other) nodes.push_back({G::Type::COMM, id + 2, packets * 4096 * 9, {}, {}, {}, 32, 13});
        topology.initializeGraStaticGraphs({{0, nodes}});
        assert(!topology.plannedShares(1, 3));
        topology.planTrafficOfStaticGraph();
        const auto& shares = *topology.plannedShares(1, 3);
        assert(!topology.plannedShares(1, 1) && !topology.plannedShares(3, 1) && !!topology.plannedShares(8, 3) == other);
        assert(shares.size() == 4 && std::abs(shares[0] + shares[1] + shares[2] + shares[3] - 1) < 1e-9);
        flows.push_back(std::make_unique<PacketFlow>(nullptr));
        std::map<uint32_t, uint32_t> ways; // by path label
        for (uint64_t seq = 0; seq < packets; ++seq) {
            Route empty;
            auto* p = UecDataPacket::newpkt(*flows.back(), empty, seq, 4160, UecDataPacket::DATA_PULL, 0, 12);
            p->set_src(4);
            p->set_messagelet({{0, id, 0}, {packets * 4096, 1}});
            static_cast<DragonflySwitch*>(topology.switches[1])->getNextHop(*p, nullptr);
            ++ways[p->pathid()];
            p->free();
        }
        // With idle queues every way gets its share, but for the few packets that its longer delay outweighs.
        const auto eight = ways.count(8 << 16 | 3) ? ways.at(8 << 16 | 3) : 0;
        const auto links = static_cast<DragonflySwitch*>(topology.switches[1])->linksTo(3);
        size_t way = 0;
        while (links[way].front() != topology.queues_switch_switch[1][8]) ++way;
        assert(links[way].size() == 2 && links[way].back() == topology.queues_switch_switch[8][3]);
        assert(std::abs(eight - shares[way] * packets) <= 12);
        assert(other ? shares[way] < 0.1 : shares[way] > 0.3); // the other flow spreads too, so not zero
        through_eight.push_back(eight);
    }
    assert(through_eight[1] * 3 < through_eight[0]);
    // The account is one for all flows between two switches, whatever their hosts: 20 flows of 10 packets keep to the plan
    // like one of 200. Alone, 10 packets never outweigh the longer delay of a detour, so all would go the minimal way.
    // A second destination in between, SW5, has its own account.
    {
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(4, 2, 2);
        using G = GraStaticGraph;
        const uint64_t many = 20, packets = 10, id = 2000000;
        std::vector<G::Node> nodes;
        for (uint64_t f = 0; f < many; ++f) {
            nodes.push_back({G::Type::COMM, id + 2 * f, packets * 4096, {}, {}, {}, uint32_t(4 + f % 4), uint32_t(12 + f / 4 % 4)});
            nodes.push_back({G::Type::COMM, id + 2 * f + 1, packets * 4096, {}, {}, {}, uint32_t(4 + f % 4), 20});
        }
        topology.initializeGraStaticGraphs({{0, nodes}});
        topology.planTrafficOfStaticGraph();
        std::map<uint32_t, std::map<const BaseQueue*, uint64_t>> first; // by destination switch and first queue of the way
        for (const auto& n : nodes) {
            flows.push_back(std::make_unique<PacketFlow>(nullptr));
            for (uint64_t seq = 0; seq < packets; ++seq) {
                Route empty;
                auto* p = UecDataPacket::newpkt(*flows.back(), empty, seq, 4160, UecDataPacket::DATA_PULL, 0, n.dst_nic);
                p->set_src(n.src_nic);
                p->set_messagelet({{0, n.flow_id, 0}, {packets * 4096, 1}});
                const Route* hop = static_cast<DragonflySwitch*>(topology.switches[1])->getNextHop(*p, nullptr);
                ++first[n.dst_nic / 4][static_cast<const BaseQueue*>(hop->at(0))];
                p->free();
            }
        }
        for (const uint32_t to : {3, 5}) {
            const auto links = static_cast<DragonflySwitch*>(topology.switches[1])->linksTo(to);
            std::map<const BaseQueue*, double> planned;
            for (size_t w = 0; w < links.size(); ++w) planned[links[w].front()] += topology.plannedShares(1, to)->at(w) * many * packets;
            assert(planned.size() == 3);
            for (const auto& [queue, count] : planned) assert(std::abs(double(first[to][queue]) - count) <= 2 * 12); // two ways may start alike
        }
    }
    // The account goes on when the plan changes. A flow from SW8 to SW3 begins and ends between any two flows of 5 packets
    // from SW1 to SW3, so there are 80 plans; every way still gets what they gave it together. Forgetting the account
    // with every plan would send all packets the minimal way, because 5 packets never outweigh the longer delay of a detour.
    {
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(4, 2, 2);
        using G = GraStaticGraph;
        const uint64_t rounds = 40, packets = 5, id = 3000000;
        std::vector<G::Node> nodes; // kind A in one stretch, kind B cut into 40 by the flows of kind C
        for (uint64_t r = 0; r < rounds; ++r) {
            nodes.push_back({G::Type::COMM, id + 3 * r, packets * 4096, {}, 0, {}, 4, 12, 0});
            nodes.push_back({G::Type::COMM, id + 3 * r + 1, 90 * packets * 4096, {3 * r + 2}, 1, {}, 32, 13, 3 * r + 1});
            nodes.push_back({G::Type::COMM, id + 3 * r + 2, 0, r + 1 < rounds ? std::vector<size_t>{3 * r + 4} : std::vector<size_t>{}, 2, {}, 32, 33, 3 * r + 2});
        }
        topology.initializeGraStaticGraphs({{0, nodes}});
        topology.planTrafficOfStaticGraph(TrafficPlanner::Scope::SENDING);
        auto& planner = *topology.trafficPlanner();
        auto& entry = *static_cast<DragonflySwitch*>(topology.switches[1]);
        const auto links = entry.linksTo(3);
        std::map<const BaseQueue*, double> planned, sent; // by first queue of the way
        for (uint64_t r = 0; r < rounds; ++r) planner.started({0, id + 3 * r});
        for (uint64_t r = 0; r < rounds; ++r) {
            flows.push_back(std::make_unique<PacketFlow>(nullptr));
            for (const bool other : {true, false}) {
                if (other) planner.started({0, id + 3 * r + 1}); else planner.ended({0, id + 3 * r + 1});
                const auto shares = *topology.plannedShares(1, 3);
                for (size_t w = 0; w < links.size(); ++w) planned[links[w].front()] += shares[w] * packets;
                for (uint64_t seq = 0; seq < packets; ++seq) {
                    Route empty;
                    auto* p = UecDataPacket::newpkt(*flows.back(), empty, seq, 4160, UecDataPacket::DATA_PULL, 0, 12);
                    p->set_src(4);
                    p->set_messagelet({{0, id + 3 * r, 0}, {packets * 4096, 1}});
                    ++sent[static_cast<const BaseQueue*>(entry.getNextHop(*p, nullptr)->at(0))];
                    p->free();
                }
            }
        }
        assert(planner.plansMade() == 2 * rounds && planned.size() == 3);
        for (const auto& [queue, count] : planned) assert(std::abs(sent[queue] - count) <= 2 * 12);
        assert(sent[topology.queues_switch_switch[1][0]] < 0.75 * 2 * rounds * packets); // not all of them minimal
    }
    const auto invalid = [&](auto change) {
        auto changed = config;
        change(changed);
        try { changed.validate(); } catch (const std::invalid_argument&) { return true; }
        return false;
    };
    assert(!invalid([](auto&) {}));
    assert(invalid([](auto& c) { c.routing.live_packets = "retransmissions"; })); // the plan needs every packet
    assert(!invalid([](auto& c) { c.routing.plan_scope = "sending"; c.routing.plan_delay_us = 5; }));
    assert(!invalid([](auto& c) { c.routing.plan_scope = "phase"; }) && invalid([](auto& c) { c.routing.plan_scope = "x"; }));
    assert(invalid([](auto& c) { c.routing.plan_scope = "sending"; c.routing.traffic_plan = false; }));
    assert(invalid([](auto& c) { c.routing.plan_delay_us = 5; }));
    assert(invalid([](auto& c) { c.routing.plan_scope = "sending"; c.routing.plan_delay_us = -1; }));
    assert(invalid([](auto& c) { c.runtime.granularity = MessageletConfig::Granularity::Packet; }));
    assert(invalid([](auto& c) { c.routing.live_queue = "x"; }));
    assert(invalid([](auto& c) { c.routing.traffic_plan = false; c.routing.live_packets = "none"; })); // "whole" alone
    assert(invalid([](auto& c) { c.routing.reroute_retransmissions = false; }));
    DragonflySwitch::configureEntryRouting({});
    events.setEndtime(0);
}

// "static_graph": the most work after the flow goes first, whenever it started; of equal flows the oldest.
void checkStaticGraphPriority() {
    auto& events = EventList::getTheEventList();
    DragonflySwitch::set_config(DragonflySwitch::ENTRY_SWITCH, false, 64);
    MessageletConfig config;
    config.runtime.routing_mode = MessageletConfig::RoutingMode::ENTRY_SWITCH;
    config.scheduling.priority_dequeue = true;
    config.scheduling.priority_source = "static_graph";
    config.validate();
    DragonflySwitch::configureEntryRouting(config);
    DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
    topology.construct_topology(4, 2, 2);
    using G = GraStaticGraph;
    topology.initializeGraStaticGraphs({{0, {
        {G::Type::COMM, 7, 8192, {3}}, {G::Type::COMM, 8, 8192, {4}}, {G::Type::COMM, 9, 8192, {4}},
        {G::Type::COMP, 0, 5, {}}, {G::Type::COMP, 0, 6, {}}}}});
    std::vector<std::unique_ptr<PacketFlow>> flows;
    const auto score = [&](uint64_t flow_id, uint64_t start) {
        flows.push_back(std::make_unique<PacketFlow>(nullptr));
        Route empty;
        auto* p = UecDataPacket::newpkt(*flows.back(), empty, 0, 4160, UecDataPacket::DATA_PULL, 0, 12);
        p->set_src(4);
        p->set_messagelet({{0, flow_id, 0}, {8192, 1}, start});
        static_cast<DragonflySwitch*>(topology.switches[1])->getNextHop(*p, nullptr);
        const auto value = *p->service_priority();
        p->free();
        return value;
    };
    const uint64_t second = 1000000000000;
    const auto less = score(7, 0), later = score(8, 9 * second), latest = score(9, 9 * second + 64);
    assert(later > less && later == latest + 1);
    config.runtime.granularity = MessageletConfig::Granularity::Packet;
    bool rejected = false;
    try { config.validate(); } catch (const std::invalid_argument&) { rejected = true; }
    assert(rejected);
    DragonflySwitch::configureEntryRouting({});
}

// A copy trimmed while waiting must count in the cell of its own arrival, not in a later one.
// Diagnostic scores: the flow that started first, or the score that a file gives to every flow.
void checkFlowStartAndFilePriority() {
    auto& events = EventList::getTheEventList();
    DragonflySwitch::set_config(DragonflySwitch::ENTRY_SWITCH, false, 64);
    const std::string path = "flow_scores_test.txt";
    const auto write = [&](const std::string& text) { std::ofstream(path) << text; };
    write("7 1.5\n8 -3e9\n");
    PacketFlow flow(nullptr), other(nullptr), third(nullptr);
    Route empty;
    for (const std::string source : {"flow_start", "file"}) {
        MessageletConfig config;
        config.runtime.routing_mode = MessageletConfig::RoutingMode::ENTRY_SWITCH;
        config.scheduling.priority_dequeue = true;
        config.scheduling.priority_source = source;
        if (source == "file") config.scheduling.priority_file = path;
        config.validate();
        DragonflySwitch::configureEntryRouting(config);
        if (source == "file") DragonflySwitch::loadFlowScores(path);
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(4, 2, 2);
        auto& entry = *static_cast<DragonflySwitch*>(topology.switches[1]);
        const auto score = [&](PacketFlow& transport, uint64_t flow_id, uint64_t seq, uint64_t start, bool retry) {
            auto* p = UecDataPacket::newpkt(transport, empty, seq, 4160,
                retry ? UecDataPacket::DATA_RTX : UecDataPacket::DATA_PULL, 0, 12);
            p->set_src(4);
            p->set_messagelet({{0, flow_id, 0}, {8192, 1}, start});
            entry.getNextHop(*p, nullptr);
            const auto value = *p->service_priority();
            p->free();
            return value;
        };
        const auto first = score(flow, 7, 0, 100, false), later = score(other, 8, 0, 200, false);
        assert(first == (source == "file" ? 1.5L : -100.0L) && later == (source == "file" ? -3e9L : -200.0L));
        assert(score(flow, 7, 0, 100, true) == first); // a retransmission keeps the score of its flow
        bool missing = false;
        try { score(third, 9, 0, 300, false); } catch (const std::invalid_argument&) { missing = true; }
        assert(missing == (source == "file"));
    }
    for (const std::string text : {"", "7 1\n7 2\n", "7 1\n8 x\n"}) {
        write(text);
        bool rejected = false;
        try { DragonflySwitch::loadFlowScores(path); } catch (const std::invalid_argument&) { rejected = true; }
        assert(rejected);
    }
    std::remove(path.c_str());
    const auto invalid = [](auto change) {
        MessageletConfig config;
        config.runtime.routing_mode = MessageletConfig::RoutingMode::ENTRY_SWITCH;
        change(config);
        try { config.validate(); } catch (const std::invalid_argument&) { return true; }
        return false;
    };
    assert(invalid([](auto& c) { c.scheduling.priority_source = "flow_start"; })); // without priority dequeue
    assert(invalid([](auto& c) { c.scheduling.priority_dequeue = true; c.scheduling.priority_source = "file"; }));
    assert(invalid([](auto& c) { c.scheduling.priority_dequeue = true; c.scheduling.priority_file = "f"; }));
    assert(invalid([](auto& c) { c.scheduling.nic_order = "x"; }));
    for (const std::string source : {"static_graph", "flow_start", "strategy"})
        for (const std::string work : {"path", "nic", "x"})
            assert(invalid([&](auto& c) { c.scheduling.priority_dequeue = true; c.scheduling.priority_source = source;
                                          c.scheduling.static_work = work; }) ==
                   (work == "x" || (work == "nic" && source != "static_graph")));
    for (const double evidence : {-0.1, 0.0, 0.4})
        for (const std::string work : {"path", "nic"})
            assert(invalid([&](auto& c) { c.scheduling.priority_dequeue = true; c.scheduling.priority_source = "static_graph";
                                          c.scheduling.static_work = work; c.scheduling.speed_evidence = evidence; }) ==
                   (evidence < 0 || (evidence > 0 && work == "path")));
    for (const char* order : {"tail", "oldest_flow", "oldest_serial"})
        assert(invalid([&](auto& c) { c.scheduling.nic_order = order; c.scheduling.nic_ties = "destination"; }) ==
               (std::string(order) == "oldest_serial"));
    assert(invalid([](auto& c) { c.scheduling.nic_order = "tail"; c.scheduling.nic_ties = "x"; }));
    for (const char* order : {"oldest_flow", "oldest_serial", "tail", "deadline", "random", "oldest_random"})
        assert(!invalid([&](auto& c) { c.scheduling.nic_order = order; }));
    assert(invalid([](auto& c) { c.routing.dag_move = true; })); // without dag_ways
    assert(invalid([](auto& c) { c.scheduling.trim_victim = "least_urgent"; })); // without priority dequeue
    assert(invalid([](auto& c) { c.scheduling.priority_dequeue = true; c.scheduling.trim_victim = "x"; }));
    assert(!invalid([](auto& c) { c.scheduling.priority_dequeue = true; c.scheduling.trim_victim = "least_urgent"; }));
}

void checkReturnCells() {
    RtxDiagnosis::enable("rtx_diagnosis_test", 100, 1); // writes its files to the working directory
    auto& log = *RtxDiagnosis::get();
    auto& q = log.queue("test", 5000);
    PacketFlow flow(nullptr);
    Route route;
    auto copy = [&](UecBasePacket::PacketType type) { return UecDataPacket::newpkt(flow, route, 0, 4160, type, 0); };
    log.flow(flow.flow_id());
    log.occupancy(q, 10000, timeFromUs(1.0)); // stays above the ECN minimum
    auto* first = copy(UecBasePacket::DATA_PULL);
    log.arrival(q, *first, timeFromUs(10.0));
    log.trimmed(q, *first, false, timeFromUs(10.0));
    auto* waiting = copy(UecBasePacket::DATA_PULL); // an original copy: never a return
    log.arrival(q, *waiting, timeFromUs(11.0));
    auto* retry = copy(UecBasePacket::DATA_RTX);
    log.arrival(q, *retry, timeFromUs(11.9));
    log.trimmed(q, *retry, true, timeFromUs(12.1));
    log.trimmed(q, *waiting, true, timeFromUs(12.2));
    for (int state = 0; state < RtxDiagnosis::DRAINED_STATES; ++state)
        for (int gap = 0; gap < RtxDiagnosis::kGapBuckets; ++gap) {
            const uint64_t expected = state == RtxDiagnosis::STAYED_CONGESTED && gap == 1; // [1, 2) us
            assert(q.returns[state][gap].arrivals == expected && q.returns[state][gap].trims == expected);
        }
    assert(log.find(flow.flow_id())->retrim_same_queue == 2);
    for (auto* p : {first, waiting, retry}) p->free();
}

void checkRuntimeFreezingAndRetransmission(MessageletRuntime::Granularity granularity,
                                          bool transparent = false, bool entry = false) {
    auto& events = EventList::getTheEventList();
    events.setEndtime(timeFromMs(10));
    const auto routing = entry ? DragonflySwitch::ENTRY_SWITCH :
        (transparent ? DragonflySwitch::UGAL_L : DragonflySwitch::SOURCE);
    DragonflySwitch::set_config(routing, false, 64);
    DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
    topology.construct_topology(2, 4, 2);
    CaptureQueue capture(events, *topology.queues_host_switch[0][0]);
    topology.queues_host_switch[0][0] = &capture;

    AtlahsDragonflyApi api;
    api.setDragonflyTopology(&topology);
    api.setEventList(&events);
    api.linkspeed = topology.get_linkspeed();
    api.total_nodes = topology.get_no_hosts();
    const auto rtt = topology.get_max_rtt(routing, UecSrc::_mtu, 64);
    api.setMaxRtt(rtt);
    UecSrc::_sender_based_cc = true;
    UecSrc::_receiver_based_cc = false;
    UecSrc::initNsccParams(rtt, api.linkspeed, 0, -1, true);
    UecSrc::_global_node_count = api.total_nodes;
    LogSimInterface lgs(nullptr, nullptr, events, nullptr, nullptr);
    lgs.set_protocol(UEC_PROTOCOL);
    api.setLogSimInterface(&lgs);
    uint32_t entropy_calls = 0;
    api.setMultipathFactory([&]() -> std::unique_ptr<UecMultipath> {
        if (transparent)
            return std::make_unique<CountingMultipath>(entropy_calls);
        return std::make_unique<UecMpOblivious>(64, false);
    });
    api.Setup();

    auto& runtime = api.getMessageletRuntime();
    char config_path[] = "/tmp/htsim-network-decision-XXXXXX";
    const int config_fd = mkstemp(config_path);
    assert(config_fd >= 0);
    close(config_fd);
    {
        std::ofstream config(config_path);
        config << "{\"runtime\":{\"mode\":\"" << (transparent ? "transparent" : "label")
               << "\",\"routing_mode\":\"" << (entry ? "ENTRY_SWITCH" : "SOURCE")
               << "\",\"granularity\":\""
               << MessageletConfig::granularityName(granularity) << "\"},\"messagelet\":{\"size_bytes\":"
               << (granularity == MessageletRuntime::Granularity::Messagelet ? 8192 : 0)
               << "},\"routing\":{\"network_decision\":\""
               << (entry ? "commitment_aware_ugal" : "none") << "\"}}";
    }
    runtime.loadConfig(config_path);
    if (entry) {
        std::ofstream metadata(config_path);
        metadata << R"({"schema_version":1,"workload":{"p2p_flows":1},"flows":{"41":{
            "flow_id":41,"src":0,"dst":16,"tag":7,"bytes":1000000,"send_task":{"rank":0,"task_id":0}}}})";
        metadata.close();
        runtime.loadFlowMetadata(config_path);
    }
    std::remove(config_path);
    std::vector<uint64_t> calls;
    if (!transparent && !entry)
        runtime.setNetworkDecision(std::make_unique<AlternatingPolicy>(calls));
    runtime.submit(SendEvent(0, 16, 1000000, 7, 0), graph_node_properties{});
    assert(events.doNextEvent());
    assert(!api.uec_nics[0]->_active_srcs.empty());
    auto& source = *api.uec_nics[0]->_active_srcs.front();
    if (entry) {
        assert(calls.empty());
        // The source has emitted data but no packet has reached the switch.
        assert(topology.groupRoutingAgent(0).snapshot().messagelets.empty());
        bool retransmitted = false;
        for (unsigned step = 0; step < 200000 && events.doNextEvent(); ++step) {
            if (capture.records.back().retransmitted) { retransmitted = true; break; }
        }
        assert(retransmitted && capture.records.size() > 7);
        for (size_t i = 0; i < 7; ++i) {
            const auto& record = capture.records[i];
            assert(record.path_id == UINT32_MAX && record.messagelet);
            assert(record.messagelet->key == (MessageletKey{0, 41, i / 2}));
            assert(record.messagelet->meta == (MessageletMeta{8192, 123}));
        }
        const auto& first = *capture.records.front().messagelet;
        const auto& retry = *capture.records.back().messagelet;
        assert(retry.key == first.key && retry.meta == first.meta);
        assert(capture.records.back().path_id == UINT32_MAX);
        const auto& state = runtime.flowState(source);
        assert(state.messagelet_routes.empty() && state.finalized_routes.empty());
        bool rejected = false;
        try { runtime.pathIdForMessagelet(source, 0); }
        catch (const std::logic_error&) { rejected = true; }
        assert(rejected);
        return;
    }
    if (transparent) {
        assert(runtime.transparent());
        assert(source._messagelet_runtime == nullptr);
        assert(calls.empty() && entropy_calls == 1);
        unsigned rejected = 0;
        try {
            runtime.pathIdForMessagelet(source, 0);
        } catch (const std::logic_error&) { ++rejected; }
        try {
            runtime.setMessageletRoute(source, 0, {});
        } catch (const std::logic_error&) { ++rejected; }
        try {
            runtime.setNetworkDecision(std::make_unique<AlternatingPolicy>(calls));
        } catch (const std::logic_error&) { ++rejected; }
        assert(rejected == 3);
        bool saw_retransmission = false;
        for (unsigned step = 0; step < 200000 && events.doNextEvent(); ++step) {
            const auto& last = capture.records.back();
            if (last.seqno == 0 && last.retransmitted) {
                // The original transport asks multipath for fresh entropy on
                // retransmission. The switch, rather than this value, routes it.
                assert(last.path_id != capture.records.front().path_id);
                saw_retransmission = true;
                break;
            }
        }
        assert(saw_retransmission);
        assert(capture.records.size() == entropy_calls);
        for (size_t packet = 0; packet < capture.records.size(); ++packet)
            assert(capture.records[packet].path_id == packet);
        const auto& state = runtime.flowState(source);
        assert(state.messagelet_routes.empty() && state.finalized_routes.empty());
        assert(state.default_route.description == "transparent");
        return;
    }
    assert(runtime.granularity(source) == granularity);
    assert(calls == std::vector<uint64_t>{0});
    const uint32_t original = runtime.pathIdForMessagelet(source, 0);
    assert(calls.size() == 1);
    bool rejected = false;
    try {
        runtime.setMessageletRoute(source, 0, {});
    } catch (const std::logic_error&) {
        rejected = true;
    }
    assert(rejected);
    if (granularity != MessageletRuntime::Granularity::Flow) {
        // Check future overrides without creating artificial decisions for gaps.
        NetworkRoute override;
        override.path_id = 11u << 16;
        runtime.setMessageletRoute(source, 5, override);
        assert(runtime.pathIdForMessagelet(source, 5) == override.path_id);
        assert(calls.size() == 1);
        for (unsigned step = 0; calls.size() < 4 && step < 10000; ++step) {
            assert(events.doNextEvent());
        }
        assert((calls == std::vector<uint64_t>{0, 1, 2, 3}));
        const unsigned packets_per_messagelet = granularity == MessageletRuntime::Granularity::Packet ? 1 : 2;
        const unsigned inspected_packets = 3 * packets_per_messagelet + 1;
        assert(capture.records.size() >= inspected_packets);
        for (size_t packet = 0; packet < inspected_packets; ++packet) {
            assert(!capture.records[packet].retransmitted);
            const uint32_t expected = (packet / packets_per_messagelet) % 2 == 0 ?
                                          (11u << 16) : (1u << 16 | 14u);
            assert(capture.records[packet].path_id == expected);
        }
    }

    // Replace the policy while old packets are in flight. The first flow's
    // messagelet and retransmission must retain the original path label.
    runtime.setNetworkDecision(std::make_unique<UgalLNetworkDecision>());
    assert(runtime.pathIdForMessagelet(source, 0) == original);
    bool saw_retransmission = false;
    for (unsigned step = 0; step < 200000 && events.doNextEvent(); ++step) {
        for (const auto& record : capture.records) {
            if (record.seqno == 0 && record.retransmitted) {
                assert(record.path_id == original);
                saw_retransmission = true;
            }
        }
        if (saw_retransmission)
            break;
    }
    assert(saw_retransmission);
    // Per-flow C++ configuration uses the same validated modes. Changing a
    // mode cannot alter any label that has already been returned.
    runtime.setGranularity(source, MessageletRuntime::Granularity::Packet);
    assert(runtime.granularity(source) == MessageletRuntime::Granularity::Packet);
    assert(runtime.messageletSize(source) == static_cast<uint64_t>(Packet::data_packet_size()));
    assert(runtime.pathIdForMessagelet(source, 0) == original);
    runtime.setMessageletSize(source, 12345);
    assert(runtime.granularity(source) == MessageletRuntime::Granularity::Messagelet);
    assert(runtime.messageletSize(source) == 12345);
    runtime.setGranularity(source, MessageletRuntime::Granularity::Flow);
    assert(runtime.messageletSize(source) == 1000000);
    assert(runtime.pathIdForMessagelet(source, 0) == original);
}
} // namespace

int main(int argc, char** argv) {
    Packet::set_packet_size(4160);
    if (argc > 1 && std::string(argv[1]) == "priority_dequeue") {
        checkPriorityDequeue();
        checkTrimVictim();
        checkServicePriorityCommit();
        checkJoinSlackServicePriority();
        checkFrozenKeys();
        checkFlowStartAndFilePriority();
        std::cout << "Priority dequeue tests passed\n";
        return 0;
    }
    if (argc > 1 && std::string(argv[1]) == "rtx_diagnosis") {
        checkPooledAckReset();
        checkFifoDelayCorrection();
        checkRandomPriorityAndReroute();
        checkReturnCells();
        std::cout << "Retransmission diagnosis tests passed\n";
        return 0;
    }
    if (argc > 1 && std::string(argv[1]) == "live_ways") {
        checkLiveWays();
        std::cout << "Live way tests passed\n";
        return 0;
    }
    if (argc > 1 && std::string(argv[1]) == "dag_ways") {
        checkDagWays();
        checkStaticGraphPriority();
        std::cout << "DAG way tests passed\n";
        return 0;
    }
    if (argc > 1 && std::string(argv[1]) == "entry_admission") {
        checkEntryCommitBeforeAdmission();
        std::cout << "Entry commitment tests passed\n";
        return 0;
    }
    assert(!makeNetworkDecision("none"));
    assert(makeNetworkDecision("ugal_l"));
    bool rejected = false;
    try {
        makeNetworkDecision("unknown");
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    assert(rejected);
    checkUgalCosts();
    checkGroupCommitments();
    checkGrowingModularVector();
    checkEgressCandidates();
    checkUgalG();
    auto granularity = MessageletRuntime::Granularity::Messagelet;
    if (argc > 1 && std::string(argv[1]) == "flow")
        granularity = MessageletRuntime::Granularity::Flow;
    if (argc > 1 && std::string(argv[1]) == "packet")
        granularity = MessageletRuntime::Granularity::Packet;
    const bool transparent = argc > 1 && std::string(argv[1]) == "transparent";
    const bool entry = argc > 1 && std::string(argv[1]) == "entry";
    checkRuntimeFreezingAndRetransmission(granularity, transparent, entry);
    std::cout << "Network decision tests passed\n";
}
