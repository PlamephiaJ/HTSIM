// -*- c-basic-offset: 4; indent-tabs-mode: nil -*-
#include "dragonfly_switch.h"
#include <algorithm>
#include <fstream>
#include <iomanip>
#include <limits>
#include <numeric>
#include <random>
#include <sstream>
#include <stdexcept>
#include "config.h"
#include "dragonfly_topology.h"
#include "dragonfly_source_route.h"
#include "data_collector.h"
#include "uec.h"
#include "rtx_diagnosis.h"

bool DragonflySwitch::_trim_disable = false;
uint16_t DragonflySwitch::_trim_size = 0;
DragonflySwitch::RoutingStrategy DragonflySwitch::_routing_strategy = DragonflySwitch::MINIMAL;
uint32_t DragonflySwitch::_routing_seed = 33;
MessageletConfig DragonflySwitch::_entry_config;
std::unordered_map<uint64_t, double> DragonflySwitch::_flow_scores;
std::unordered_map<const BaseQueue*, mem_b> DragonflySwitch::_in_pipe;

string ntoa(double n);
string itoa(uint64_t n);

DragonflySwitch::DragonflySwitch(EventList& event_list,
                                 string name,
                                 SwitchType type,
                                 uint32_t id,
                                 simtime_picosec delay,
                                 DragonflyTopology* topo)
    : Switch(event_list, name) {
    _id = id;
    _fib = new RouteTable();

    _type = type;
    _topo = topo;
    _a = topo->get_a();
    _h = topo->get_h();
    _no_groups = topo->get_no_groups();

    _pipe = new CallbackPipe(delay, event_list, this);

    _generator = std::mt19937(_routing_seed);
    _egress_generator = std::mt19937(_routing_seed + 1000003u * (id + 1));
    _dist_a = std::uniform_int_distribution<>(0, _a - 1);
    _dist_h = std::uniform_int_distribution<>(0, _h - 1);

    for (uint32_t n = (_id / _a) * _a; n < ((_id / _a) * _a) + _a; n++)
        _neighbours.insert(n);
    for (uint32_t global_link = 0; global_link < _h; global_link++)
        _neighbours.insert(topo->get_target_switch(_id, global_link));
}

void DragonflySwitch::receivePacket(Packet& pkt) {
    if (_packets.find(&pkt) == _packets.end()) {
        _packets[&pkt] = true;
        const Route* next_hop = getNextHop(pkt, NULL);
        pkt.set_route(*next_hop);
        if (_entry_config.routing.live_packets != "none" || _entry_config.routing.dag_ways != "none")
            _in_pipe[static_cast<const BaseQueue*>(next_hop->at(0))] += pkt.size();
        _pipe->receivePacket(pkt);
    } else {
        _packets.erase(&pkt);
        if (_entry_config.routing.live_packets != "none" || _entry_config.routing.dag_ways != "none")
            _in_pipe.at(static_cast<const BaseQueue*>(pkt.route()->at(0))) -= pkt.size();
        pkt.sendOn();
    }
}

void DragonflySwitch::addHostPort(int addr, int flowid, PacketSink* transport) {
    uint32_t i = _topo->get_host_switch(addr);
    uint32_t j = addr;
    Route* route = new Route();
    route->push_back(_topo->queues_switch_host[i][j]);
    route->push_back(_topo->pipes_switch_host[i][j]);
    route->push_back(transport);
    _fib->addHostRoute(addr, route, flowid);
}

void DragonflySwitch::permute_paths(vector<FibEntry*>* routes) {
    throw std::logic_error("Not implemented");
}

uint32_t DragonflySwitch::get_next_switch_minimal(uint32_t this_switch, uint32_t dst_switch) {
    uint32_t this_group = this_switch / _a;
    uint32_t dst_group = dst_switch / _a;

    // Next: switch within the same group as this switch
    if (this_group == dst_group)
        return dst_switch;

    // Next: different group - 2 options

    // Get switch within this group that connects to the dst group
    uint32_t group_switch = _topo->get_group_switch(this_group, dst_group);

    // Option 1: route within group to the switch that connects to the dst group
    if (this_switch != group_switch)
        return group_switch;

    // Option 2: this switch directly connects to the dst group
    uint32_t dst_group_switch = _topo->get_group_switch(dst_group, this_group);
    return dst_group_switch;
}

uint32_t DragonflySwitch::get_next_switch_valiant(uint32_t this_switch,
                                                  uint32_t src_switch,
                                                  uint32_t dst_switch) {
    uint32_t this_group = this_switch / _a;
    uint32_t src_group = src_switch / _a;
    uint32_t dst_group = dst_switch / _a;

    uint32_t next_switch;

    // Next: route to intermediate group G_i
    if (this_group == src_group && src_group != dst_group) {
        // Select random switch within this group [0, a)
        if (this_switch == src_switch) {
            next_switch = (this_group * _a) + _dist_a(_generator);
            if (this_switch == next_switch)
                next_switch = _topo->get_target_switch(this_switch, _dist_h(_generator));
            return next_switch;
        }

        // Select random global link [0, h) from this switch
        next_switch = _topo->get_target_switch(this_switch, _dist_h(_generator));
        return next_switch;
    }

    // Next: route to intermediate switch within G_s (G_i = G_s = G_d) => RVAL improvement
    if (this_group == src_group && src_group == dst_group) {
        if (this_switch == src_switch) {
            // There is no third switch to sample when a == 2. The old
            // fallback after the rejection loop was unreachable (and omitted
            // the group offset). The only available next hop is dst_switch.
            if (_a == 2)
                return dst_switch;
            do {
                next_switch = (this_group * _a) + _dist_a(_generator);
            } while (next_switch == this_switch || next_switch == dst_switch);
            return next_switch;
        }
        return dst_switch;
    }

    // Next: switch within the same group as this switch
    if (this_group == dst_group)
        return dst_switch;

    // Get switch within this group that connects to the dst group
    uint32_t group_switch = _topo->get_group_switch(this_group, dst_group);

    // Option 1: route within group to the switch that connects to the dst group
    if (this_switch != group_switch)
        return group_switch;

    // Option 2: this switch directly connects to the dst group
    uint32_t dst_group_switch = _topo->get_group_switch(dst_group, this_group);
    return dst_group_switch;
}

uint32_t DragonflySwitch::get_next_switch_source(uint32_t this_switch,
                                                 uint32_t src_switch,
                                                 uint32_t dst_switch,
                                                 uint32_t hop_one_switch,
                                                 uint32_t hop_two_switch) {
    uint32_t this_group = this_switch / _a;
    uint32_t src_group = src_switch / _a;
    uint32_t dst_group = dst_switch / _a;

    // Next: route to intermediate group G_i
    if (this_group == src_group && src_group != dst_group) {
        // Hop 1 choice (with or outside G_s)
        if (this_switch == src_switch) {
            if (_neighbours.find(hop_one_switch) == _neighbours.end())
                throw std::logic_error("Incorrect 'path_id' - hop_one_switch");
            return hop_one_switch;
        }
        // Hop 2 choice
        if (_neighbours.find(hop_two_switch) == _neighbours.end())
            throw std::logic_error("Incorrect 'path_id' - hop_two_switch");
        return hop_two_switch;
    }

    // Next: route to intermediate switch within G_s (G_i = G_s = G_d) => RVAL improvement
    if (this_group == src_group && src_group == dst_group) {
        // Hop 1 choice (intermediate hop within src_group or direct dst_switch)
        if (this_switch == src_switch) {
            if (_neighbours.find(hop_one_switch) == _neighbours.end())
                throw std::logic_error("Incorrect 'path_id' - hop_one_switch");
            return hop_one_switch;
        }
        return dst_switch;
    }

    // Next: switch within the same group as this switch
    if (this_group == dst_group)
        return dst_switch;

    // Get switch within this group that connects to the dst group
    uint32_t group_switch = _topo->get_group_switch(this_group, dst_group);

    // Option 1: route within group to the switch that connects to the dst group
    if (this_switch != group_switch)
        return group_switch;

    // Option 2: this switch directly connects to the dst group
    uint32_t dst_group_switch = _topo->get_group_switch(dst_group, this_group);
    return dst_group_switch;
}

FibEntry* DragonflySwitch::get_fib_entry(uint32_t next_switch) {
    if (_fib_entries.find(next_switch) != _fib_entries.end())
        return _fib_entries[next_switch];

    Route* route = new Route();
    route->push_back(_topo->queues_switch_switch[_id][next_switch]);
    route->push_back(_topo->pipes_switch_switch[_id][next_switch]);
    route->push_back(_topo->queues_switch_switch[_id][next_switch]->getRemoteEndpoint());
    FibEntry* fib_entry = new FibEntry(route, 1, DOWN);
    _fib_entries[next_switch] = fib_entry;

    return fib_entry;
}

DragonflySwitch::UgalDecision DragonflySwitch::ugalDecision(uint32_t src_switch,
                                                          uint32_t dst_switch,
                                                          const PressureQuery& pressure) {
    UgalDecision decision;
    if (_id == dst_switch) {
        return decision;
    }
    decision.next_min = get_next_switch_minimal(_id, dst_switch);
    decision.next_val = get_next_switch_valiant(_id, src_switch, dst_switch);
    decision.next_switch = decision.next_min;

    if (decision.next_min != decision.next_val) {
        decision.compared = true;
        Queue* q_min = _topo->queues_switch_switch[_id][decision.next_min];
        Queue* q_val = _topo->queues_switch_switch[_id][decision.next_val];

        // Keep HTSim's hop-count walk and RNG draw order. In particular, the
        // Valiant walk may sample a global link after the first local hop.
        uint32_t tmp_switch = decision.next_min;
        decision.h_min = 1;
        while (tmp_switch != dst_switch) {
            tmp_switch = get_next_switch_minimal(tmp_switch, dst_switch);
            decision.h_min++;
        }

        tmp_switch = decision.next_val;
        decision.h_val = 1;
        uint32_t val_second = 0;
        while (tmp_switch != dst_switch) {
            tmp_switch = get_next_switch_valiant(tmp_switch, src_switch, dst_switch);
            if (decision.h_val == 1)
                val_second = tmp_switch;
            decision.h_val++;
        }

        decision.q_min = q_min->queuesize();
        decision.q_val = q_val->queuesize();
        // Strict inequality: equal costs select minimal, without a bias,
        // threshold, normalized utilization, or remote queue observations.
        if (pressure) {
            const auto min_second = decision.next_min == dst_switch ? 0 :
                get_next_switch_minimal(decision.next_min, dst_switch);
            const double min_pressure = pressure(decision.next_min, min_second);
            const double val_pressure = pressure(decision.next_val, val_second);
            decision.use_valiant = min_pressure * decision.h_min > val_pressure * decision.h_val;
        } else {
            decision.use_valiant = decision.q_min * decision.h_min >
                                   decision.q_val * decision.h_val;
        }
        if (decision.use_valiant) {
            decision.next_switch = decision.next_val;
            decision.second_switch = val_second;
            return decision;
        }
    }

    if (decision.next_switch != dst_switch) {
        decision.second_switch = get_next_switch_minimal(decision.next_switch, dst_switch);
    }
    return decision;
}

DragonflySwitch::UgalDecision DragonflySwitch::egressUgalDecision(uint32_t src_switch,
                                                                uint32_t dst_switch,
                                                                const PressureQuery& pressure,
                                                                uint32_t candidates) {
    const uint32_t group = src_switch / _a;
    if (_id != src_switch || !pressure || candidates == 0 || dst_switch / _a == group)
        throw std::logic_error("Egress-aware UGAL needs the source switch, a pressure query, "
                               "candidates > 0 and an inter-group destination");
    auto hops_from = [&](uint32_t sw) {
        uint32_t hops = 0;
        while (sw != dst_switch) {
            sw = get_next_switch_minimal(sw, dst_switch);
            ++hops;
        }
        return hops;
    };
    UgalDecision decision;
    decision.next_min = get_next_switch_minimal(src_switch, dst_switch);
    const uint32_t min_second = decision.next_min == dst_switch ? 0 :
        get_next_switch_minimal(decision.next_min, dst_switch);
    const std::pair<uint32_t, uint32_t> min_egress = decision.next_min / _a == group ?
        std::make_pair(decision.next_min, min_second) : std::make_pair(src_switch, decision.next_min);
    decision.h_min = hops_from(src_switch);

    struct Candidate { uint32_t first, second, hops; };
    std::vector<Candidate> all;
    for (uint32_t egress = group * _a; egress < (group + 1) * _a; ++egress) {
        for (uint32_t link = 0; link < _h; ++link) {
            const uint32_t remote = _topo->get_target_switch(egress, link);
            if (std::make_pair(egress, remote) == min_egress) continue;
            if (egress == src_switch) {
                all.push_back({remote, remote == dst_switch ? 0 : get_next_switch_minimal(remote, dst_switch),
                               1 + hops_from(remote)});
            } else {
                all.push_back({egress, remote, 2 + hops_from(remote)});
            }
        }
    }
    decision.next_switch = decision.next_min;
    decision.second_switch = min_second;
    if (all.empty()) return decision;
    // Partial Fisher-Yates: the first `count` entries are a uniform sample.
    const auto count = std::min<size_t>(candidates, all.size());
    if (count < all.size()) {
        for (size_t i = 0; i < count; ++i) {
            std::uniform_int_distribution<size_t> pick(i, all.size() - 1);
            std::swap(all[i], all[pick(_egress_generator)]);
        }
    }
    const double cost_min = pressure(decision.next_min, min_second) * decision.h_min;
    size_t best = 0;
    double best_cost = 0;
    for (size_t i = 0; i < count; ++i) {
        const double cost = pressure(all[i].first, all[i].second) * all[i].hops;
        if (i == 0 || cost < best_cost) {
            best = i;
            best_cost = cost;
        }
    }
    decision.compared = true;
    decision.candidates = count;
    decision.val_index = best + 1;
    decision.next_val = all[best].first;
    decision.h_val = all[best].hops;
    decision.use_valiant = cost_min > best_cost;
    if (decision.use_valiant) {
        decision.next_switch = all[best].first;
        decision.second_switch = all[best].second;
    }
    return decision;
}

DragonflySwitch::UgalDecision DragonflySwitch::globalUgalDecision(uint32_t src_switch,
                                                                 uint32_t dst_switch) {
    const auto global_queue = [&](uint32_t first, uint32_t second) -> double {
        // `first` is the egress switch when it lies in this group, else the remote switch.
        const bool local_first = first / _a == src_switch / _a;
        const Queue* queue = local_first ? _topo->queues_switch_switch[first][second]
                                         : _topo->queues_switch_switch[src_switch][first];
        return queue->queuesize();
    };
    return egressUgalDecision(src_switch, dst_switch, global_queue, 1);
}

const std::vector<DragonflySwitch::Way>& DragonflySwitch::waysTo(uint32_t dst_switch) {
    const auto found = _ways.find(dst_switch);
    if (found != _ways.end()) return found->second;
    const uint32_t group = _id / _a;
    std::vector<Way> ways;
    // Visit `stops` in order and then continue minimally, as get_next_switch_source() does.
    auto add = [&](const std::vector<uint32_t>& stops) {
        Way way{0, {}, 0, 0, {}};
        uint32_t at = _id;
        while (at != dst_switch) {
            const uint32_t next = way.hops < stops.size() ? stops[way.hops] : get_next_switch_minimal(at, dst_switch);
            way.delay += _topo->queues_switch_switch[at][next]->serviceCapacity(
                _pipe->delay() + _topo->pipes_switch_switch[at][next]->delay()) / 8; // it returns bits
            if (at / _a == group) way.queues.push_back(_topo->queues_switch_switch[at][next]);
            else way.others.push_back(_topo->queues_switch_switch[at][next]); // out of reach
            if (way.hops < 2) way.path_id |= next << (way.hops ? 0 : 16);
            ++way.hops;
            at = next;
        }
        for (const auto& other : ways) if (other.path_id == way.path_id) return; // the minimal way again
        ways.push_back(std::move(way));
    };
    add({});
    for (uint32_t egress = group * _a; egress < (group + 1) * _a; ++egress) {
        if (dst_switch / _a == group) {
            if (egress != _id && egress != dst_switch) add({egress});
            continue;
        }
        for (uint32_t link = 0; link < _h; ++link) {
            const uint32_t remote = _topo->get_target_switch(egress, link);
            if (egress == _id) add({remote});
            else add({egress, remote});
        }
    }
    return _ways.emplace(dst_switch, std::move(ways)).first->second;
}

std::vector<std::vector<const BaseQueue*>> DragonflySwitch::linksTo(uint32_t dst_switch) {
    std::vector<std::vector<const BaseQueue*>> result;
    for (const auto& way : waysTo(dst_switch)) {
        result.emplace_back(way.queues.begin(), way.queues.end());
        result.back().insert(result.back().end(), way.others.begin(), way.others.end());
    }
    return result;
}

uint64_t DragonflySwitch::Account::total() const { return std::accumulate(sent.begin(), sent.end(), uint64_t{0}); }

void DragonflySwitch::Account::follow(const std::shared_ptr<const std::vector<double>>& next) {
    sent.resize(next->size());
    beyond.resize(next->size());
    if (shares) {
        const double bytes = total();
        for (size_t w = 0; w < sent.size(); ++w) beyond[w] += sent[w] - (*shares)[w] * bytes;
        std::fill(sent.begin(), sent.end(), 0);
    }
    shares = next;
}

uint32_t DragonflySwitch::liveWay(uint32_t dst_switch, const Packet& packet, bool planned) {
    const mem_b bytes = packet.size();
    if (_id == dst_switch) return 0;
    const bool multiply = _entry_config.routing.live_hops == "multiply";
    const bool whole = _entry_config.routing.live_queue == "whole";
    const auto& ways = waysTo(dst_switch);
    Account* account = nullptr;
    double total = bytes;
    if (auto* planner = planned ? _topo->trafficPlanner() : nullptr) {
        const auto& key = static_cast<const UecDataPacket&>(packet).messagelet()->key;
        const GraStaticGraph::FlowKey flow{key.dag_id, key.flow_id};
        if (const auto* shares = planner->shares({_id, dst_switch}, &flow)) {
            account = &_accounts[dst_switch];
            if (account->shares != *shares) account->follow(*shares);
            total += account->total();
        }
    }
    const Way* best = nullptr;
    mem_b best_cost = 0;
    for (const auto& way : ways) {
        mem_b fullest = 0;
        for (const auto* queue : way.queues) {
            const auto pipe = _in_pipe.find(queue);
            fullest = std::max(fullest, (whole ? queue->queuesize() : queue->queuesizeFor(packet)) +
                                            (pipe == _in_pipe.end() ? 0 : pipe->second));
        }
        // What was sent here beyond the share waits somewhere on a busy way, in this group or another.
        if (const size_t w = &way - ways.data(); account)
            fullest = std::max<mem_b>(fullest, account->sent[w] - (*account->shares)[w] * total + account->beyond[w]);
        const mem_b cost = (multiply ? fullest * way.hops : fullest) + bytes * way.hops + way.delay;
        if (!best || cost < best_cost) {
            best = &way;
            best_cost = cost;
        }
    }
    if (account) account->sent[best - ways.data()] += bytes;
    return best->path_id;
}

uint32_t DragonflySwitch::get_next_switch_ugal_g(Packet& pkt, uint32_t src_switch, uint32_t dst_switch) {
    const uint32_t group = _id / _a;
    // Only the source group chooses a global channel. Traffic within a group has none to
    // balance and stays minimal, as does everything after the first global hop.
    if (group != src_switch / _a || group == dst_switch / _a)
        return get_next_switch_minimal(_id, dst_switch);
    if (_id != src_switch) {
        if (!_neighbours.count(pkt.ugal_global_hop()))
            throw std::logic_error("UGAL_G packet has no global channel at this egress switch");
        return pkt.ugal_global_hop();
    }
    const auto decision = globalUgalDecision(src_switch, dst_switch);
    pkt.set_ugal_global_hop(decision.next_switch / _a == group ? decision.second_switch
                                                               : decision.next_switch);
    return decision.next_switch;
}

DragonflySwitch::UgalDecision DragonflySwitch::previewUgalDecision(
    uint32_t src_switch, uint32_t dst_switch, const PressureQuery& pressure) {
    const auto saved = _generator;
    try {
        const auto result = ugalDecision(src_switch, dst_switch, pressure);
        _generator = saved;
        return result;
    } catch (...) {
        _generator = saved;
        throw;
    }
}

long double DragonflySwitch::randomPriority(const MessageletKey& key) {
    // splitmix64 of (routing seed, DAG, flow): one score per flow, independent of time and DAG shape.
    uint64_t x = (uint64_t{_routing_seed} << 40) ^ (key.dag_id << 32) ^ key.flow_id;
    for (int round = 0; round < 2; ++round) {
        x += 0x9e3779b97f4a7c15ull;
        x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ull;
        x = (x ^ (x >> 27)) * 0x94d049bb133111ebull;
        x ^= x >> 31;
    }
    return x / 18446744073709551616.0L;
}

void DragonflySwitch::loadFlowScores(const std::string& path) {
    std::ifstream in(path);
    if (!in) throw std::runtime_error("Cannot open flow scores " + path);
    _flow_scores.clear();
    uint64_t flow_id = 0;
    double score = 0;
    while (in >> flow_id >> score)
        if (!_flow_scores.emplace(flow_id, score).second)
            throw std::invalid_argument("Duplicate flow " + std::to_string(flow_id) + " in " + path);
    if (!in.eof() || _flow_scores.empty()) throw std::invalid_argument("Malformed flow scores " + path);
}

long double DragonflySwitch::diagnosticPriority(const MessageletInfo& info) const {
    const auto& source = _entry_config.scheduling.priority_source;
    if (source == "random") return randomPriority(info.key);
    if (source == "flow_start") return -static_cast<long double>(info.flow_start_ps);
    if (source == "static_graph") {
        if (const auto* measured = _topo->groupRoutingAgent(_id / _a).measuredWork()) {
            // As below, but the length of the work itself: ranks of different versions could not be compared.
            if (info.flow_start_ps >> 44) throw std::overflow_error("static_graph score out of range");
            return static_cast<long double>(measured->level({info.key.dag_id, info.key.flow_id}) << 38) -
                static_cast<long double>(info.flow_start_ps >> 6);
        }
        // Exact in the 64 bits of a long double: 2^26 different lengths of work, 17 s in steps of 64 ps.
        const auto rank = _topo->groupRoutingAgent(_id / _a).staticGraph().workAfterRank(
            {info.key.dag_id, info.key.flow_id}, info.meta.mlet_size);
        if (rank >> 26 || info.flow_start_ps >> 44) throw std::overflow_error("static_graph score out of range");
        return static_cast<long double>(rank << 38) - static_cast<long double>(info.flow_start_ps >> 6);
    }
    const auto score = _flow_scores.find(info.key.flow_id);
    if (score == _flow_scores.end())
        throw std::invalid_argument("No score for flow " + std::to_string(info.key.flow_id));
    return score->second;
}

DragonflySwitch::Arrival DragonflySwitch::dagWay(uint32_t dst_switch, const UecDataPacket& packet, uint64_t bytes,
                                                 const uint32_t* only) {
    const bool size_only = _entry_config.routing.dag_ways == "size";
    const auto& gra = _topo->groupRoutingAgent(_id / _a);
    const long double score = packet.service_priority().value_or(-1e30L); // minus the deadline
    Arrival best{std::numeric_limits<long double>::infinity(), nullptr};
    for (const auto& way : waysTo(dst_switch)) {
        if (only && way.path_id != *only) continue;
        long double wait = 0;
        for (auto* link : way.queues) {
            const auto pipe = _in_pipe.find(link);
            uint64_t ahead = (pipe == _in_pipe.end() ? 0 : pipe->second) +
                (size_only ? link->queuesize() : link->queuesizeFor(packet));
            for (const auto& [other, flow] : gra.assignedTo(link))
                if (!(other == packet.messagelet()->key) && (size_only || flow->score >= score)) ahead += flow->bytes;
            wait = std::max(wait, ahead * (long double)link->nsPerByte());
        }
        const long double time = eventlist().now() / 1000.0L + wait +
            (bytes + way.hops * packet.size() + way.delay) * (long double)way.queues.front()->nsPerByte();
        if (time < best.time) best = {time, &way};
    }
    if (!best.way) throw std::logic_error("No way to the destination switch");
    return best;
}

void DragonflySwitch::routeByDeadline(UecDataPacket& packet) {
    const auto& info = *packet.messagelet();
    auto& gra = _topo->groupRoutingAgent(_id / _a);
    const uint32_t dst_switch = _topo->get_host_switch(packet.dst());
    auto found = _entry_routes.find(info.key);
    if (found == _entry_routes.end()) {
        const auto score = !_entry_config.scheduling.strategyPriority() ? std::optional<long double>(diagnosticPriority(info)) :
            gra.servicePriority(info.key, packet.src(), packet.dst(), info.meta.mlet_size, eventlist().now() / 1000);
        packet.set_service_priority(score);
        NetworkRoute route;
        if (dst_switch != _id) {
            const auto* way = dagWay(dst_switch, packet, info.meta.mlet_size).way;
            route.path_id = way->path_id;
            gra.assign(info.key, {score.value_or(-1e30L), info.meta.mlet_size, way->queues});
        }
        if (auto* log = RtxDiagnosis::get())
            log->routed(packet.flow_id(), info.key.flow_id, route.path_id,
                dst_switch != _id && route.path_id != waysTo(dst_switch).front().path_id, score ? &*score : nullptr);
        found = _entry_routes.emplace(info.key, EntryRoute{
            std::move(route), info.meta, packet.src(), packet.dst(), packet.flow_id(), score}).first;
    }
    auto& cached = found->second;
    if (!(cached.meta == info.meta) || cached.src != packet.src() || cached.dst != packet.dst() ||
        cached.transport_flow_id != packet.flow_id())
        throw std::logic_error("Inconsistent entry messagelet identity or metadata");
    packet.set_service_priority(cached.service_priority);
    packet.set_pathid(cached.route.path_id);
    if (dst_switch == _id || packet.header_only() || packet.packet_type() == UecBasePacket::DATA_PROBE) return;
    const uint64_t payload = packet.size() - UecSrc::_hdr_size;
    if (!packet.retransmitted()) {
        const uint64_t left = gra.unsent(info.key);
        if (_entry_config.routing.dag_move && left < info.meta.mlet_size) {
            const auto stay = dagWay(dst_switch, packet, left, &cached.route.path_id), to = dagWay(dst_switch, packet, left);
            if (to.time < stay.time - packet.size() * (long double)to.way->queues.front()->nsPerByte()) {
                gra.sent(info.key, left);
                gra.assign(info.key, {cached.service_priority.value_or(-1e30L), left, to.way->queues});
                cached.route.path_id = to.way->path_id;
                packet.set_pathid(cached.route.path_id);
            }
        }
        return gra.sent(info.key, payload);
    }
    packet.set_pathid(dagWay(dst_switch, packet, payload).way->path_id);
    if (packet.pathid() != cached.route.path_id)
        if (auto* log = RtxDiagnosis::get())
            if (auto* flow = log->find(packet.flow_id())) ++flow->rerouted;
}

void DragonflySwitch::routeEntryPacket(Packet& packet) {
    auto& data = static_cast<UecDataPacket&>(packet);
    const auto& info = *data.messagelet();
    if (!info.meta.mlet_size || !info.meta.total_mlet || info.key.messagelet_idx >= info.meta.total_mlet)
        throw std::logic_error("Invalid entry messagelet metadata");
    if (_entry_config.routing.dag_ways != "none") return routeByDeadline(data);
    auto& gra = _topo->groupRoutingAgent(_id / _a);
    gra.setTrace(_entry_config.logging.trace_decisions);
    gra.setEventTrace(_entry_config.logging.graEvents());
    auto found = _entry_routes.find(info.key);
    if (found == _entry_routes.end()) {
        if (!_entry_decision)
            _entry_decision = makeNetworkDecision(_entry_config.routing.network_decision,
                                                 _entry_config.routing.commitment_alpha,
                                                 _entry_config.routing.soft_claim.beta,
                                                 _entry_config.routing.valiant_candidates);
        NetworkRoute route;
        if (_entry_config.routing.liveAll()) {
            route.path_id = liveWay(_topo->get_host_switch(packet.dst()), packet);
        } else if (_entry_decision) {
            route = _entry_decision->decide({*_topo, packet.src(), packet.dst(), 0,
                info.meta.mlet_size, info.meta.mlet_size, info.key.messagelet_idx, info.key});
        } else if (_id != _topo->get_host_switch(packet.dst())) {
            const auto first = get_next_switch_minimal(_id, _topo->get_host_switch(packet.dst()));
            const auto second = first == _topo->get_host_switch(packet.dst()) ? 0 :
                get_next_switch_minimal(first, _topo->get_host_switch(packet.dst()));
            route.path_id = (first << 16) | second;
        }
        const auto corridor = gra.corridorForRoute(packet.src(), packet.dst(), route.path_id);
        const auto service_priority = !_entry_config.scheduling.strategyPriority() ?
            std::optional<long double>(diagnosticPriority(info)) : _entry_config.scheduling.priority_dequeue ?
            gra.servicePriority(info.key, packet.src(), packet.dst(), info.meta.mlet_size, eventlist().now() / 1000) :
            std::nullopt;
        if (_entry_config.logging.trace_decisions) {
            if (service_priority) {
                std::ostringstream value;
                value << std::setprecision(std::numeric_limits<long double>::max_digits10) << *service_priority;
                route.log_info.emplace("service_priority", value.str());
            }
            std::string policy_state;
            for (const auto& item : route.log_info) policy_state += item.first + "=" + item.second + ";";
            auto& collector = htsim::DataCollector::get_instance();
            auto* decisions = collector.RegisterCsvMetric("entry_decisions",
                {"time_ps", "entry_switch", "gra_version", "dag_id", "flow_id", "messagelet_index",
                 "transport_flow_id", "src_host", "dst_host", "mlet_size", "total_mlet", "path_id",
                 "route", "egress_switch", "remote_switch", "policy_state"});
            decisions->LogData({std::to_string(eventlist().now()), std::to_string(_id),
                std::to_string(gra.snapshot().version), std::to_string(info.key.dag_id),
                std::to_string(info.key.flow_id), std::to_string(info.key.messagelet_idx),
                std::to_string(packet.flow_id()), std::to_string(packet.src()), std::to_string(packet.dst()),
                std::to_string(info.meta.mlet_size), std::to_string(info.meta.total_mlet),
                std::to_string(route.path_id), route.description,
                corridor ? std::to_string(corridor->first) : "",
                corridor ? std::to_string(corridor->second) : "", policy_state});
        }
        // This executes inside getNextHop(), before the switch's delay pipe
        // can release this first packet into any egress queue. Subsequent
        // decisions therefore see its R even when Q is still zero.
        if (corridor && !_entry_config.routing.liveAll())
            gra.commit(info.key, *corridor, info.meta.mlet_size, packet.flow_id());
        else gra.routeDecided(info.key);
        if (auto* log = RtxDiagnosis::get())
            log->routed(packet.flow_id(), info.key.flow_id, route.path_id,
                corridor && corridor->second / _a != _topo->get_host_switch(packet.dst()) / _a,
                service_priority ? &*service_priority : nullptr);
        // Only the decision trace above reads the explanation; every messagelet's would stay in memory.
        if (!_entry_config.logging.trace_decisions) {
            route.log_info.clear();
            route.description = {};
        }
        found = _entry_routes.emplace(info.key, EntryRoute{
            std::move(route), info.meta, packet.src(), packet.dst(), packet.flow_id(), service_priority}).first;
    }
    auto& cached = found->second;
    if (const auto* measured = gra.measuredWork(); measured && cached.work_version != measured->version()) {
        cached.service_priority = diagnosticPriority(info); // the packets of the flow already queued keep the old one
        cached.work_version = measured->version();
    }
    if (!(cached.meta == info.meta) || cached.src != packet.src() || cached.dst != packet.dst() ||
        cached.transport_flow_id != packet.flow_id())
        throw std::logic_error("Inconsistent entry messagelet identity or metadata");
    const bool live_all = _entry_config.routing.liveAll();
    const auto corridor = live_all ? std::nullopt : gra.corridorForRoute(packet.src(), packet.dst(), cached.route.path_id);
    if (corridor && !packet.header_only() && data.packet_type() != UecBasePacket::DATA_PROBE)
        gra.bindPacketOnce(info.key, data.epsn(), packet.size() - UecSrc::_hdr_size);
    data.set_service_priority(cached.service_priority);
    packet.set_pathid(cached.route.path_id);
    if ((live_all || (_entry_config.routing.reroute_retransmissions && data.retransmitted())) && !packet.header_only()) {
        if (corridor) gra.releasePacket(packet.flow_id(), data.epsn());
        const uint64_t payload = packet.size() - UecSrc::_hdr_size;
        const uint32_t path_id = _entry_config.routing.live(data.retransmitted()) ?
            liveWay(_topo->get_host_switch(packet.dst()), packet, _entry_config.routing.traffic_plan) :
            _entry_decision->decide({*_topo, packet.src(), packet.dst(), 0,
                payload, payload, info.key.messagelet_idx, info.key}).path_id;
        packet.set_pathid(path_id);
        if (path_id != cached.route.path_id)
            if (auto* log = RtxDiagnosis::get())
                if (auto* flow = log->find(packet.flow_id())) ++flow->rerouted;
    }
}

Route* DragonflySwitch::getNextHop(Packet& pkt, BaseQueue* ingress_port) {
    uint32_t this_switch = _id;
    uint32_t src_switch = _topo->get_host_switch(pkt.src());
    uint32_t dst_switch = _topo->get_host_switch(pkt.dst());

    pkt.set_direction(DOWN);

    if (_routing_strategy == ENTRY_SWITCH && this_switch == src_switch && pkt.type() == UECDATA &&
        static_cast<const UecDataPacket&>(pkt).messagelet())
        routeEntryPacket(pkt);
    if (_routing_strategy == ENTRY_SWITCH && this_switch == src_switch && !pkt.has_pathid())
        pkt.set_pathid(0); // unlabelled control packets follow minimum routes

    // Manual valiant SOURCE paths must visit the waypoint even when source
    // and destination hosts share a switch. Keep the path label unchanged;
    // the per-packet phase is reset by set_pathid(), including on retransmits.
    if (_routing_strategy == SOURCE && pkt.type() != UECACK && pkt.type() != UECNACK &&
        (pkt.pathid() & DragonflySourceRoute::kWaypointFlag)) {
        const uint32_t waypoint = pkt.pathid() & DragonflySourceRoute::kWaypointMask;
        if (waypoint >= _a * _no_groups) {
            throw std::logic_error("Invalid SOURCE waypoint switch");
        }
        if (this_switch == waypoint) {
            pkt.set_source_route_waypoint_reached();
        }
        if (!pkt.source_route_waypoint_reached()) {
            return get_fib_entry(get_next_switch_minimal(this_switch, waypoint))->getEgressPort();
        }
        if (this_switch != dst_switch) {
            return get_fib_entry(get_next_switch_minimal(this_switch, dst_switch))->getEgressPort();
        }
        // Waypoint completed; normal host delivery below finishes the path.
    }

    // Next: host directly connected to this switch
    if (this_switch == dst_switch) {
        HostFibEntry* host_entry = _fib->getHostRoute(pkt.dst(), pkt.flow_id());
        assert(host_entry);
        return host_entry->getEgressPort();
    }

    // ACK / NACK routed through minimal routes using priority queues
    if (pkt.type() == UECACK || pkt.type() == UECNACK) {
        uint32_t next_switch = get_next_switch_minimal(this_switch, dst_switch);
        return get_fib_entry(next_switch)->getEgressPort();
    }

    switch (_routing_strategy) {
        case MINIMAL: {
            uint32_t next_switch = get_next_switch_minimal(this_switch, dst_switch);
            return get_fib_entry(next_switch)->getEgressPort();
        }

        case VALIANT: {
            uint32_t next_switch = get_next_switch_valiant(this_switch, src_switch, dst_switch);
            return get_fib_entry(next_switch)->getEgressPort();
        }

        case UGAL_L: {
            const auto decision = ugalDecision(src_switch, dst_switch);
            return get_fib_entry(decision.next_switch)->getEgressPort();
        }

        case UGAL_G:
            return get_fib_entry(get_next_switch_ugal_g(pkt, src_switch, dst_switch))->getEgressPort();

        case ENTRY_SWITCH:
            // Credit, probes and RTS do not carry original messagelet data.
            if (pkt.type() != UECDATA || !static_cast<const UecDataPacket&>(pkt).messagelet())
                return get_fib_entry(get_next_switch_minimal(this_switch, dst_switch))->getEgressPort();
            [[fallthrough]];
        case SOURCE: {
            uint32_t hop_one_switch = (pkt.pathid() >> 16) & 0xFFFF;  // Upper 16 bits
            uint32_t hop_two_switch = pkt.pathid() & 0xFFFF;          // Lower 16 bits
            uint32_t next_switch = get_next_switch_source(this_switch, src_switch, dst_switch,
                                                          hop_one_switch, hop_two_switch);
            return get_fib_entry(next_switch)->getEgressPort();
        }

        default:
            throw std::logic_error("Unexpected case");
    }

    throw std::logic_error("Unexpected case");
}
