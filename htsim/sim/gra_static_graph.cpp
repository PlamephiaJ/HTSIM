#include "gra_static_graph.h"

#include <algorithm>
#include <array>
#include <limits>
#include <numeric>
#include <optional>
#include <queue>
#include <set>
#include <stdexcept>
#include <tuple>
#include <unordered_map>

namespace {
uint64_t checkedAdd(uint64_t a, uint64_t b) {
    if (b > std::numeric_limits<uint64_t>::max() - a)
        throw std::overflow_error("GRA nominal dependency workload exceeds uint64_t ns");
    return a + b;
}

uint64_t communicationCost(uint64_t bytes, uint64_t bps) {
    const __uint128_t numerator = __uint128_t{bytes} * 8 * 1000000000;
    const auto ns = numerator / bps + (numerator % bps != 0);
    if (ns > std::numeric_limits<uint64_t>::max())
        throw std::overflow_error("GRA nominal communication cost exceeds uint64_t ns");
    return static_cast<uint64_t>(ns);
}

using Branch = std::pair<uint64_t, uint64_t>; // join_id, branch_id
} // namespace

struct GraStaticGraph::Edge {
    size_t target;
    uint64_t cost;
    std::optional<Branch> join_entry;
};
struct GraStaticGraph::Expanded {
    std::vector<Events> events; // by node index
    std::vector<std::vector<Edge>> edges; // by event
    std::vector<EventKey> event_keys;
    std::vector<std::vector<size_t>> predecessors; // by node index
    std::vector<size_t> order; // of the events, topological
};

std::shared_ptr<const GraStaticGraph> GraStaticGraph::build(
    std::vector<Dag> dags, uint64_t bps, Work work) {
    return std::shared_ptr<const GraStaticGraph>(new GraStaticGraph(std::move(dags), bps, work));
}

void GraStaticGraph::checkAcyclic(const Dag& dag) {
    // Three slots per node. A COMP has no RECEIVE_START; its unused slot is never released or counted.
    const size_t count = dag.nodes.size();
    const auto slot = [&](size_t node, Event event) {
        if (node >= count) throw std::invalid_argument("Invalid GRA dependency node");
        if (event == Event::RECEIVE_START && dag.nodes[node].type != Type::COMM)
            throw std::invalid_argument("Invalid GRA dependency event");
        return 3 * node + static_cast<size_t>(event);
    };
    const auto forEachArc = [&](const auto& visit) {
        for (size_t v = 0; v < count; ++v) {
            visit(slot(v, Event::START), slot(v, Event::FINISH));
            if (dag.nodes[v].type == Type::COMM) visit(slot(v, Event::RECEIVE_START), slot(v, Event::FINISH));
            for (const auto u : dag.nodes[v].successors) visit(slot(v, Event::FINISH), slot(u, Event::START));
        }
        for (const auto& dep : dag.dependencies) {
            if (dep.target == Event::FINISH)
                throw std::invalid_argument("GRA dependency must target a start event");
            visit(slot(dep.predecessor, dep.release), slot(dep.successor, dep.target));
        }
    };
    std::vector<size_t> first(3 * count + 1), pending(3 * count);
    forEachArc([&](size_t source, size_t target) { ++first[source + 1]; ++pending[target]; });
    std::partial_sum(first.begin(), first.end(), first.begin());
    std::vector<size_t> targets(first.back()), next(first.begin(), first.end() - 1);
    forEachArc([&](size_t source, size_t target) { targets[next[source]++] = target; });

    std::vector<size_t>& ready = next; // reused: every event becomes ready at most once
    ready.clear();
    size_t events = 0, done = 0;
    for (size_t v = 0; v < count; ++v)
        for (const auto event : {Event::START, Event::RECEIVE_START, Event::FINISH}) {
            if (event == Event::RECEIVE_START && dag.nodes[v].type != Type::COMM) continue;
            ++events;
            if (!pending[slot(v, event)]) ready.push_back(slot(v, event));
        }
    while (!ready.empty()) {
        const auto source = ready.back();
        ready.pop_back();
        ++done;
        for (auto k = first[source]; k < first[source + 1]; ++k)
            if (--pending[targets[k]] == 0) ready.push_back(targets[k]);
    }
    if (done != events) throw std::invalid_argument("GRA event graph contains a dependency cycle");
}

// slower: how many times as long the flow of every node takes, by node index; empty = 1.
static uint64_t flowCost(const GraStaticGraph::Node& node, uint64_t bps, const std::vector<double>& slower, size_t index) {
    const auto cost = communicationCost(node.work, bps);
    return slower.empty() ? cost : static_cast<uint64_t>(cost * slower[index]);
}

GraStaticGraph::Expanded GraStaticGraph::expand(const Dag& dag, uint64_t bps, const std::vector<double>& slower,
                                                JoinTable* join_table) {
    const uint64_t dag_index = dag.dag_index;
    const size_t count = dag.nodes.size();
    const auto& dependencies = dag.dependencies;
    Expanded result;
    auto &events = result.events;
    auto &edges = result.edges;
    auto &event_keys = result.event_keys;
    auto &predecessors = result.predecessors;
    auto &order = result.order;
    for (const auto& node : dag.nodes) {
        const size_t node_index = events.size();
        const size_t start = edges.size();
        const size_t finish = start + 1;
        const size_t receive = node.type == Type::COMM ? start + 2 : start;
        edges.resize(start + (node.type == Type::COMM ? 3 : 2));
        events.push_back({start, finish, receive});
        event_keys.push_back({dag_index, node_index, Event::START});
        event_keys.push_back({dag_index, node_index, Event::FINISH});
        if (node.type == Type::COMM)
            event_keys.push_back({dag_index, node_index, Event::RECEIVE_START});
        const auto cost = node.type == Type::COMM ? flowCost(node, bps, slower, node_index) : node.work;
        // Transfer starts at SEND issue, independently of RECV posting.
        // Matched completion waits for both transfer and posted RECV:
        // t_finish = max(t_send_start + cost, t_receive_start).
        edges[start].push_back({finish, cost, std::nullopt});
        if (node.type == Type::COMM)
            edges[receive].push_back({finish, 0, std::nullopt});
    }
    const auto eventIndex = [&](size_t node, Event event) -> size_t {
        if (node >= count) throw std::invalid_argument("Invalid GRA dependency node");
        switch (event) {
            case Event::START: return events[node].start;
            case Event::FINISH: return events[node].finish;
            case Event::RECEIVE_START:
                if (dag.nodes[node].type == Type::COMM) return events[node].receive_start;
                break;
        }
        throw std::invalid_argument("Invalid GRA dependency event");
    };
    for (const auto& task : dag.tasks) {
        if (task.second.start_event == Event::FINISH)
            throw std::invalid_argument("GRA task binding must identify a start event");
        eventIndex(task.second.node_index, task.second.start_event);
    }

    // Joins belong to logical workload nodes, not lifecycle bookkeeping.
    // Count distinct logical predecessors across both endpoint starts;
    // multiple typed edges from one predecessor still form one branch.
    predecessors.resize(count);
    for (const auto& dep : dependencies) {
        eventIndex(dep.predecessor, dep.release);
        eventIndex(dep.successor, dep.target);
        if (dep.target == Event::FINISH)
            throw std::invalid_argument("GRA dependency must target a start event");
        if (dep.predecessor != dep.successor)
            predecessors[dep.successor].push_back(dep.predecessor);
    }
    std::vector<uint64_t> joins(count);
    uint64_t next_join = 0;
    for (size_t v = 0; v < count; ++v) {
        auto& inputs = predecessors[v];
        std::sort(inputs.begin(), inputs.end());
        inputs.erase(std::unique(inputs.begin(), inputs.end()), inputs.end());
        if (inputs.size() > 1) {
            joins[v] = next_join++;
            if (join_table) join_table->emplace(JoinKey{dag_index, joins[v]},
                JoinRecord{dag_index, joins[v], inputs.size()});
        }
    }
    for (const auto& dep : dependencies) {
        std::optional<Branch> branch;
        const auto& inputs = predecessors[dep.successor];
        if (inputs.size() > 1 && dep.predecessor != dep.successor) {
            branch = Branch{joins[dep.successor], std::lower_bound(inputs.begin(), inputs.end(),
                dep.predecessor) - inputs.begin()};
        }
        edges[eventIndex(dep.predecessor, dep.release)].push_back(
            {eventIndex(dep.successor, dep.target), 0, branch});
    }

    std::vector<size_t> pending(edges.size());
    for (const auto& outgoing : edges)
        for (const auto& edge : outgoing) ++pending[edge.target];
    for (size_t v = 0; v < edges.size(); ++v)
        if (!pending[v]) order.push_back(v);
    for (size_t i = 0; i < order.size(); ++i)
        for (const auto& edge : edges[order[i]])
            if (--pending[edge.target] == 0) order.push_back(edge.target);
    if (order.size() != edges.size())
        throw std::invalid_argument("GRA event graph contains a dependency cycle");
    return result;
}

GraStaticGraph::GraStaticGraph(std::vector<Dag> dags, uint64_t bps, Work work) : _bps(bps) {
    if (!bps) throw std::invalid_argument("GRA reference bandwidth must be positive");
    for (auto& dag : dags) {
        const uint64_t dag_index = dag.dag_index;
        if (_dags.count(dag_index)) throw std::invalid_argument("Duplicate GRA DAG index");
        const size_t count = dag.nodes.size();
        auto dependencies = dag.dependencies;
        for (size_t v = 0; v < count; ++v) {
            auto& successors = dag.nodes[v].successors;
            std::sort(successors.begin(), successors.end());
            successors.erase(std::unique(successors.begin(), successors.end()), successors.end());
            for (size_t u : successors) dependencies.push_back({v, u});
        }
        const auto dependencyKey = [](const Dependency& d) {
            return std::make_tuple(d.predecessor, d.successor, d.release, d.target);
        };
        std::sort(dependencies.begin(), dependencies.end(), [&](const auto& a, const auto& b) {
            return dependencyKey(a) < dependencyKey(b);
        });
        dependencies.erase(std::unique(dependencies.begin(), dependencies.end(),
            [&](const auto& a, const auto& b) { return dependencyKey(a) == dependencyKey(b); }),
            dependencies.end());
        // Retain the complete typed dependency graph for inspection. Its node
        // projection may contain cycles even when the expanded event DAG is valid.
        dag.dependencies = dependencies;

        const auto expanded = expand(dag, bps, {}, &_joins);
        const auto &events = expanded.events;
        const auto &edges = expanded.edges;
        const auto &event_keys = expanded.event_keys;
        const auto &order = expanded.order;

        // Retain the already-built event relations for dynamic Frontier queries.
        // This includes roots and lifecycle edges; no static costs are recomputed.
        for (const auto& key : event_keys) _event_predecessors.emplace(key, std::vector<EventKey>{});
        for (const auto v : order) _event_order.push_back(event_keys[v]);
        for (size_t v = 0; v < edges.size(); ++v) {
            for (const auto& edge : edges[v]) {
                _event_predecessors.at(event_keys[edge.target]).push_back(event_keys[v]);
                const auto branch = edge.join_entry ? std::optional<BranchKey>{
                    BranchKey{dag_index, edge.join_entry->first, edge.join_entry->second}} : std::nullopt;
                _event_arcs.push_back({event_keys[v], event_keys[edge.target], edge.cost, branch});
                if (branch) _join_branches[*branch].push_back(event_keys[v]);
            }
        }
        for (const auto& key : event_keys) {
            auto& inputs = _event_predecessors.at(key);
            std::sort(inputs.begin(), inputs.end());
            inputs.erase(std::unique(inputs.begin(), inputs.end()), inputs.end());
        }

        // Costs live on lifecycle edges. START dependencies bypass the source
        // duration, so concurrent branches take max rather than summing work.
        using Frontier = std::map<Branch, uint64_t>;
        // Only the frontiers of COMM completions are kept, and they depend only on
        // the events reached before a Join. Skipping all others matters: along a
        // chain that feeds many Joins, every event would copy all branches below it.
        std::vector<char> below_comm(edges.size());
        for (size_t v = 0; v < count; ++v)
            if (dag.nodes[v].type == Type::COMM) below_comm[events[v].finish] = 1;
        for (const auto v : order)
            if (below_comm[v])
                for (const auto& edge : edges[v])
                    if (!edge.join_entry) below_comm[edge.target] = 1;
        std::vector<Frontier> frontier(edges.size());
        std::vector<uint64_t> downstream(edges.size());
        for (auto it = order.rbegin(); it != order.rend(); ++it) {
            const size_t v = *it;
            for (const auto& edge : edges[v]) {
                downstream[v] = std::max(downstream[v], checkedAdd(edge.cost, downstream[edge.target]));
                if (!below_comm[v]) continue;
                if (edge.join_entry) {
                    frontier[v].emplace(*edge.join_entry, 0);
                } else {
                    for (const auto& entry : frontier[edge.target]) {
                        auto& tail = frontier[v][entry.first];
                        tail = std::max(tail, checkedAdd(edge.cost, entry.second));
                    }
                }
            }
        }
        for (size_t v = 0; v < count; ++v) {
            const auto& node = dag.nodes[v];
            if (node.type != Type::COMM) continue;
            const FlowKey key{dag_index, node.flow_id};
            if (!_d.emplace(key, downstream[events[v].start]).second)
                throw std::invalid_argument("Duplicate COMM flow_id within GRA DAG");
            auto& records = _structure[key];
            // Only dependencies released after this COMM finishes belong to
            // its tail. Work released at either endpoint's START is not causal
            // downstream work of this completion event.
            for (const auto& entry : frontier[events[v].finish])
                records.push_back({dag_index, node.flow_id, entry.first.first,
                                   entry.first.second, entry.second});
        }
        if (work == Work::NIC) workWithNics(dag, expanded, downstream, {}, _nic_work);
        for (const auto& node : dag.nodes)
            if (node.type == Type::COMM) _works_after.push_back(workAfter({dag_index, node.flow_id}, node.work));
        _dags.emplace(dag_index, std::move(dag));
    }

    std::sort(_works_after.begin(), _works_after.end());
    _works_after.erase(std::unique(_works_after.begin(), _works_after.end()), _works_after.end());
    for (size_t i = 0; i < _event_order.size(); ++i) _event_indices.emplace(_event_order[i], i);
    std::vector<size_t> parents(_event_order.size());
    std::iota(parents.begin(), parents.end(), size_t{0});
    const auto root = [&](size_t index) {
        while (parents[index] != index) {
            parents[index] = parents[parents[index]];
            index = parents[index];
        }
        return index;
    };
    for (const auto& arc : _event_arcs) {
        const auto source = root(eventIndex(arc.source)), target = root(eventIndex(arc.target));
        parents[target] = source;
    }
    const auto unassigned = _event_order.size();
    std::vector<size_t> components(_event_order.size(), unassigned);
    _event_components.reserve(_event_order.size());
    for (size_t i = 0; i < _event_order.size(); ++i) {
        auto& component = components[root(i)];
        if (component == unassigned) component = _component_count++;
        _event_components.push_back(component);
    }
}

// Lists the graph backwards from its end. Whenever a NIC is free, of the flows that could go the one with the longest
// path before it goes first. Then flows between which the graph has no preference get one value: those of one NIC with
// equal paths after them, if they go to different NICs and each receiver waits for flows of several senders. An early
// arrival is of no use there, and only as ties can they take turns (scheduling.nic_ties). Flows to one receiver keep
// their order, because the other senders must send the matching parts in the same order.
void GraStaticGraph::workWithNics(const Dag& dag, const Expanded& expanded, const std::vector<uint64_t>& downstream,
                                  const std::vector<double>& slower, DTable& result) const {
    const auto &events = expanded.events;
    const auto &edges = expanded.edges;
    const auto &predecessors = expanded.predecessors;
    const auto &order = expanded.order;
    const size_t none = dag.nodes.size();
    std::vector<uint64_t> before(edges.size()), after(edges.size());
    std::vector<size_t> waits(edges.size()), flow_of(edges.size(), none), node_of(edges.size());
    std::vector<std::vector<std::pair<size_t, uint64_t>>> inputs(edges.size());
    for (const auto v : order) {
        waits[v] = edges[v].size();
        for (const auto& edge : edges[v]) {
            before[edge.target] = std::max(before[edge.target], checkedAdd(before[v], edge.cost));
            inputs[edge.target].push_back({v, edge.cost});
        }
    }
    struct Flow { uint64_t before; uint64_t id; size_t node, sender, receiver; };
    const auto first = [](const Flow& a, const Flow& b) {
        return a.before != b.before ? a.before > b.before : a.id < b.id;
    };
    struct Nic { uint64_t free_at; std::set<Flow, decltype(first)> flows; };
    std::vector<Nic> senders, receivers;
    std::unordered_map<uint32_t, size_t> sender_of, receiver_of;
    const auto nic = [&](auto& index, auto& nics, uint32_t number) {
        const auto found = index.try_emplace(number, nics.size());
        if (found.second) nics.push_back({0, std::set<Flow, decltype(first)>(first)});
        return found.first->second;
    };
    std::vector<Flow> all(dag.nodes.size());
    for (size_t v = 0; v < dag.nodes.size(); ++v) {
        for (const auto event : {events[v].start, events[v].finish, events[v].receive_start}) node_of[event] = v;
        if (dag.nodes[v].type != Type::COMM) continue;
        flow_of[events[v].finish] = v;
        all[v] = {std::max(before[events[v].start], before[events[v].receive_start]), dag.nodes[v].flow_id, v,
                  nic(sender_of, senders, dag.nodes[v].src_nic), nic(receiver_of, receivers, dag.nodes[v].dst_nic)};
    }

    // (time from the end, false, event whose successors are all placed) or (time, true, flow whose NICs are free again).
    using Item = std::tuple<uint64_t, bool, size_t>;
    std::priority_queue<Item, std::vector<Item>, std::greater<Item>> todo;
    for (const auto v : order) if (!waits[v]) todo.push({0, false, v});
    const auto place = [&](size_t event, uint64_t time) {
        for (const auto& [input, cost] : inputs[event]) {
            after[input] = std::max(after[input], checkedAdd(time, cost));
            if (--waits[input] == 0) todo.push({after[input], false, input});
        }
    };
    std::vector<Flow> could;
    size_t placed = 0, flows = 0;
    while (!todo.empty()) {
        const auto now = std::get<0>(todo.top());
        could.clear();
        const auto consider = [&](const Flow& flow) {
            if (senders[flow.sender].free_at <= now && receivers[flow.receiver].free_at <= now) could.push_back(flow);
        };
        while (!todo.empty() && std::get<0>(todo.top()) == now) {
            const auto [time, nic_free, index] = todo.top();
            todo.pop();
            if (nic_free) {
                for (const auto& flow : senders[all[index].sender].flows) consider(flow);
                for (const auto& flow : receivers[all[index].receiver].flows) consider(flow);
            } else if (const auto v = flow_of[index]; v != none) {
                senders[all[v].sender].flows.insert(all[v]);
                receivers[all[v].receiver].flows.insert(all[v]);
                consider(all[v]);
                ++flows;
            } else {
                place(index, now);
            }
        }
        std::sort(could.begin(), could.end(), first);
        for (const auto& flow : could) {
            auto &sender = senders[flow.sender], &receiver = receivers[flow.receiver];
            if (sender.free_at > now || receiver.free_at > now || !sender.flows.erase(flow)) continue; // a repeated one
            receiver.flows.erase(flow);
            const auto cost = flowCost(dag.nodes[flow.node], _bps, slower, flow.node);
            result.emplace(FlowKey{dag.dag_index, flow.id}, now);
            place(events[flow.node].finish, now);
            ++placed;
            if (!cost) continue;
            sender.free_at = receiver.free_at = checkedAdd(now, cost);
            todo.push({sender.free_at, true, flow.node});
        }
    }
    if (placed != flows || std::any_of(waits.begin(), waits.end(), [](size_t n) { return n; }))
        throw std::logic_error("GRA static graph could not be listed with one flow per NIC");

    std::map<std::pair<uint32_t, uint64_t>, std::vector<size_t>> alike;
    for (size_t v = 0; v < dag.nodes.size(); ++v)
        if (const auto& node = dag.nodes[v]; node.type == Type::COMM)
            alike[{node.src_nic, downstream[events[v].start] - flowCost(node, _bps, slower, v)}].push_back(v);
    const auto joined = [&](size_t v) {
        const auto& flow = dag.nodes[v];
        for (const auto& edge : edges[events[v].finish])
            for (const auto input : predecessors[node_of[edge.target]])
                if (const auto& other = dag.nodes[input]; other.type == Type::COMM && other.dst_nic == flow.dst_nic &&
                    other.src_nic != flow.src_nic) return true;
        return false;
    };
    for (const auto& [key, group] : alike) {
        std::set<uint32_t> targets;
        for (const auto v : group) targets.insert(dag.nodes[v].dst_nic);
        if (group.size() < 2 || targets.size() != group.size() || !std::all_of(group.begin(), group.end(), joined)) continue;
        uint64_t most = 0;
        for (const auto v : group) most = std::max(most, result.at({dag.dag_index, dag.nodes[v].flow_id}));
        for (const auto v : group) result.at({dag.dag_index, dag.nodes[v].flow_id}) = most;
    }
}

std::map<GraStaticGraph::FlowKey, uint64_t> GraStaticGraph::nicWork(const std::vector<double>& slower) const {
    if (_dags.size() != 1) throw std::invalid_argument("Measured speeds support a single DAG");
    const auto& dag = _dags.begin()->second;
    if (slower.size() != dag.nodes.size()) throw std::invalid_argument("One slowdown per GRA node expected");
    const auto expanded = expand(dag, _bps, slower, nullptr);
    std::vector<uint64_t> downstream(expanded.edges.size());
    for (auto it = expanded.order.rbegin(); it != expanded.order.rend(); ++it)
        for (const auto& edge : expanded.edges[*it])
            downstream[*it] = std::max(downstream[*it], checkedAdd(edge.cost, downstream[edge.target]));
    DTable result;
    workWithNics(dag, expanded, downstream, slower, result);
    return result;
}

std::vector<size_t> GraStaticGraph::kinds(const Dag& dag) {
    using Pairs = std::set<std::pair<uint32_t, uint32_t>>;
    std::map<uint64_t, Pairs> pairs; // by collective
    for (const auto& node : dag.nodes)
        if (node.type == Type::COMM) {
            if (!node.collective_id) throw std::invalid_argument("Kinds of communication require collective_id metadata");
            pairs[*node.collective_id].emplace(node.src_nic, node.dst_nic);
        }
    std::map<Pairs, size_t> kinds;
    std::map<uint64_t, size_t> kind_of;
    for (const auto& [collective, links] : pairs) kind_of[collective] = kinds.emplace(links, kinds.size()).first->second;
    std::vector<size_t> result;
    for (const auto& node : dag.nodes)
        result.push_back(node.type == Type::COMM ? kind_of.at(*node.collective_id) : none);
    return result;
}

// Follows all paths at once. For every kind the state after an event is 0: nothing of it yet; 2n + 1: its stretch n;
// 2n + 2: something of another kind had to end after its stretch n, so whatever it sends next is a new stretch.
std::vector<size_t> GraStaticGraph::stretches(const std::vector<size_t>& kinds) const {
    if (_dags.size() != 1) throw std::invalid_argument("Stretches of communication support a single DAG");
    const auto& dag = _dags.begin()->second;
    if (kinds.size() != dag.nodes.size()) throw std::invalid_argument("One kind per GRA node expected");
    size_t count = 0;
    for (const auto kind : kinds) if (kind != none) count = std::max(count, kind + 1);
    const auto expanded = expand(dag, _bps, {}, nullptr);
    std::vector<size_t> ending(expanded.edges.size(), none); // the flow that ends with an event
    for (size_t v = 0; v < dag.nodes.size(); ++v)
        if (kinds[v] != none) {
            if (!dag.nodes[v].collective_instance_id)
                throw std::invalid_argument("Stretches of communication require collective_instance_id metadata");
            ending[expanded.events[v].finish] = v;
        }
    std::vector<std::vector<uint32_t>> states(expanded.edges.size()); // kept only while they are needed
    std::map<std::pair<size_t, uint64_t>, size_t> last; // number of the last stretch by kind and collective
    for (const auto event : expanded.order) {
        auto state = std::move(states[event]);
        states[event] = {};
        state.resize(count);
        if (const auto v = ending[event]; v != none) {
            for (size_t kind = 0; kind < count; ++kind)
                if (kind == kinds[v] ? state[kind] % 2 == 0 : state[kind] % 2 == 1) ++state[kind];
            auto& stretch = last[{kinds[v], *dag.nodes[v].collective_instance_id}];
            stretch = std::max<size_t>(stretch, state[kinds[v]] / 2);
        }
        for (const auto& edge : expanded.edges[event]) {
            auto& next = states[edge.target];
            next.resize(count);
            for (size_t kind = 0; kind < count; ++kind) next[kind] = std::max(next[kind], state[kind]);
        }
    }
    std::map<std::pair<size_t, size_t>, size_t> numbers; // by kind and stretch of the kind
    std::vector<size_t> result(dag.nodes.size(), none);
    for (size_t v = 0; v < dag.nodes.size(); ++v)
        if (kinds[v] != none)
            result[v] = numbers.emplace(std::make_pair(kinds[v], last.at({kinds[v], *dag.nodes[v].collective_instance_id})),
                                        numbers.size()).first->second;
    return result;
}

std::vector<std::vector<bool>> GraStaticGraph::together(const std::vector<size_t>& stretches) const {
    if (_dags.size() != 1) throw std::invalid_argument("Stretches of communication support a single DAG");
    const auto& dag = _dags.begin()->second;
    if (stretches.size() != dag.nodes.size()) throw std::invalid_argument("One stretch per GRA node expected");
    size_t count = 0;
    for (const auto stretch : stretches) if (stretch != none) count = std::max(count, stretch + 1);
    const auto expanded = expand(dag, _bps, {}, nullptr);
    const auto &edges = expanded.edges;
    const auto &order = expanded.order;
    std::vector<std::vector<size_t>> flows(count);
    std::vector<size_t> starting(edges.size(), none); // the stretch of the flow that starts with an event
    for (size_t v = 0; v < dag.nodes.size(); ++v)
        if (stretches[v] != none) {
            flows[stretches[v]].push_back(v);
            starting[expanded.events[v].start] = stretches[v];
        }
    using Bits = std::array<uint64_t, 8>; // of 512 stretches or flows at once
    constexpr size_t width = 512;
    const auto bit = [](size_t i) { return uint64_t{1} << i % 64; };
    // Whoever waits for the last flows of a stretch waits for all of it. Of the last flows, one is enough for all that
    // release the same events; most of them end in a common join.
    std::vector<std::pair<size_t, size_t>> last; // stretch, event
    for (size_t begin = 0; begin < count; begin += width) {
        const size_t end = std::min(count, begin + width);
        std::vector<Bits> more(edges.size()); // which stretches still send after an event
        for (auto it = order.rbegin(); it != order.rend(); ++it)
            for (const auto& edge : edges[*it]) {
                for (size_t i = 0; i < width / 64; ++i) more[*it][i] |= more[edge.target][i];
                if (const auto s = starting[edge.target]; s >= begin && s < end)
                    more[*it][(s - begin) / 64] |= bit(s - begin);
            }
        for (size_t s = begin; s < end; ++s) {
            std::map<std::set<size_t>, size_t> releases;
            for (const auto v : flows[s]) {
                auto event = expanded.events[v].finish;
                if (more[event][(s - begin) / 64] & bit(s - begin)) continue;
                while (edges[event].size() == 1 && starting[event] == none) event = edges[event].front().target;
                std::set<size_t> targets;
                if (starting[event] != none) targets.insert(event);
                else for (const auto& edge : edges[event]) targets.insert(edge.target);
                releases.emplace(std::move(targets), event);
            }
            for (const auto& [targets, event] : releases) last.emplace_back(s, event);
        }
    }
    std::vector<std::vector<bool>> result(count, std::vector<bool>(count, true));
    std::vector<std::vector<bool>> after(count, std::vector<bool>(count, true)); // all of [t] waits for all of [s]
    for (size_t begin = 0; begin < last.size(); begin += width) {
        const size_t end = std::min(last.size(), begin + width);
        std::vector<Bits> reached(edges.size()); // from which of the last flows
        for (size_t i = begin; i < end; ++i) reached[last[i].second][(i - begin) / 64] |= bit(i - begin);
        std::vector<Bits> missed(count); // for which of them some flow of a stretch does not wait
        for (const auto event : order) {
            for (size_t i = 0; i < width / 64; ++i) {
                if (starting[event] != none) missed[starting[event]][i] |= ~reached[event][i];
                if (reached[event][i]) for (const auto& edge : edges[event]) reached[edge.target][i] |= reached[event][i];
            }
        }
        for (size_t i = begin; i < end; ++i)
            for (size_t t = 0; t < count; ++t)
                if (missed[t][(i - begin) / 64] & bit(i - begin)) after[last[i].first][t] = false;
    }
    for (size_t s = 0; s < count; ++s)
        for (size_t t = 0; t < count; ++t) if (s != t && after[s][t]) result[s][t] = result[t][s] = false;
    return result;
}

uint64_t GraStaticGraph::workAfter(FlowKey flow, uint64_t bytes) const {
    if (!_nic_work.empty()) return _nic_work.at(flow);
    return _d.at(flow) - communicationCost(bytes, _bps);
}

uint64_t GraStaticGraph::workAfterRank(FlowKey flow, uint64_t bytes) const {
    const auto after = workAfter(flow, bytes);
    const auto found = std::lower_bound(_works_after.begin(), _works_after.end(), after);
    if (found == _works_after.end() || *found != after)
        throw std::invalid_argument("Flow size differs from the GRA static graph");
    return found - _works_after.begin();
}
