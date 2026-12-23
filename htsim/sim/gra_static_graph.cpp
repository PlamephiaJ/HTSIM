#include "gra_static_graph.h"

#include <algorithm>
#include <limits>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <tuple>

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
struct Edge {
    size_t target;
    uint64_t cost;
    std::optional<Branch> join_entry;
};
struct Events { size_t start, finish, receive_start; };
} // namespace

std::shared_ptr<const GraStaticGraph> GraStaticGraph::build(
    std::vector<Dag> dags, uint64_t bps) {
    return std::shared_ptr<const GraStaticGraph>(new GraStaticGraph(std::move(dags), bps));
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

GraStaticGraph::GraStaticGraph(std::vector<Dag> dags, uint64_t bps) {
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

        std::vector<Events> events;
        std::vector<std::vector<Edge>> edges;
        std::vector<EventKey> event_keys;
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
            const auto cost = node.type == Type::COMM ? communicationCost(node.work, bps) : node.work;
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
        std::vector<std::vector<size_t>> predecessors(count);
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
                _joins.emplace(JoinKey{dag_index, joins[v]},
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

        std::vector<size_t> pending(edges.size()), order;
        for (const auto& outgoing : edges)
            for (const auto& edge : outgoing) ++pending[edge.target];
        for (size_t v = 0; v < edges.size(); ++v)
            if (!pending[v]) order.push_back(v);
        for (size_t i = 0; i < order.size(); ++i)
            for (const auto& edge : edges[order[i]])
                if (--pending[edge.target] == 0) order.push_back(edge.target);
        if (order.size() != edges.size())
            throw std::invalid_argument("GRA event graph contains a dependency cycle");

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
        _dags.emplace(dag_index, std::move(dag));
    }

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
