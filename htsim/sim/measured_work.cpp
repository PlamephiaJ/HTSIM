#include "measured_work.h"

#include <algorithm>
#include <limits>
#include <set>
#include <stdexcept>

namespace { constexpr size_t no_kind = std::numeric_limits<size_t>::max(); }

MeasuredWork::MeasuredWork(std::shared_ptr<const GraStaticGraph> graph, uint64_t bps, double evidence)
    : _graph(std::move(graph)), _evidence(evidence) {
    if (_graph->dags().size() != 1) throw std::invalid_argument("Measured speeds support a single DAG");
    if (!bps || !(evidence > 0)) throw std::invalid_argument("Measured speeds need a bandwidth and a positive evidence");
    const auto& [index, dag] = *_graph->dags().begin();
    using Pairs = std::set<std::pair<uint32_t, uint32_t>>;
    std::map<uint64_t, Pairs> pairs; // by collective
    for (const auto& node : dag.nodes)
        if (node.type == GraStaticGraph::Type::COMM) {
            if (!node.collective_id) throw std::invalid_argument("Measured speeds require collective_id metadata");
            pairs[*node.collective_id].emplace(node.src_nic, node.dst_nic);
        }
    std::map<Pairs, size_t> kinds;
    std::map<uint64_t, size_t> kind_of;
    for (const auto& [collective, links] : pairs) kind_of[collective] = kinds.emplace(links, kinds.size()).first->second;
    _kind_of_node.assign(dag.nodes.size(), no_kind);
    for (size_t v = 0; v < dag.nodes.size(); ++v) {
        const auto& node = dag.nodes[v];
        if (node.type != GraStaticGraph::Type::COMM) continue;
        const GraStaticGraph::FlowKey flow{index, node.flow_id};
        _kind_of_node[v] = kind_of.at(*node.collective_id);
        _flows[flow] = {_kind_of_node[v], node.src_nic, node.dst_nic, node.work * 8e12 / bps};
        _work[flow] = _graph->workAfter(flow, node.work);
    }
    uint64_t most = 0;
    for (const auto& [flow, work] : _work) most = std::max(most, work);
    _step = (most >> 24) + 1; // leaves room for four times the work
    _taken.resize(kinds.size());
    _used.assign(kinds.size(), 1);
}

bool MeasuredWork::completed(GraStaticGraph::FlowKey key, uint64_t first_sent_ps, uint64_t end_ps) {
    const auto& flow = _flows.at(key);
    // Flows of one NIC overlap or take turns. Counting from the end of the one before splits the time among them.
    auto &sent = _sent_until[flow.src], &received = _received_until[flow.dst];
    const auto begin = std::max({first_sent_ps, sent, received});
    _taken[flow.kind].measured += end_ps > begin ? end_ps - begin : 0;
    _taken[flow.kind].nominal += flow.nominal_ps;
    sent = received = end_ps;
    if (++_completed % std::max<uint64_t>(1, _flows.size() / 100)) return false;

    std::vector<std::pair<double, size_t>> order; // slowdown, kind
    for (size_t kind = 0; kind < _taken.size(); ++kind)
        if (_taken[kind].nominal > 0) order.emplace_back(std::max(1.0, _taken[kind].measured / _taken[kind].nominal), kind);
    if (order.empty()) return false;
    std::sort(order.begin(), order.end());
    // Relative to the fastest: a slowdown common to all changes no order. A kind that has not been seen counts as 1.
    std::vector<double> next(_used.size(), 1);
    double level = 1;
    for (const auto& [slowdown, kind] : order) {
        const double relative = slowdown / order.front().first;
        if (relative > level * (1 + _evidence)) level = relative;
        next[kind] = level;
    }
    bool changed = false;
    for (size_t kind = 0; kind < next.size(); ++kind)
        changed |= next[kind] > _used[kind] * (1 + _evidence) || _used[kind] > next[kind] * (1 + _evidence);
    if (!changed) return false;

    _used = std::move(next);
    std::vector<double> slower(_kind_of_node.size(), 1);
    for (size_t v = 0; v < slower.size(); ++v)
        if (_kind_of_node[v] != no_kind) slower[v] = _used[_kind_of_node[v]];
    _work = _graph->nicWork(slower);
    ++_version;
    return true;
}
