#include "measured_work.h"

#include <algorithm>
#include <stdexcept>

MeasuredWork::MeasuredWork(std::shared_ptr<const GraStaticGraph> graph, uint64_t bps, double evidence)
    : _graph(std::move(graph)), _evidence(evidence) {
    if (_graph->dags().size() != 1) throw std::invalid_argument("Measured speeds support a single DAG");
    if (!bps || !(evidence > 0)) throw std::invalid_argument("Measured speeds need a bandwidth and a positive evidence");
    const auto& [index, dag] = *_graph->dags().begin();
    _kind_of_node = GraStaticGraph::kinds(dag);
    size_t kinds = 0;
    for (size_t v = 0; v < dag.nodes.size(); ++v) {
        const auto& node = dag.nodes[v];
        if (node.type != GraStaticGraph::Type::COMM) continue;
        const GraStaticGraph::FlowKey flow{index, node.flow_id};
        kinds = std::max(kinds, _kind_of_node[v] + 1);
        _flows[flow] = {_kind_of_node[v], node.src_nic, node.dst_nic, node.work * 8e12 / bps};
        _work[flow] = _graph->workAfter(flow, node.work);
    }
    uint64_t most = 0;
    for (const auto& [flow, work] : _work) most = std::max(most, work);
    _step = (most >> 24) + 1; // leaves room for four times the work
    _taken.resize(kinds);
    _used.assign(kinds, 1);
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

    // Relative to the fastest: a slowdown common to all changes no order. A kind that has not been seen counts as 1.
    // Every kind counts as slow as it is. Rounding similar ones to one value would part others that are nearly equal.
    std::vector<double> next(_used.size(), 0);
    double fastest = 0;
    for (size_t kind = 0; kind < _taken.size(); ++kind)
        if (_taken[kind].nominal > 0) {
            next[kind] = std::max(1.0, _taken[kind].measured / _taken[kind].nominal);
            if (!(fastest > 0) || next[kind] < fastest) fastest = next[kind];
        }
    if (!(fastest > 0)) return false;
    for (auto& slowdown : next) slowdown = slowdown > 0 ? slowdown / fastest : 1;
    bool changed = false;
    for (size_t kind = 0; kind < next.size(); ++kind)
        changed |= next[kind] > _used[kind] * (1 + _evidence) || _used[kind] > next[kind] * (1 + _evidence);
    if (!changed) return false;

    _used = std::move(next);
    std::vector<double> slower(_kind_of_node.size(), 1);
    for (size_t v = 0; v < slower.size(); ++v)
        if (_kind_of_node[v] != GraStaticGraph::none) slower[v] = _used[_kind_of_node[v]];
    _work = _graph->nicWork(slower);
    ++_version;
    return true;
}
