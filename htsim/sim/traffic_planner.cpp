#include "traffic_planner.h"

#include <algorithm>
#include <stdexcept>

#include "traffic_plan.h"

TrafficPlanner::TrafficPlanner(std::shared_ptr<const GraStaticGraph> graph, SwitchOf switch_of, WaysOf ways_of, Scope scope,
                               simtime_picosec delay, EventList& events)
    : EventSource(events, "traffic_planner"), _ways_of(std::move(ways_of)), _scope(scope), _delay(delay) {
    Bytes all;
    for (const auto& [index, dag] : graph->dags())
        for (const auto& node : dag.nodes)
            if (node.type == GraStaticGraph::Type::COMM)
                if (const Pair pair{switch_of(node.src_nic), switch_of(node.dst_nic)}; pair.first != pair.second)
                    all[pair] += node.work;
    _job = make(all); // no pair can be without a plan
    if (_scope == Scope::JOB) return;

    if (graph->dags().size() != 1) throw std::invalid_argument("Traffic plans that follow the job support a single DAG");
    const auto& dag = graph->dags().begin()->second;
    const auto stretch_of = graph->stretches(GraStaticGraph::kinds(dag));
    for (size_t v = 0; v < dag.nodes.size(); ++v) {
        const auto& node = dag.nodes[v];
        if (node.type != GraStaticGraph::Type::COMM) continue;
        const Flow flow{stretch_of[v], {switch_of(node.src_nic), switch_of(node.dst_nic)}, node.work};
        _flows.emplace(node.flow_id, flow);
        _stretches.resize(std::max(_stretches.size(), flow.stretch + 1));
        ++_stretches[flow.stretch].flows;
        if (flow.pair.first != flow.pair.second) _stretches[flow.stretch].left[flow.pair] += flow.bytes;
    }
    if (_scope != Scope::PHASE) return;

    const auto together = graph->together(stretch_of);
    _by_stretch.resize(_stretches.size());
    for (size_t s = 0; s < _stretches.size(); ++s) {
        if (_stretches[s].left.empty()) continue;
        Bytes bytes;
        for (size_t t = 0; t < _stretches.size(); ++t)
            if (together[s][t]) for (const auto& [pair, left] : _stretches[t].left) bytes[pair] += left;
        for (auto& [pair, shares] : make(bytes))
            if (_stretches[s].left.count(pair)) _by_stretch[s].emplace(pair, std::move(shares));
    }
}

TrafficPlanner::Plan TrafficPlanner::make(const Bytes& bytes) const {
    std::vector<TrafficDemand> demands;
    std::vector<Pair> pairs;
    std::unordered_map<const void*, size_t> links;
    for (const auto& [pair, sum] : bytes) {
        if (!sum) continue;
        pairs.push_back(pair);
        demands.push_back({static_cast<double>(sum), {}});
        for (const auto& way : _ways_of(pair)) {
            demands.back().ways.emplace_back();
            for (const auto* link : way) demands.back().ways.back().push_back(links.emplace(link, links.size()).first->second);
        }
    }
    auto shares = planTraffic(demands, links.size()); // all links between switches have one speed
    Plan plan;
    for (size_t i = 0; i < pairs.size(); ++i)
        plan.emplace(pairs[i], std::make_shared<const std::vector<double>>(std::move(shares[i])));
    return plan;
}

TrafficPlanner::Bytes TrafficPlanner::beingSent() const {
    Bytes bytes;
    for (const auto stretch : _sending)
        for (const auto& [pair, left] : _stretches[stretch].left) bytes[pair] += left;
    return bytes;
}

TrafficPlanner::Plan TrafficPlanner::makeForSending() {
    _stale = false;
    ++_made;
    return make(beingSent());
}

double TrafficPlanner::busiest(const Plan& plan, const Bytes& bytes) const {
    std::unordered_map<const void*, double> links;
    double most = 0;
    for (const auto& [pair, sum] : bytes) {
        const auto found = plan.find(pair);
        const auto& shares = *(found == plan.end() ? _job.at(pair) : found->second);
        const auto ways = _ways_of(pair);
        for (size_t w = 0; w < ways.size(); ++w)
            for (const auto* link : ways[w]) most = std::max(most, links[link] += shares[w] * sum);
    }
    return most;
}

void TrafficPlanner::changed() {
    _stale = true;
    if (!_delay) return; // the next packet asks for the plan
    const auto bytes = beingSent();
    _outdated = busiest(_now, bytes) > busiest(_job, bytes) * (1 + 1e-9); // rounding errors only
    if (_making) return;
    _next = makeForSending();
    _making = true;
    eventlist().sourceIsPendingRel(*this, _delay);
}

void TrafficPlanner::doNextEvent() {
    _now = std::move(_next);
    _making = _outdated = false;
    if (_stale) changed();
}

void TrafficPlanner::started(GraStaticGraph::FlowKey flow) {
    if (_scope != Scope::SENDING) return;
    const auto stretch = _flows.at(flow.second).stretch;
    if (_sending.insert(stretch).second && !_stretches[stretch].left.empty()) changed();
}

void TrafficPlanner::ended(GraStaticGraph::FlowKey key) {
    if (_scope != Scope::SENDING) return;
    const auto& flow = _flows.at(key.second);
    auto& stretch = _stretches[flow.stretch];
    if (flow.pair.first != flow.pair.second) stretch.left.at(flow.pair) -= flow.bytes;
    if (--stretch.flows) return;
    _sending.erase(flow.stretch);
    if (!stretch.left.empty()) changed();
}

const TrafficPlanner::Shares* TrafficPlanner::shares(const Pair& pair, const GraStaticGraph::FlowKey* flow) {
    const auto look = [&](const Plan& plan) -> const Shares* {
        const auto found = plan.find(pair);
        return found == plan.end() ? nullptr : &found->second;
    };
    if (_scope == Scope::SENDING) {
        if (_stale && !_delay) _now = makeForSending();
        if (const auto* found = _outdated ? nullptr : look(_now)) return found;
    }
    if (_scope == Scope::PHASE && flow)
        if (const auto* found = look(_by_stretch[_flows.at(flow->second).stretch])) return found;
    return look(_job);
}
