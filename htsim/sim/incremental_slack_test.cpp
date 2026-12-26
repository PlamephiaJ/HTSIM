#ifdef NDEBUG
#undef NDEBUG
#endif

// Differential test: the incremental global_slack_online estimator must give
// the full estimator's results (up to floating-point reassociation) across
// random DAGs, progress orders (including out-of-order confirmations), FCT
// observations, idle clock advances and alternating GRA progress views.

#include <cassert>
#include <cmath>
#include <iostream>
#include <random>
#include <set>
#include <stdexcept>
#include "online_fct_predictor.h"
#include "routing_priority.h"

namespace {
using G = GraStaticGraph;
using Type = G::Type;
using Event = G::Event;
using Pending = std::map<MessageletKey, RoutingDemandPolicy::Ready>;
constexpr uint64_t bps = 8000000000ULL; // one payload byte/ns
constexpr uint32_t recv_offset = 100, dag_ranks = 1000;

struct Report { uint64_t dag; uint32_t rank; GraTaskEvent event; std::optional<G::EventKey> key; };

G::Dag randomDag(std::mt19937_64& rng, uint64_t index, size_t count) {
    G::Dag dag{index, {}};
    for (size_t i = 0; i < count; ++i) {
        const bool comm = rng() % 10 < 6;
        G::Node node{comm ? Type::COMM : Type::COMP, comm ? i : 0, 1 + rng() % 200, {}};
        if (comm) {
            node.collective_id = rng() % 3;
            node.comm_position = rng() % 3;
        }
        dag.nodes.push_back(node);
    }
    for (size_t i = 0; i + 1 < count; ++i) {
        for (size_t k = rng() % 3; k-- > 0;) dag.nodes[i].successors.push_back(i + 1 + rng() % (count - i - 1));
        if (rng() % 4 == 0) {
            const size_t successor = i + 1 + rng() % (count - i - 1);
            const auto target = dag.nodes[successor].type == Type::COMM && rng() % 2 ? Event::RECEIVE_START : Event::START;
            dag.dependencies.push_back({i, successor, rng() % 2 ? Event::START : Event::FINISH, target});
        }
    }
    const auto base = static_cast<uint32_t>(index * dag_ranks);
    for (size_t i = 0; i < count; ++i) {
        dag.tasks.emplace(G::TaskKey{base + static_cast<uint32_t>(i), 0}, G::TaskBinding{i, Event::START});
        if (dag.nodes[i].type == Type::COMM)
            dag.tasks.emplace(G::TaskKey{base + recv_offset + static_cast<uint32_t>(i), 0},
                              G::TaskBinding{i, Event::RECEIVE_START});
    }
    return dag;
}

bool near(long double a, long double b) { return std::fabs(a - b) <= 1e-6L + 1e-12L * std::fabs(b); }
bool near(std::optional<long double> a, std::optional<long double> b) {
    return a.has_value() == b.has_value() && (!a || near(*a, *b));
}

void compare(const RoutingPriorityStrategy::Estimates& full, const RoutingPriorityStrategy::Estimates& incremental) {
    assert(full.size() == incremental.size());
    for (const auto& item : full) {
        const auto& f = item.second;
        const auto& i = incremental.at(item.first);
        assert(f.strategy == i.strategy && f.scope == i.scope);
        assert(f.frontier_events == i.frontier_events && f.finish_at_frontier == i.finish_at_frontier);
        assert(f.collective_id == i.collective_id && f.comm_position == i.comm_position);
        assert(f.predicted_fct_ns == i.predicted_fct_ns && f.fct_sample_count == i.fct_sample_count);
        assert(f.nominal_fallback == i.nominal_fallback && f.fct_horizon == i.fct_horizon);
        assert(f.prediction_time_ns == i.prediction_time_ns);
        if (f.scope == "completed") continue;
        assert(near(f.relative_slack, i.relative_slack) && near(f.global_slack_ns, i.global_slack_ns));
        assert(near(f.estimated_finish_time_ns, i.estimated_finish_time_ns));
        assert(near(f.estimated_workload_end_ns, i.estimated_workload_end_ns));
        assert(f.nominal_tail_ns == i.nominal_tail_ns && f.dynamic_tail_ns == i.dynamic_tail_ns);
        assert(near(f.remaining_ns, i.remaining_ns));
    }
}

void runTrial(uint64_t seed, bool size_class_fallback) {
    std::mt19937_64 rng(seed);
    std::vector<G::Dag> dags{randomDag(rng, 0, 10 + rng() % 30), randomDag(rng, 1, 10 + rng() % 30)};
    if (size_class_fallback) // few distinct sizes and many positions: most predictions start without a sample
        for (auto& dag : dags)
            for (auto& node : dag.nodes) {
                node.work = 10 + 10 * (node.work % 3);
                if (node.type == Type::COMM) node.comm_position = node.flow_id / 2;
            }
    const auto graph = G::build(std::move(dags), bps);
    auto versions = std::make_shared<GraExecutionProgress::ConfirmationVersions>(graph->componentCount());
    GraExecutionProgress first(graph, versions), second(graph, versions);
    auto predictor = std::make_shared<OnlineFctPredictor>(*graph, size_class_fallback);
    const auto full = makeRoutingPriorityStrategy("global_slack_online", *graph, predictor);
    const auto incremental = makeRoutingPriorityStrategy("global_slack_online", *graph, predictor, true);

    Pending pending;
    std::vector<Report> reports;
    std::map<uint32_t, uint64_t> next_version;
    for (const auto& dag : graph->dags()) {
        for (const auto& task : dag.second.tasks) {
            const auto node = task.second.node_index;
            reports.push_back({dag.first, task.first.first, GraTaskEvent::START,
                               G::EventKey{dag.first, node, task.second.start_event}});
            reports.push_back({dag.first, task.first.first, GraTaskEvent::FINISH,
                task.second.start_event == Event::START ? std::optional<G::EventKey>{{dag.first, node, Event::FINISH}}
                                                        : std::nullopt});
        }
        for (const auto& node : dag.second.nodes)
            if (node.type == Type::COMM) {
                const MessageletKey key{dag.first, node.flow_id, 0};
                pending.emplace(key, RoutingDemandPolicy::Ready{key, 0, 24, 100, 0});
            }
    }
    std::vector<bool> sent(reports.size(), false);
    std::set<G::FlowKey> observed;
    uint64_t now = 0;
    const auto confirmed = [&](const G::EventKey& key) { return first.eventTime(key).has_value(); };
    const auto ready = [&](const G::EventKey& key) {
        const auto found = graph->eventPredecessors().find(key);
        if (found == graph->eventPredecessors().end()) return true;
        for (const auto& input : found->second) if (!confirmed(input)) return false;
        return true;
    };
    for (int step = 0; step < 400; ++step) {
        const auto action = rng() % 10;
        if (action < 6) {
            // Same-rank reports stay in order; 10% ignore DAG readiness.
            const bool any = rng() % 10 == 0;
            std::vector<size_t> eligible;
            for (size_t r = 0; r < reports.size(); ++r) {
                if (sent[r]) continue;
                const auto& report = reports[r];
                if ((report.event == GraTaskEvent::START) != (next_version[report.rank] == 0)) continue;
                if (report.key && !any && !ready(*report.key)) continue;
                eligible.push_back(r);
            }
            if (!eligible.empty()) {
                const auto r = eligible[rng() % eligible.size()];
                const auto& report = reports[r];
                sent[r] = true;
                const GraProgressReport message{report.dag, report.rank, 0, report.event,
                                                ++next_version[report.rank], now};
                first.receive(message);
                second.receive(message);
            }
        } else if (action < 8) {
            std::vector<G::FlowKey> started;
            for (const auto& dag : graph->dags())
                for (size_t node = 0; node < dag.second.nodes.size(); ++node) {
                    const auto& value = dag.second.nodes[node];
                    if (value.type != Type::COMM || observed.count({dag.first, value.flow_id})) continue;
                    if (confirmed({dag.first, node, Event::START})) started.push_back({dag.first, value.flow_id});
                }
            if (!started.empty()) {
                const auto flow = started[rng() % started.size()];
                const auto& nodes = graph->dags().at(flow.first).nodes;
                size_t node = 0;
                while (nodes[node].type != Type::COMM || nodes[node].flow_id != flow.second) ++node;
                const auto start = *first.eventTime({flow.first, node, Event::START});
                const auto end = start + rng() % (now - start + 1);
                assert(predictor->observeCompletion(flow, start * 1000, end * 1000 + rng() % 1000, now * 1000 + 999));
                observed.insert(flow);
                now += 1; // completions become visible at the next whole ns
            }
        } else {
            now += rng() % 60;
        }
        const auto& view = step % 2 ? first : second;
        compare(full->evaluate(view, now, pending), incremental->evaluate(view, now, pending));
    }

    // A lagging view and a clock that moves backwards are rejected, not mixed.
    GraExecutionProgress lagging(graph, versions);
    if (!first.confirmedEvents().empty()) {
        bool rejected = false;
        try { incremental->evaluate(lagging, now, pending); } catch (const std::logic_error&) { rejected = true; }
        assert(rejected);
    }
    if (now > 0) {
        bool rejected = false;
        try { incremental->evaluate(first, now - 1, pending); } catch (const std::logic_error&) { rejected = true; }
        assert(rejected);
    }
}

void checkFactoryAndEmptyPending() {
    std::mt19937_64 rng(7);
    const auto graph = G::build({randomDag(rng, 0, 8)}, bps);
    bool rejected = false;
    try { makeRoutingPriorityStrategy("global_slack", *graph, nullptr, true); }
    catch (const std::invalid_argument&) { rejected = true; }
    assert(rejected);
    GraExecutionProgress progress(graph);
    const auto strategy = makeRoutingPriorityStrategy("global_slack_online", *graph, nullptr, true);
    assert(strategy->usesProgress() && strategy->evaluate(progress, 0, {}).empty());
}
} // namespace

int main() {
    checkFactoryAndEmptyPending();
    for (uint64_t seed = 1; seed <= 300; ++seed)
        for (const bool size_class_fallback : {false, true}) runTrial(seed, size_class_fallback);
    std::cout << "incremental_slack_test passed" << std::endl;
    return 0;
}
