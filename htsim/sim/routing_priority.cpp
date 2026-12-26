#include "routing_priority.h"
#include "online_fct_predictor.h"

#include <algorithm>
#include <limits>
#include <set>
#include <stdexcept>

namespace {
using G = GraStaticGraph;
using Key = G::EventKey;
using Flow = G::FlowKey;

// Nominal event timing for the static Global Slack and Join Slack strategies.
class EventTimeEstimator {
public:
    struct Prediction {
        std::set<uint64_t> dags;
        std::set<Key> frontier;
        std::map<uint64_t, size_t> frontier_counts;
        std::map<Key, long double> eta;
    };
    explicit EventTimeEstimator(const G& graph) : _graph(graph) {
        for (const auto& arc : graph.eventArcs()) {
            inputs[arc.target].push_back(arc);
            outputs[arc.source].push_back(arc);
        }
        for (const auto& dag : graph.dags())
            for (size_t node = 0; node < dag.second.nodes.size(); ++node)
                if (dag.second.nodes[node].type == G::Type::COMM)
                    finishes.emplace(Flow{dag.first, dag.second.nodes[node].flow_id},
                                     Key{dag.first, node, G::Event::FINISH});
        for (auto it = graph.eventOrder().rbegin(); it != graph.eventOrder().rend(); ++it) {
            auto& tail = nominal_tail[*it];
            const auto outgoing = outputs.find(*it);
            if (outgoing == outputs.end()) terminals[it->dag_index].push_back(*it);
            else for (const auto& arc : outgoing->second)
                // No stopping at Join entries. This is the complete nominal
                // tail from this event to a final workload terminal.
                tail = std::max(tail, arc.cost_ns + nominal_tail.at(arc.target));
        }
    }
    Prediction predict(const GraExecutionProgress& progress, uint64_t now_ns,
        const std::map<MessageletKey, RoutingDemandPolicy::Ready>& pending) const {
        Prediction result;
        for (const auto& item : pending) result.dags.insert(item.first.dag_id);
        for (auto dag : result.dags) {
            const auto visible = progress.frontier(dag);
            result.frontier.insert(visible.begin(), visible.end());
            result.frontier_counts[dag] = visible.size();
        }
        // Confirmed events retain their actual times. Frontier starts run now;
        // blocked starts wait for inputs. START -> FINISH costs subtract elapsed
        // service for active work. Overdue unconfirmed FINISH keeps one ns.
        const long double now = now_ns;
        for (const auto& event : _graph.eventOrder()) {
            if (!result.dags.count(event.dag_index)) continue;
            const auto actual = progress.eventTime(event);
            if (actual) { result.eta[event] = *actual; continue; }
            long double arrival = now;
            const auto incoming = inputs.find(event);
            if (incoming != inputs.end() &&
                (event.event == G::Event::FINISH || !result.frontier.count(event)))
                for (const auto& arc : incoming->second)
                    arrival = std::max(arrival, result.eta.at(arc.source) + arc.cost_ns);
            if (event.event == G::Event::FINISH) arrival = std::max(arrival, now + 1);
            result.eta[event] = arrival;
        }
        return result;
    }
    std::map<Key, std::vector<G::EventArc>> inputs, outputs;
    std::map<Flow, Key> finishes;
    std::map<uint64_t, std::vector<Key>> terminals;
    std::map<Key, long double> nominal_tail;
private:
    const G& _graph;
};

void rankEstimates(RoutingPriorityStrategy::Estimates& estimates) {
    // Reuse integer-priority arbitration. Equal relative slack gets the same
    // ordinal rank; no D or duration tie break is introduced.
    std::vector<std::pair<long double, MessageletKey>> ordered;
    for (const auto& item : estimates) if (item.second.scope != "completed")
        ordered.push_back({item.second.relative_slack.value_or(0), item.first});
    std::sort(ordered.begin(), ordered.end(), [](const auto& a, const auto& b) {
        if (a.first != b.first) return a.first > b.first; // least urgent first
        return a.second < b.second;
    });
    uint64_t rank = 0;
    std::optional<long double> previous;
    for (const auto& item : ordered) {
        if (!previous || *previous != item.first) ++rank;
        estimates.at(item.second).priority = rank;
        previous = item.first;
    }
}

class DownstreamPriority final : public RoutingPriorityStrategy {
public:
    explicit DownstreamPriority(const G& graph) : _graph(graph) {}
    Estimates evaluate(const GraExecutionProgress&, uint64_t,
        const std::map<MessageletKey, RoutingDemandPolicy::Ready>& pending) const override {
        Estimates result;
        for (const auto& item : pending) {
            Estimate estimate;
            estimate.priority = _graph.dTable().at({item.first.dag_id, item.first.flow_id});
            estimate.strategy = "dag_downstream";
            estimate.scope = "static";
            result.emplace(item.first, estimate);
        }
        return result;
    }
private:
    const G& _graph;
};

class JoinSlackPriority final : public RoutingPriorityStrategy {
public:
    bool usesProgress() const override { return true; }
    explicit JoinSlackPriority(const G& graph) : _graph(graph), _timing(graph) {
        // Terminal paths stop at the first physical Join, just as structureTable
        // does. A bypass that ends without a Join still gets a virtual context.
        std::map<Key, std::set<Key>> terminals;
        for (auto it = graph.eventOrder().rbegin(); it != graph.eventOrder().rend(); ++it) {
            const auto outgoing = _timing.outputs.find(*it);
            if (outgoing == _timing.outputs.end()) {
                terminals[*it].insert(*it);
                _terminals[it->dag_index].push_back(*it);
            } else for (const auto& arc : outgoing->second) {
                if (arc.join_entry) continue;
                const auto& downstream = terminals[arc.target];
                terminals[*it].insert(downstream.begin(), downstream.end());
            }
        }
        for (const auto& dag : graph.dags()) {
            for (size_t node = 0; node < dag.second.nodes.size(); ++node) {
                const auto& value = dag.second.nodes[node];
                if (value.type != G::Type::COMM) continue;
                const Flow flow{dag.first, value.flow_id};
                const Key finish{dag.first, node, G::Event::FINISH};
                auto& contexts = _contexts[flow];
                for (const auto& record : graph.structureTable().at(flow))
                    contexts.push_back({record.join_id, record.branch_id, std::nullopt});
                for (const auto& terminal : terminals[finish])
                    contexts.push_back({std::nullopt, terminal.node_index, terminal});
            }
        }
    }

    Estimates evaluate(const GraExecutionProgress& progress, uint64_t now_ns,
        const std::map<MessageletKey, RoutingDemandPolicy::Ready>& pending) const override {
        Estimates result;
        if (pending.empty()) return result;
        const auto prediction = _timing.predict(progress, now_ns, pending);
        const auto& dags = prediction.dags;
        const auto& frontier = prediction.frontier;
        const auto& frontier_counts = prediction.frontier_counts;
        const auto& eta = prediction.eta;
        const long double now = now_ns;
        const auto remaining = [&](Key event) { return std::max(0.0L, eta.at(event) - now); };
        // Include every branch of the Join, even remote, blocked, compute-only,
        // or already-committed branches absent from the local pending set.
        std::map<G::JoinKey, std::map<uint64_t, long double>> joins;
        std::map<G::JoinKey, bool> open;
        for (const auto& item : _graph.joinBranches()) {
            const auto dag = std::get<0>(item.first);
            if (!dags.count(dag)) continue;
            const G::JoinKey join{dag, std::get<1>(item.first)};
            auto& value = joins[join][std::get<2>(item.first)];
            for (const auto& event : item.second) {
                value = std::max(value, remaining(event));
                if (!progress.eventTime(event)) open[join] = true;
            }
        }
        for (const auto& item : pending) {
            const auto& key = item.first;
            const Flow flow{key.dag_id, key.flow_id};
            const auto finish = _timing.finishes.at(flow);
            Estimate estimate;
            estimate.strategy = "join_slack";
            estimate.scope = "no_open_join";
            estimate.frontier_events = frontier_counts.at(key.dag_id);
            estimate.finish_at_frontier = frontier.count(finish) != 0;
            if (progress.eventTime(finish)) {
                estimate.scope = "completed";
                result.emplace(key, estimate);
                continue;
            }
            for (const auto& context : _contexts.at(flow)) {
                long double own = 0, peer = 0;
                size_t peers = 0;
                if (context.join) {
                    const G::JoinKey join{key.dag_id, *context.join};
                    if (!open[join]) continue;
                    const auto& branches = joins.at(join);
                    own = branches.at(context.branch);
                    for (const auto& branch : branches) if (branch.first != context.branch) {
                        peer = std::max(peer, branch.second);
                        ++peers;
                    }
                } else {
                    own = remaining(*context.terminal);
                    for (const auto& terminal : _terminals.at(key.dag_id)) if (!(terminal == *context.terminal)) {
                        peer = std::max(peer, remaining(terminal));
                        ++peers;
                    }
                }
                const auto slack = peers ? peer - own : 0.0L;
                const auto relative = slack / std::max({own, peer, 1.0L});
                // Fanout can affect several nearest Joins: protect its most
                // limiting context. No downstream D is used to break ties.
                if (!estimate.relative_slack || relative < *estimate.relative_slack) {
                    estimate.scope = context.join ? "join" : "virtual_join";
                    estimate.join_id = context.join;
                    estimate.branch_id = context.branch;
                    estimate.remaining_ns = own;
                    estimate.peer_remaining_ns = peers ? peer : own;
                    estimate.slack_ns = slack;
                    estimate.relative_slack = relative;
                }
            }
            result.emplace(key, estimate);
        }
        rankEstimates(result);
        return result;
    }
private:
    struct Context {
        std::optional<uint64_t> join;
        uint64_t branch;
        std::optional<Key> terminal;
    };
    const G& _graph;
    EventTimeEstimator _timing;
    std::map<Flow, std::vector<Context>> _contexts;
    std::map<uint64_t, std::vector<Key>> _terminals;
};

void setGlobalSlack(RoutingPriorityStrategy::Estimate& estimate, uint64_t now_ns, long double finish,
    long double nominal_tail, long double tail, long double end, size_t end_node) {
    const auto slack = end - (finish + tail);
    estimate.estimated_finish_time_ns = finish;
    estimate.nominal_tail_ns = nominal_tail;
    estimate.estimated_workload_end_ns = end;
    estimate.global_end_node_index = end_node;
    estimate.global_slack_ns = slack;
    estimate.slack_ns = slack;
    estimate.remaining_ns = std::max(0.0L, finish - now_ns);
    // The denominator is identical within one workload. Across DAGs it
    // avoids raw-time bias.
    estimate.relative_slack = slack / std::max(1.0L, end - now_ns);
}

class GlobalSlackPriority final : public RoutingPriorityStrategy {
public:
    explicit GlobalSlackPriority(const G& graph) : _timing(graph) {}
    bool usesProgress() const override { return true; }
    Estimates evaluate(const GraExecutionProgress& progress, uint64_t now_ns,
        const std::map<MessageletKey, RoutingDemandPolicy::Ready>& pending) const override {
        Estimates result;
        if (pending.empty()) return result;
        const auto prediction = _timing.predict(progress, now_ns, pending);
        std::map<uint64_t, std::pair<long double, Key>> ends;
        for (auto dag : prediction.dags) {
            const auto& terminals = _timing.terminals.at(dag);
            auto latest = terminals.front();
            for (const auto& terminal : terminals)
                if (prediction.eta.at(terminal) > prediction.eta.at(latest)) latest = terminal;
            ends.emplace(dag, std::make_pair(prediction.eta.at(latest), latest));
        }
        for (const auto& item : pending) {
            const auto& key = item.first;
            const auto finish = _timing.finishes.at({key.dag_id, key.flow_id});
            Estimate estimate;
            estimate.strategy = "global_slack";
            estimate.scope = "global";
            estimate.frontier_events = prediction.frontier_counts.at(key.dag_id);
            estimate.finish_at_frontier = prediction.frontier.count(finish) != 0;
            if (progress.eventTime(finish)) {
                estimate.scope = "completed";
                result.emplace(key, estimate);
                continue;
            }
            const auto tail = _timing.nominal_tail.at(finish);
            const auto& end = ends.at(key.dag_id);
            setGlobalSlack(estimate, now_ns, prediction.eta.at(finish), tail, tail, end.first, end.second.node_index);
            result.emplace(key, estimate);
        }
        rankEstimates(result);
        return result;
    }
private:
    EventTimeEstimator _timing;
};

class OnlineGlobalSlackPriority final : public RoutingPriorityStrategy {
    static constexpr size_t no_flow = std::numeric_limits<size_t>::max();
    struct Arc { size_t event, flow; uint64_t nominal_ns; };
    struct Event { std::vector<Arc> inputs, outputs; bool finish = false; };
    struct Comm { size_t index, start, finish, predictor_index; };
    struct Component {
        std::vector<size_t> events, terminals, unconfirmed;
        std::vector<Comm> comms;
        std::optional<uint64_t> progress_version;
        uint64_t history_revision = 0, cost_time = 0, eta_time = 0;
        size_t frontier_count = 0, latest = 0;
        bool eta_time_initialized = false;
    };
    struct DagEstimate { size_t latest, frontier_count; };

public:
    OnlineGlobalSlackPriority(const G& graph, std::shared_ptr<const OnlineFctPredictor> predictor)
        : _graph(graph), _predictor(std::move(predictor)), _indexed_history(&_predictor->graph() == &graph),
          _events(graph.eventOrder().size()),
          _components(graph.componentCount()), _eta(_events.size()), _tail(_events.size()),
          _nominal_tail(_events.size()), _frontier(_events.size()), _actual(_events.size()) {
        std::vector<size_t> comm_at_start(_events.size(), no_flow);
        for (const auto& item : graph.dags()) {
            _dag_components.try_emplace(item.first);
            const auto& nodes = item.second.nodes;
            for (size_t node = 0; node < nodes.size(); ++node) {
                if (nodes[node].type != G::Type::COMM) continue;
                const Flow key{item.first, nodes[node].flow_id};
                const Comm comm{_comms.size(), graph.eventIndex({item.first, node, G::Event::START}),
                    graph.eventIndex({item.first, node, G::Event::FINISH}),
                    _indexed_history ? _predictor->flowIndex(key) : no_flow};
                _comms.emplace(key, comm);
                comm_at_start[comm.start] = comm.index;
                _components[graph.eventComponent(comm.start)].comms.push_back(comm);
            }
        }
        _fcts.resize(_comms.size());
        for (const auto& arc : graph.eventArcs()) {
            const auto src = graph.eventIndex(arc.source), dst = graph.eventIndex(arc.target);
            const bool lifecycle = arc.source.node_index == arc.target.node_index &&
                arc.source.event == G::Event::START && arc.target.event == G::Event::FINISH;
            const auto flow = lifecycle ? comm_at_start[src] : no_flow;
            _events[src].outputs.push_back({dst, flow, arc.cost_ns});
            _events[dst].inputs.push_back({src, flow, arc.cost_ns});
        }
        for (size_t i = 0; i < _events.size(); ++i) {
            const auto& key = graph.eventOrder()[i];
            const auto component = graph.eventComponent(i);
            auto& data = _components[component];
            if (data.events.empty()) _dag_components.at(key.dag_index).push_back(component);
            data.events.push_back(i);
            _events[i].finish = key.event == G::Event::FINISH;
            if (_events[i].outputs.empty()) data.terminals.push_back(i);
        }
        for (size_t i = _events.size(); i-- > 0;)
            for (const auto& arc : _events[i].outputs)
                _nominal_tail[i] = std::max(_nominal_tail[i], arc.nominal_ns + _nominal_tail[arc.event]);
    }

    bool usesProgress() const override { return true; }

    Estimates evaluate(const GraExecutionProgress& progress, uint64_t now_ns,
        const std::map<MessageletKey, RoutingDemandPolicy::Ready>& pending) const override {
        Estimates result;
        std::map<uint64_t, DagEstimate> dags;
        for (const auto& item : pending) {
            const auto& key = item.first;
            auto [dag, inserted] = dags.try_emplace(key.dag_id);
            if (inserted) dag->second = prepareDag(key.dag_id, progress, now_ns);
            const auto& comm = _comms.at({key.dag_id, key.flow_id});
            const auto& fct = _fcts[comm.index];
            Estimate estimate;
            estimate.strategy = "global_slack_online";
            estimate.scope = _actual[comm.finish] ? "completed" : "global";
            estimate.frontier_events = dag->second.frontier_count;
            estimate.finish_at_frontier = _frontier[comm.finish];
            estimate.collective_id = fct.collective_id;
            estimate.comm_position = fct.comm_position;
            estimate.prediction_time_ns = now_ns;
            estimate.predicted_fct_ns = fct.fct_ns;
            estimate.fct_sample_count = fct.sample_count;
            estimate.nominal_fallback = fct.nominal_fallback;
            estimate.fct_horizon = fct.horizon == OnlineFctPredictor::Horizon::ShortTerm ? "short_term" : "long_term";
            estimate.dynamic_tail_ns = _tail[comm.finish];
            if (!_actual[comm.finish]) {
                const auto end = dag->second.latest;
                setGlobalSlack(estimate, now_ns, _eta[comm.finish], _nominal_tail[comm.finish],
                    _tail[comm.finish], _eta[end], _graph.eventOrder()[end].node_index);
            }
            result.emplace(key, std::move(estimate));
        }
        rankEstimates(result);
        return result;
    }

private:
    long double cost(const Arc& arc) const {
        return arc.flow == no_flow ? arc.nominal_ns : _fcts[arc.flow].fct_ns;
    }

    bool later(size_t candidate, size_t other) const {
        // The reference selects the first equal terminal in reverse topo order.
        return _eta[candidate] > _eta[other] || (_eta[candidate] == _eta[other] && candidate > other);
    }

    DagEstimate prepareDag(uint64_t dag, const GraExecutionProgress& progress, uint64_t now_ns) const {
        DagEstimate result{_events.size(), 0};
        std::optional<std::set<Key>> external_frontier;
        if (&progress.graph() != &_graph) {
            const auto visible = progress.frontier(dag);
            external_frontier.emplace(visible.begin(), visible.end());
        }
        for (const auto id : _dag_components.at(dag)) {
            auto& component = _components[id];
            prepareComponent(id, component, progress, now_ns, external_frontier ? &*external_frontier : nullptr);
            result.frontier_count += component.frontier_count;
            if (result.latest == _events.size() || later(component.latest, result.latest))
                result.latest = component.latest;
        }
        if (external_frontier) result.frontier_count = external_frontier->size();
        return result;
    }

    OnlineFctPredictor::Prediction predictFct(const Comm& comm, uint64_t now_ns) const {
        const auto horizon = _actual[comm.start] ? OnlineFctPredictor::Horizon::ShortTerm
                                                 : OnlineFctPredictor::Horizon::LongTerm;
        if (_indexed_history) return _predictor->predictIndexed(comm.predictor_index, now_ns, horizon);
        const auto& start = _graph.eventOrder()[comm.start];
        const auto& flow = _graph.dags().at(start.dag_index).nodes[start.node_index];
        return _predictor->predict({start.dag_index, flow.flow_id}, now_ns, horizon);
    }

    void prepareComponent(size_t id, Component& component, const GraExecutionProgress& progress, uint64_t now_ns,
        const std::set<Key>* external_frontier) const {
        const auto version = external_frontier ? std::nullopt : std::optional<uint64_t>{progress.componentVersion(id)};
        const bool progress_changed = !version || component.progress_version != version;
        if (progress_changed) {
            component.frontier_count = 0;
            component.unconfirmed.clear();
            for (const auto i : component.events) {
                _actual[i] = external_frontier ? progress.eventTime(_graph.eventOrder()[i]) : progress.indexedTime(i);
                if (_actual[i]) _eta[i] = *_actual[i];
                else component.unconfirmed.push_back(i);
            }
            for (const auto i : component.events) {
                const auto& incoming = _events[i].inputs;
                _frontier[i] = external_frontier ? external_frontier->count(_graph.eventOrder()[i]) != 0
                    : !_actual[i] && std::all_of(incoming.begin(), incoming.end(),
                        [&](const Arc& arc) { return _actual[arc.event].has_value(); });
                component.frontier_count += _frontier[i];
            }
            component.progress_version = version;
        }

        const auto history = _indexed_history ? _predictor->componentHistory(id) : OnlineFctPredictor::ComponentHistory{};
        bool costs_changed = false;
        // Once every recorded sample in this component is visible, moving the
        // clock alone cannot change the predictions. A history update marks
        // every component that consumes the updated collective window.
        if (progress_changed || !_indexed_history || component.history_revision != history.revision ||
            (component.cost_time != now_ns && std::min(component.cost_time, now_ns) < history.latest_visible_ns)) {
            for (const auto& comm : component.comms) {
                const auto fct = predictFct(comm, now_ns);
                costs_changed |= _fcts[comm.index].fct_ns != fct.fct_ns;
                _fcts[comm.index] = fct;
            }
            component.history_revision = history.revision;
            component.cost_time = now_ns;
        }
        if (costs_changed || !component.eta_time_initialized) {
            // Reverse propagation is independent of both confirmed times and
            // the current clock. Only changes to an arc's cost invalidate it.
            for (auto it = component.events.rbegin(); it != component.events.rend(); ++it) {
                long double tail = 0;
                for (const auto& arc : _events[*it].outputs)
                    tail = std::max(tail, cost(arc) + _tail[arc.event]);
                _tail[*it] = tail;
            }
        }
        // Confirmed ETAs are fixed. Recompute only unconfirmed events in their
        // original forward order, and keep completed components across clocks.
        if (progress_changed || (!component.unconfirmed.empty() && (costs_changed || component.eta_time != now_ns))) {
            const long double now = now_ns;
            for (const auto i : component.unconfirmed) {
                const auto& event = _events[i];
                long double arrival = now;
                if (event.finish || !_frontier[i])
                    for (const auto& arc : event.inputs) arrival = std::max(arrival, _eta[arc.event] + cost(arc));
                if (event.finish) arrival = std::max(arrival, now + 1);
                _eta[i] = arrival;
            }
            component.latest = component.terminals.back();
            for (const auto terminal : component.terminals)
                if (later(terminal, component.latest)) component.latest = terminal;
            component.eta_time = now_ns;
            component.eta_time_initialized = true;
        }
    }

    const G& _graph;
    std::shared_ptr<const OnlineFctPredictor> _predictor;
    const bool _indexed_history;
    std::vector<Event> _events;
    std::map<Flow, Comm> _comms;
    std::map<uint64_t, std::vector<size_t>> _dag_components;
    mutable std::vector<Component> _components;
    mutable std::vector<long double> _eta, _tail;
    std::vector<long double> _nominal_tail;
    mutable std::vector<uint8_t> _frontier;
    mutable std::vector<std::optional<uint64_t>> _actual;
    mutable std::vector<OnlineFctPredictor::Prediction> _fcts;
};

// Same estimates as OnlineGlobalSlackPriority (frozen Exp9.1.4 formula), kept
// up to date incrementally instead of re-deriving each weak component:
// - Forward ETA is held as eta(t) = max(B, t + A). Advancing the clock alone
//   needs no work. An event's change propagates only while its function on
//   t >= now changes; a B dominated by now + A is dropped (queries never move
//   back in time), so far fewer events change than ETA values would suggest.
// - Backward tails propagate only into events a query can still read. A closed
//   event (confirmed, with every predecessor closed) is never read again, and
//   nothing upstream of it can be unconfirmed.
// - Work is seeded from the progress view's confirmation log and the
//   predictor's observation log; the whole graph is visited only at startup.
// Results match the full estimator up to floating-point reassociation of
// t + sum(costs). Every queried GRA view must hold the same confirmations.
class IncrementalOnlineGlobalSlackPriority final : public RoutingPriorityStrategy {
    using Index = uint32_t;
    static constexpr Index none = std::numeric_limits<Index>::max();
    struct Arc { Index event, comm; uint64_t nominal_ns; };
    struct Comm { Index start, finish; size_t predictor_index; };
    struct DagState {
        std::multiset<std::pair<long double, Index>> b, a; // terminal (B, A)
        size_t frontier = 0;
    };
    enum : uint8_t { CONFIRMED = 1, FRONTIER = 2, CLOSED = 4, FINISH = 8, TERMINAL = 16, MARKED = 32 };

    // Dirty events, drained in index (= topological) order or its reverse.
    class DirtySet {
    public:
        void resize(size_t n) { _words.assign(n / 64 + 1, 0); }
        void push(Index i) {
            _words[i >> 6] |= uint64_t{1} << (i & 63);
            _lo = std::min(_lo, i);
            _hi = std::max(_hi, i);
        }
        template <class F> void drainAscending(F process) {
            for (size_t w = _lo >> 6; _lo <= _hi && w <= (_hi >> 6); ++w)
                while (_words[w]) {
                    const auto bit = __builtin_ctzll(_words[w]);
                    _words[w] &= _words[w] - 1;
                    process(static_cast<Index>(w * 64 + bit));
                }
            reset();
        }
        template <class F> void drainDescending(F process) {
            if (_lo > _hi) return reset();
            for (size_t w = _hi >> 6;; --w) {
                while (_words[w]) {
                    const auto bit = 63 - __builtin_clzll(_words[w]);
                    _words[w] &= ~(uint64_t{1} << bit);
                    process(static_cast<Index>(w * 64 + bit));
                }
                if (w <= (_lo >> 6)) break;
            }
            reset();
        }
    private:
        void reset() { _lo = none; _hi = 0; }
        std::vector<uint64_t> _words;
        Index _lo = none, _hi = 0;
    };

public:
    IncrementalOnlineGlobalSlackPriority(const G& graph, std::shared_ptr<const OnlineFctPredictor> predictor)
        : _graph(graph), _predictor(std::move(predictor)) {
        if (&_predictor->graph() != &graph)
            throw std::invalid_argument("Incremental global_slack_online requires a predictor built on its graph");
        const size_t n = graph.eventOrder().size();
        if (n >= none) throw std::length_error("Incremental global_slack_online supports fewer than 2^32 events");
        _flags.assign(n, 0);
        _time.assign(n, 0);
        _b.assign(n, neg());
        _a.assign(n, neg());
        _tail.assign(n, 0);
        _nominal_tail.assign(n, 0);
        _unconfirmed_preds.assign(n, 0);
        _unclosed_preds.assign(n, 0);
        _comm_at_start.assign(n, none);
        _forward.resize(n);
        _backward.resize(n);
        _flow_comm.assign(_predictor->flowCount(), none);
        for (const auto& item : graph.dags()) {
            _dags.try_emplace(item.first);
            const auto& nodes = item.second.nodes;
            for (size_t node = 0; node < nodes.size(); ++node) {
                if (nodes[node].type != G::Type::COMM) continue;
                const Flow key{item.first, nodes[node].flow_id};
                const auto c = static_cast<Index>(_comms.size());
                const auto start = static_cast<Index>(graph.eventIndex({item.first, node, G::Event::START}));
                const auto finish = static_cast<Index>(graph.eventIndex({item.first, node, G::Event::FINISH}));
                const auto prediction = _predictor->flowIndex(key);
                _comms.push_back({start, finish, prediction});
                _comm_index.emplace(key, c);
                _comm_at_start[start] = c;
                _flow_comm.at(prediction) = c;
            }
        }
        // Compressed adjacency in both directions. Only a COMM's own
        // START -> FINISH arc carries its predicted FCT, as in the full estimator.
        std::vector<std::pair<Index, Index>> ends;
        ends.reserve(graph.eventArcs().size());
        _in_offset.assign(n + 1, 0);
        _out_offset.assign(n + 1, 0);
        for (const auto& arc : graph.eventArcs()) {
            const auto src = static_cast<Index>(graph.eventIndex(arc.source));
            const auto dst = static_cast<Index>(graph.eventIndex(arc.target));
            if (src >= dst) throw std::logic_error("GRA event indices are not topologically ordered");
            ends.emplace_back(src, dst);
            ++_out_offset[src + 1];
            ++_in_offset[dst + 1];
        }
        for (size_t i = 0; i < n; ++i) {
            _in_offset[i + 1] += _in_offset[i];
            _out_offset[i + 1] += _out_offset[i];
        }
        _in.resize(ends.size());
        _out.resize(ends.size());
        auto in_next = _in_offset, out_next = _out_offset;
        for (size_t k = 0; k < ends.size(); ++k) {
            const auto& arc = graph.eventArcs()[k];
            const auto [src, dst] = ends[k];
            const bool lifecycle = arc.source.node_index == arc.target.node_index &&
                arc.source.event == G::Event::START && arc.target.event == G::Event::FINISH;
            const auto comm = lifecycle ? _comm_at_start[src] : none;
            _out[out_next[src]++] = {dst, comm, arc.cost_ns};
            _in[in_next[dst]++] = {src, comm, arc.cost_ns};
        }

        // Cold start: no confirmation, nominal or history-free predictions.
        // A history that already exists is replayed from the observation log.
        _fcts.reserve(_comms.size());
        for (const auto& comm : _comms)
            _fcts.push_back(_predictor->predictIndexed(comm.predictor_index, 0, OnlineFctPredictor::Horizon::LongTerm));
        for (Index i = 0; i < n; ++i) {
            const auto degree = static_cast<uint32_t>(_in_offset[i + 1] - _in_offset[i]);
            _unconfirmed_preds[i] = _unclosed_preds[i] = degree;
            if (graph.eventOrder()[i].event == G::Event::FINISH) _flags[i] |= FINISH;
            if (_out_offset[i + 1] == _out_offset[i]) _flags[i] |= TERMINAL;
            if (!degree) {
                _flags[i] |= FRONTIER;
                ++dagState(i).frontier;
            }
        }
        for (Index i = 0; i < n; ++i) {
            const auto [b, a] = forward(i, 0);
            _b[i] = b;
            _a[i] = a;
            if (_flags[i] & TERMINAL) {
                auto& dag = dagState(i);
                dag.b.emplace(b, i);
                dag.a.emplace(a, i);
            }
        }
        for (Index i = n; i-- > 0;) {
            _tail[i] = tail(i);
            long double nominal = 0;
            for (auto k = _out_offset[i]; k < _out_offset[i + 1]; ++k)
                nominal = std::max(nominal, _out[k].nominal_ns + _nominal_tail[_out[k].event]);
            _nominal_tail[i] = nominal;
        }
    }

    bool usesProgress() const override { return true; }

    Estimates evaluate(const GraExecutionProgress& progress, uint64_t now_ns,
        const std::map<MessageletKey, RoutingDemandPolicy::Ready>& pending) const override {
        Estimates result;
        if (pending.empty()) return result;
        if (&progress.graph() != &_graph)
            throw std::invalid_argument("Incremental global_slack_online requires a progress view of its graph");
        if (now_ns < _now) throw std::logic_error("Incremental global_slack_online requires non-decreasing query times");
        _now = now_ns;
        synchronize(progress, now_ns);
        const long double now = now_ns;
        for (const auto& item : pending) {
            const auto& key = item.first;
            const auto c = _comm_index.at({key.dag_id, key.flow_id});
            const auto finish = _comms[c].finish;
            const auto& fct = _fcts[c];
            const auto& dag = _dags.at(key.dag_id);
            const bool completed = _flags[finish] & CONFIRMED;
            Estimate estimate;
            estimate.strategy = "global_slack_online";
            estimate.scope = completed ? "completed" : "global";
            estimate.frontier_events = dag.frontier;
            estimate.finish_at_frontier = _flags[finish] & FRONTIER;
            estimate.collective_id = fct.collective_id;
            estimate.comm_position = fct.comm_position;
            estimate.prediction_time_ns = now_ns;
            estimate.predicted_fct_ns = fct.fct_ns;
            estimate.fct_sample_count = fct.sample_count;
            estimate.nominal_fallback = fct.nominal_fallback;
            estimate.fct_horizon = fct.horizon == OnlineFctPredictor::Horizon::ShortTerm ? "short_term" : "long_term";
            // A closed event's tail is no longer maintained.
            if (!(_flags[finish] & CLOSED)) estimate.dynamic_tail_ns = _tail[finish];
            if (!completed) {
                const auto b = dag.b.rbegin(), a = dag.a.rbegin();
                const long double by_b = b->first, by_a = now + a->first;
                const auto end_node = by_b > by_a ? b->second : by_a > by_b ? a->second : std::max(b->second, a->second);
                setGlobalSlack(estimate, now_ns, std::max(_b[finish], now + _a[finish]), _nominal_tail[finish],
                    _tail[finish], std::max(by_b, by_a), _graph.eventOrder()[end_node].node_index);
            }
            result.emplace(key, std::move(estimate));
        }
        rankEstimates(result);
        return result;
    }

private:
    static long double neg() { return -std::numeric_limits<long double>::infinity(); }
    static long double canonical(long double b, long double a, long double now) { return b <= now + a ? neg() : b; }
    long double cost(const Arc& arc) const { return arc.comm == none ? arc.nominal_ns : _fcts[arc.comm].fct_ns; }
    DagState& dagState(Index i) const { return _dags.at(_graph.eventOrder()[i].dag_index); }

    // The full estimator's event rule, as (B, A): confirmed events keep their
    // time; frontier STARTs run now; others wait for inputs, FINISH >= now + 1.
    std::pair<long double, long double> forward(Index i, long double now) const {
        if (_flags[i] & CONFIRMED) return {_time[i], neg()};
        if ((_flags[i] & FRONTIER) && !(_flags[i] & FINISH)) return {neg(), 0};
        long double b = neg(), a = (_flags[i] & FINISH) ? 1 : 0;
        for (auto k = _in_offset[i]; k < _in_offset[i + 1]; ++k) {
            const auto c = cost(_in[k]);
            b = std::max(b, _b[_in[k].event] + c);
            a = std::max(a, _a[_in[k].event] + c);
        }
        return {canonical(b, a, now), a};
    }

    long double tail(Index i) const {
        long double value = 0;
        for (auto k = _out_offset[i]; k < _out_offset[i + 1]; ++k)
            value = std::max(value, cost(_out[k]) + _tail[_out[k].event]);
        return value;
    }

    void mark(Index comm) const {
        auto& flags = _flags[_comms[comm].start];
        if (flags & MARKED) return;
        flags |= MARKED;
        _marked.push_back(comm);
    }

    void confirm(Index i, uint64_t time) const {
        auto& dag = dagState(i);
        _flags[i] |= CONFIRMED;
        _time[i] = time;
        ++_confirmed;
        if (_flags[i] & FRONTIER) {
            _flags[i] &= ~FRONTIER;
            --dag.frontier;
        }
        _forward.push(i);
        for (auto k = _out_offset[i]; k < _out_offset[i + 1]; ++k) {
            const auto s = _out[k].event;
            if (--_unconfirmed_preds[s] == 0 && !(_flags[s] & CONFIRMED)) {
                _flags[s] |= FRONTIER;
                ++dag.frontier;
                _forward.push(s);
            }
        }
        if (_unclosed_preds[i] == 0) {
            std::vector<Index> closing{i};
            while (!closing.empty()) {
                const auto v = closing.back();
                closing.pop_back();
                _flags[v] |= CLOSED;
                for (auto k = _out_offset[v]; k < _out_offset[v + 1]; ++k) {
                    const auto s = _out[k].event;
                    if (--_unclosed_preds[s] == 0 && (_flags[s] & CONFIRMED)) closing.push_back(s);
                }
            }
        }
        // SEND START switches this COMM to the short-term window.
        if (_comm_at_start[i] != none) mark(_comm_at_start[i]);
    }

    void synchronize(const GraExecutionProgress& progress, uint64_t now_ns) const {
        const auto& log = progress.confirmationLog();
        auto& cursor = _cursors[progress.serial()];
        for (; cursor < log.size(); ++cursor) {
            const auto i = static_cast<Index>(log[cursor]);
            const auto time = *progress.indexedTime(i);
            if (!(_flags[i] & CONFIRMED)) confirm(i, time);
            else if (_time[i] != time) throw std::logic_error("GRA progress views disagree on an event time");
        }
        if (_confirmed != progress.confirmedEvents().size())
            throw std::logic_error("Incremental global_slack_online requires identical GRA progress views");

        const auto& observations = _predictor->observationLog();
        for (; _observed < observations.size(); ++_observed)
            for (const auto flow : _predictor->windowFlows(observations[_observed])) mark(_flow_comm[flow]);
        const auto& fallbacks = _predictor->fallbackLog();
        const std::set<size_t> changed(fallbacks.begin() + _fallbacks_seen, fallbacks.end());
        for (const auto size_class : changed)
            _predictor->forEachUnsampled(size_class, [&](size_t flow) { mark(_flow_comm[flow]); });
        _fallbacks_seen = fallbacks.size();
        if (_predictor->latestVisibleNs() > now_ns)
            throw std::logic_error("Incremental global_slack_online cannot query before a recorded completion");

        for (const auto c : _marked) {
            const auto& comm = _comms[c];
            _flags[comm.start] &= ~MARKED;
            const auto horizon = (_flags[comm.start] & CONFIRMED) ? OnlineFctPredictor::Horizon::ShortTerm
                                                                   : OnlineFctPredictor::Horizon::LongTerm;
            auto prediction = _predictor->predictIndexed(comm.predictor_index, now_ns, horizon);
            if (prediction.fct_ns != _fcts[c].fct_ns) {
                _forward.push(comm.finish);
                if (!(_flags[comm.start] & CLOSED)) _backward.push(comm.start);
            }
            _fcts[c] = std::move(prediction);
        }
        _marked.clear();

        const long double now = now_ns;
        _forward.drainAscending([&](Index i) {
            const auto [b, a] = forward(i, now);
            if (a == _a[i] && b == canonical(_b[i], _a[i], now)) return; // same function on t >= now
            if (_flags[i] & TERMINAL) {
                auto& dag = dagState(i);
                dag.b.erase(dag.b.find({_b[i], i}));
                dag.a.erase(dag.a.find({_a[i], i}));
                dag.b.emplace(b, i);
                dag.a.emplace(a, i);
            }
            _b[i] = b;
            _a[i] = a;
            for (auto k = _out_offset[i]; k < _out_offset[i + 1]; ++k) _forward.push(_out[k].event);
        });
        _backward.drainDescending([&](Index i) {
            const auto value = tail(i);
            if (value == _tail[i]) return;
            _tail[i] = value;
            for (auto k = _in_offset[i]; k < _in_offset[i + 1]; ++k)
                if (!(_flags[_in[k].event] & CLOSED)) _backward.push(_in[k].event);
        });
    }

    const G& _graph;
    std::shared_ptr<const OnlineFctPredictor> _predictor;
    std::vector<Comm> _comms;
    std::map<Flow, Index> _comm_index;
    std::vector<Index> _comm_at_start, _flow_comm;
    std::vector<size_t> _in_offset, _out_offset;
    std::vector<Arc> _in, _out;
    std::vector<long double> _nominal_tail;
    mutable std::map<uint64_t, DagState> _dags;
    mutable std::vector<uint8_t> _flags;
    mutable std::vector<uint64_t> _time;
    mutable std::vector<long double> _b, _a, _tail;
    mutable std::vector<uint32_t> _unconfirmed_preds, _unclosed_preds;
    mutable std::vector<OnlineFctPredictor::Prediction> _fcts;
    mutable std::vector<Index> _marked;
    mutable DirtySet _forward, _backward;
    mutable std::map<uint64_t, size_t> _cursors; // progress view serial -> applied log length
    mutable size_t _confirmed = 0, _observed = 0, _fallbacks_seen = 0;
    mutable uint64_t _now = 0;
};
}

std::unique_ptr<RoutingPriorityStrategy> makeRoutingPriorityStrategy(const std::string& strategy, const G& graph,
    std::shared_ptr<const OnlineFctPredictor> predictor, bool incremental) {
    if (incremental && strategy != "global_slack_online")
        throw std::invalid_argument("Incremental estimation supports only global_slack_online");
    if (incremental) return std::make_unique<IncrementalOnlineGlobalSlackPriority>(graph,
        predictor ? std::move(predictor) : std::make_shared<OnlineFctPredictor>(graph));
    if (strategy == "global_slack") return std::make_unique<GlobalSlackPriority>(graph);
    if (strategy == "global_slack_online") return std::make_unique<OnlineGlobalSlackPriority>(graph,
        predictor ? std::move(predictor) : std::make_shared<OnlineFctPredictor>(graph));
    if (strategy == "join_slack") return std::make_unique<JoinSlackPriority>(graph);
    if (strategy == "dag_downstream") return std::make_unique<DownstreamPriority>(graph);
    throw std::invalid_argument("Unsupported routing priority '" + strategy + "'");
}
