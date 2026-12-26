#ifndef ONLINE_FCT_PREDICTOR_H
#define ONLINE_FCT_PREDICTOR_H

#include <deque>
#include "gra_static_graph.h"

// One simulation's network completion history, shared by all its GRAs.
// Only the runtime writes observations; evaluating priorities is read-only.
class OnlineFctPredictor {
public:
    using Flow = GraStaticGraph::FlowKey;
    enum class Horizon { ShortTerm, LongTerm };
    struct Prediction {
        uint64_t collective_id;
        std::optional<uint64_t> comm_position;
        long double fct_ns;
        size_t sample_count; // visible samples for this horizon, even for an actual FCT
        bool nominal_fallback;
        Horizon horizon;
    };
    // size_class_fallback: a flow whose window has no sample yet is predicted from recent completions of
    // the same nominal duration (payload size) in its DAG instead of that duration, which leaves out queueing.
    explicit OnlineFctPredictor(const GraStaticGraph& graph, bool size_class_fallback = false);
    // Times are HTSim picoseconds. The caller supplies its current event time;
    // incomplete/future flows are rejected. Duplicate completions return false.
    bool observeCompletion(Flow flow, uint64_t start_ps, uint64_t end_ps, uint64_t now_ps);
    // Prefer this flow's visible network FCT, then the selected mean, then
    // nominal duration. Legacy flows share history without a position.
    Prediction predict(Flow flow, uint64_t now_ns, Horizon horizon = Horizon::ShortTerm) const;
    size_t flowIndex(Flow flow) const { return _flows.at(flow); }
    Prediction predictIndexed(size_t index, uint64_t now_ns, Horizon horizon) const;
    struct ComponentHistory { uint64_t revision = 0, latest_visible_ns = 0; };
    const ComponentHistory& componentHistory(size_t component) const { return _components[component]; }
    const GraStaticGraph& graph() const { return _graph; }
    size_t flowCount() const { return _flow_info.size(); }
    // Flow indices in the order their completions were accepted.
    const std::vector<size_t>& observationLog() const { return _observations; }
    // Every flow whose prediction reads the same history window, including itself.
    const std::vector<size_t>& windowFlows(size_t index) const { return _history[_flow_info[index].window].flows; }
    uint64_t latestVisibleNs() const { return _latest_visible_ns; }
    // Size classes in the order their fallback changed. Each change affects the class's flows without samples.
    const std::vector<size_t>& fallbackLog() const { return _fallback_changes; }
    template <class F> void forEachUnsampled(size_t size_class, F visit) const {
        for (const auto index : _classes[size_class].flows)
            if (!_history[_flow_info[index].window].lifetime.count) visit(index);
    }

private:
    using WindowKey = std::tuple<uint64_t, uint64_t, std::optional<uint64_t>>; // DAG, collective, position
    struct FlowInfo { size_t window; uint64_t nominal_ns; size_t size_class = 0; };
    struct Sample { uint64_t visible_ns; long double fct_ns; };
    struct Totals {
        long double sum_ns = 0;
        size_t count = 0;
        void add(long double fct_ns) { sum_ns += fct_ns; ++count; }
    };
    struct History {
        explicit History(WindowKey id) : key(std::move(id)) {}
        WindowKey key;
        std::deque<Sample> recent;
        Totals lifetime;
        uint64_t latest_visible_ns = 0;
        std::vector<size_t> flows, components;
    };
    // The fallback is the mean of the last class_window completions. It moves only when that mean differs from
    // it by more than class_step, because every move makes the estimator revisit all unsampled flows.
    struct SizeClass {
        std::deque<long double> recent;
        long double sum_ns = 0;
        std::optional<long double> fallback_ns;
        std::vector<size_t> flows;
    };
    void observeClass(size_t size_class, const Sample& sample);
    static constexpr size_t window_size = 8;
    static constexpr size_t class_window = 256;
    static constexpr long double class_step = 1.25L;
    const GraStaticGraph& _graph;
    std::map<Flow, size_t> _flows;
    std::vector<FlowInfo> _flow_info;
    std::vector<History> _history;
    std::vector<ComponentHistory> _components;
    // Retain actual FCT independently of window eviction; also deduplicates
    // network completions while GOAL FINISH may still be unconfirmed.
    std::vector<std::optional<Sample>> _completed;
    std::vector<size_t> _observations;
    uint64_t _latest_visible_ns = 0;
    std::vector<SizeClass> _classes; // empty without size_class_fallback
    std::vector<size_t> _fallback_changes;
};

#endif
