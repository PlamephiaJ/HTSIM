#ifdef NDEBUG
#undef NDEBUG
#endif

#include <cassert>
#include <cmath>
#include <iostream>
#include <stdexcept>

#include "measured_work.h"

namespace {
using G = GraStaticGraph;
constexpr uint64_t bps = 200000000000ULL, us = 1000000; // a flow of 25000 bytes takes 1 us; times in ps

template<class Fn> bool rejects(Fn fn) {
    try { fn(); } catch (const std::invalid_argument&) { return true; }
    return false;
}

// Two chains of four flows, 0 > 1 (flows 0-3) and 2 > 3 (flows 10-13). Flow 2 belongs to another collective than
// flows 0 and 1 but connects the same NICs, so it is of the same kind.
std::shared_ptr<const G> chains() {
    G::Dag dag{0, {}};
    for (const uint64_t chain : {0, 1})
        for (uint64_t i = 0; i < 4; ++i)
            dag.nodes.push_back({G::Type::COMM, 10 * chain + i, 25000, i < 3 ? std::vector<size_t>{4 * chain + i + 1} :
                std::vector<size_t>{}, chain ? 5 : i == 2 ? 7 : 1, {}, uint32_t(2 * chain), uint32_t(2 * chain + 1)});
    return G::build({dag}, bps, G::Work::NIC);
}
} // namespace

int main() {
    const auto graph = chains();
    const auto same_as_graph = [&](const MeasuredWork& work) {
        for (const uint64_t flow : {0, 1, 2, 3, 10, 11, 12, 13})
            if (work.workAfter({0, flow}) != graph->workAfter({0, flow}, 25000)) return false;
        return true;
    };
    assert(graph->workAfter({0, 0}, 25000) == 3000 && graph->workAfter({0, 13}, 25000) == 0);
    // Nominal durations give the work of build(); a slow chain has more work left, the other one does not.
    for (const auto& [flow, work] : graph->nicWork(std::vector<double>(8, 1))) assert(work == graph->workAfter(flow, 25000));
    const auto slow = graph->nicWork({1, 1, 1, 1, 2, 2, 2, 2});
    assert(slow.at({0, 0}) == 3000 && slow.at({0, 10}) == 6000 && slow.at({0, 12}) == 2000);
    assert(rejects([&] { graph->nicWork({1}); }));

    // Levels are the work in ns, in a long graph a coarser step that keeps the order.
    G::Dag slow_end{0, {{G::Type::COMM, 0, 25000, {1}, 0, {}, 0, 1}, {G::Type::COMM, 1, 25000, {2}, 0, {}, 0, 1},
                        {G::Type::COMP, 0, 5000000000, {}}}};
    MeasuredWork longer(G::build({slow_end}, bps, G::Work::NIC), bps, 0.4), shorter(graph, bps, 0.4);
    assert(shorter.level({0, 0}) == 3000 && longer.level({0, 0}) > longer.level({0, 1}) && longer.level({0, 0}) >> 24 == 0);

    // Everything twice as slow as in the graph: nothing to correct.
    MeasuredWork alike(graph, bps, 0.4);
    assert(alike.kindOf({0, 0}) == alike.kindOf({0, 2}) && alike.kindOf({0, 0}) != alike.kindOf({0, 10}));
    for (uint64_t i = 0; i < 4; ++i)
        for (const uint64_t chain : {0, 10}) assert(!alike.completed({0, chain + i}, 2 * i * us, 2 * (i + 1) * us));
    assert(alike.version() == 0 && same_as_graph(alike));

    MeasuredWork work(graph, bps, 0.4);
    assert(!work.completed({0, 0}, 0, us));                      // 1.0; the other kind has not been seen
    assert(!work.completed({0, 10}, 0, us + us * 3 / 10));       // 1.3: too little evidence
    assert(same_as_graph(work));
    assert(work.completed({0, 11}, us + us * 3 / 10, 4 * us));   // 4 us for two flows: 2.0
    assert(work.version() == 1 && work.workAfter({0, 1}) == 2000 && work.workAfter({0, 11}) == 4000);
    assert(work.slowdowns()[work.kindOf({0, 10})] == 2 && work.slowdowns()[work.kindOf({0, 0})] == 1);
    assert(!work.completed({0, 12}, 4 * us, 6 * us) && work.version() == 1); // 2.0 again: the scores stay
    assert(work.completed({0, 1}, us, 4 * us) && work.version() == 2 && same_as_graph(work)); // both 2.0

    // Two flows that share a NIC in turn took 2 us together, not 4.
    MeasuredWork turns(graph, bps, 0.4);
    assert(!turns.completed({0, 0}, 0, 2 * us - 1000) && !turns.completed({0, 1}, 1000, 2 * us));
    assert(!turns.completed({0, 10}, 2 * us, 3 * us) && turns.version() == 0);

    // Of three kinds, one 1.3 and one twice as slow as the fastest: the last one differs enough for an update, and then
    // every kind counts with what was measured.
    G::Dag three{0, {}};
    for (uint32_t kind = 0; kind < 3; ++kind)
        three.nodes.push_back({G::Type::COMM, kind, 25000, {}, kind, {}, 2 * kind, 2 * kind + 1});
    MeasuredWork levels(G::build({three}, bps, G::Work::NIC), bps, 0.4);
    assert(!levels.completed({0, 0}, 0, us) && !levels.completed({0, 1}, 0, us + us * 3 / 10) && levels.completed({0, 2}, 0, 2 * us));
    assert(levels.slowdowns()[0] == 1 && levels.slowdowns()[2] == 2 && std::fabs(levels.slowdowns()[1] - 1.3) < 1e-9);
    // Kinds that are nearly equal stay nearly equal: 1.39 and 1.41 times the fastest.
    MeasuredWork close(G::build({three}, bps, G::Work::NIC), bps, 0.4);
    assert(!close.completed({0, 0}, 0, us) && !close.completed({0, 1}, 0, us * 139 / 100) && close.completed({0, 2}, 0, us * 141 / 100));
    assert(close.slowdowns()[2] / close.slowdowns()[1] < 1.02);

    assert(rejects([&] { MeasuredWork(graph, bps, 0); }));
    auto unnamed = graph->dags().at(0);
    unnamed.nodes[0].collective_id.reset();
    assert(rejects([&] { MeasuredWork(G::build({unnamed}, bps, G::Work::NIC), bps, 0.4); }));
    std::cout << "Measured work tests passed\n";
}
