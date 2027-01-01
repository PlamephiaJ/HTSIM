#ifdef NDEBUG
#undef NDEBUG
#endif

#include <cassert>
#include <cmath>
#include <iostream>
#include <random>
#include <set>
#include <stdexcept>

#include "traffic_plan.h"
#include "traffic_planner.h"

namespace {
using G = GraStaticGraph;
using Scope = TrafficPlanner::Scope;
constexpr uint64_t bps = 200000000000ULL;

template<class Fn> bool rejects(Fn fn) {
    try { fn(); } catch (const std::invalid_argument&) { return true; }
    return false;
}

// collective: one of one iteration. The same collective of all iterations has one collective_id.
G::Node flow(uint64_t id, uint64_t bytes, std::vector<size_t> next, uint64_t collective, uint32_t src, uint32_t dst) {
    return {G::Type::COMM, id, bytes, std::move(next), 100 * src + dst, {}, src, dst, collective};
}
G::Node compute(std::vector<size_t> next) { return {G::Type::COMP, 0, 5, std::move(next)}; }

// Every NIC has a switch of its own. From 0 to 1 through link P or link Q, from 2 to 3 and from 6 to 7 through Q
// only, from 4 to 5 through P or Q as well.
const int P = 0, Q = 0;
TrafficPlanner::Ways ways(const TrafficPlanner::Pair& pair) {
    return pair.first == 2 || pair.first == 6 ? TrafficPlanner::Ways{{&Q}} : TrafficPlanner::Ways{{&P}, {&Q}};
}
struct Planner : TrafficPlanner {
    Planner(std::vector<G::Node> nodes, Scope scope, simtime_picosec delay = 0)
        : TrafficPlanner(G::build({{0, std::move(nodes)}}, bps), [](uint32_t nic) { return nic; }, ways, scope, delay,
                         EventList::getTheEventList()) {}
    double onP(uint32_t src, uint64_t id = 0) { // the part of a flow that goes through P
        const G::FlowKey key{0, id};
        return (*shares({src, src + 1}, &key))->at(0);
    }
};
bool near(double a, double b) { return std::fabs(a - b) < 1e-9; }

// Flows on a path of the graph, brute force.
void checkGraph() {
    std::mt19937 random(7);
    for (int round = 0; round < 300; ++round) {
        const size_t count = 2 + random() % 12;
        std::vector<G::Node> nodes;
        for (size_t v = 0; v < count; ++v) { // every flow is a collective; four kinds
            std::vector<size_t> next;
            for (size_t u = v + 1; u < count; ++u) if (random() % 4 == 0) next.push_back(u);
            if (random() % 4 == 0) nodes.push_back(compute(next));
            else nodes.push_back(flow(v, 100, next, v, 2 * (random() % 4), 1));
        }
        const auto graph = G::build({{0, nodes}}, bps);
        const auto kinds = G::kinds(graph->dags().at(0));
        const auto stretches = graph->stretches(kinds);
        std::vector<std::vector<bool>> path(count, std::vector<bool>(count));
        for (size_t v = count; v--;)
            for (const auto u : nodes[v].successors) {
                path[v][u] = true;
                for (size_t t = 0; t < count; ++t) if (path[u][t]) path[v][t] = true;
            }
        const auto sends = [&](size_t v) { return nodes[v].type == G::Type::COMM; };
        // The number of a stretch within its kind: how often another kind comes in between on the way there.
        std::vector<size_t> number(count);
        for (size_t v = 0; v < count; ++v)
            for (size_t u = 0; u < v; ++u) {
                if (!sends(v) || !sends(u) || kinds[u] != kinds[v] || !path[u][v]) continue;
                bool between = false;
                for (size_t t = u; t < v; ++t) between = between || (sends(t) && kinds[t] != kinds[v] && path[u][t] && path[t][v]);
                number[v] = std::max(number[v], number[u] + between);
            }
        size_t last = 0;
        for (size_t v = 0; v < count; ++v) {
            assert((stretches[v] == G::none) == !sends(v) && (kinds[v] == G::none) == !sends(v));
            if (sends(v)) last = std::max(last, stretches[v] + 1);
            for (size_t u = 0; u < v; ++u)
                if (sends(u) && sends(v)) {
                    assert((kinds[u] == kinds[v]) == (nodes[u].src_nic == nodes[v].src_nic));
                    assert((stretches[u] == stretches[v]) == (kinds[u] == kinds[v] && number[u] == number[v]));
                }
        }
        const auto together = graph->together(stretches);
        for (size_t s = 0; s < last; ++s)
            for (size_t t = 0; t < last; ++t) {
                bool before = true, after = true;
                for (size_t u = 0; u < count; ++u)
                    for (size_t v = 0; v < count; ++v)
                        if (stretches[u] == s && stretches[v] == t) {
                            before = before && path[u][v];
                            after = after && path[v][u];
                        }
                assert(together[s][t] == (s == t || (!before && !after)));
            }
    }
    // A collective is never cut: flow 2 waits for another kind, flow 1 of the same collective does not.
    // Whichever of the two is reached first.
    const auto graph = G::build({{0, {flow(0, 1, {4, 3}, 0, 0, 1), flow(1, 1, {}, 1, 0, 1), flow(2, 1, {}, 1, 0, 1), flow(3, 1, {2}, 2, 2, 3),
                                      compute({5}), compute({6}), compute({1})}}}, bps);
    const auto stretches = graph->stretches(G::kinds(graph->dags().at(0)));
    assert(stretches[0] != stretches[1] && stretches[1] == stretches[2] && stretches[3] != stretches[1]);
    // Two iterations of the same two collectives: every one is a stretch of its own.
    const auto twice = G::build({{0, {flow(0, 1, {1}, 0, 0, 1), flow(1, 1, {2}, 1, 2, 3), flow(2, 1, {3}, 2, 0, 1), flow(3, 1, {}, 3, 2, 3)}}}, bps);
    const auto four = twice->stretches(G::kinds(twice->dags().at(0)));
    assert(std::set<size_t>(four.begin(), four.end()).size() == 4);
    // More last flows than one visit of the graph can follow, each with a computation of its own; one of them, in turn,
    // does not release flow 1200.
    std::vector<G::Node> all;
    for (size_t i = 0; i < 1200; ++i) all.push_back(flow(i, 1, {1200, 1201 + i}, 0, 0, 1));
    all.push_back(flow(1200, 1, {}, 1, 2, 3));
    for (size_t i = 0; i < 1200; ++i) all.push_back(compute({}));
    for (const size_t open : {0, 511, 512, 1199}) {
        auto many = all;
        many[open].successors = {1201 + open};
        const auto one = G::build({{0, many}}, bps);
        assert(one->together(one->stretches(G::kinds(one->dags().at(0))))[0][1]);
    }
    const auto one = G::build({{0, all}}, bps);
    assert(!one->together(one->stretches(G::kinds(one->dags().at(0))))[0][1]);
    // More stretches than one visit can follow: a chain of 1100, all apart from each other but the last two.
    std::vector<G::Node> chain;
    for (size_t i = 0; i < 1100; ++i) chain.push_back(flow(i, 1, i < 1097 ? std::vector<size_t>{i + 1} : i == 1097 ? std::vector<size_t>{1098, 1099} : std::vector<size_t>{}, i, i < 1099 ? 2 * (i % 2) : 4, 1));
    const auto long_chain = G::build({{0, chain}}, bps);
    const auto apart = long_chain->together(long_chain->stretches(G::kinds(long_chain->dags().at(0))));
    assert(apart.size() == 1100);
    for (size_t s = 0; s < 1100; ++s) for (size_t t = 0; t < 1100; ++t) assert(apart[s][t] == (s == t || (s >= 1098 && t >= 1098)));
    auto unnamed = graph->dags().at(0);
    unnamed.nodes[0].collective_id.reset();
    assert(rejects([&] { G::kinds(unnamed); }));
    unnamed = graph->dags().at(0);
    unnamed.nodes[0].collective_instance_id.reset();
    const auto no_instance = G::build({unnamed}, bps);
    assert(rejects([&] { no_instance->stretches(G::kinds(unnamed)); }));
    assert(rejects([&] { graph->stretches({0}); }) && rejects([&] { graph->together({0}); }));
}
} // namespace

int main() {
    checkGraph();

    // X sends from 0 to 1, then Y from 2 to 3. A plan for the job keeps X off Q, which Y needs, although Y never competes
    // with X. A plan for what is being sent uses both links for X.
    const std::vector<G::Node> in_turn{flow(0, 1000, {1}, 0, 0, 1), flow(1, 1000, {}, 1, 2, 3)};
    Planner job(in_turn, Scope::JOB), sending(in_turn, Scope::SENDING), phase(in_turn, Scope::PHASE);
    assert(near(job.onP(0), 1) && near(job.onP(2, 1), 1) && !job.shares({1, 0}));
    assert(sending.onP(0) == job.onP(0) && !sending.plansMade()); // nothing is being sent yet
    sending.started({0, 0});
    assert(near(sending.onP(0), 0.5) && near(sending.onP(2, 1), 1) && sending.plansMade() == 1);
    sending.ended({0, 0});
    sending.started({0, 1});
    assert(near(sending.onP(2, 1), 1) && sending.plansMade() == 2); // one plan for both changes
    assert(near(phase.onP(0), 0.5) && near(phase.onP(2, 1), 1));    // the graph alone tells the same here
    // Without the dependency they may meet. The graph cannot exclude it, and only progress knows that they do not.
    const std::vector<G::Node> free{flow(0, 1000, {}, 0, 0, 1), flow(1, 1000, {}, 1, 2, 3)};
    Planner free_job(free, Scope::JOB), free_sending(free, Scope::SENDING), free_phase(free, Scope::PHASE);
    assert(near(free_job.onP(0), 1) && free_phase.onP(0) == free_job.onP(0));
    free_sending.started({0, 0});
    assert(near(free_sending.onP(0), 0.5));
    free_sending.started({0, 1});
    assert(free_sending.onP(0) == free_job.onP(0)); // all of the job is being sent: the same plan
    free_sending.ended({0, 1});
    assert(near(free_sending.onP(0), 0.5));

    // 4000 bytes in four rounds of one kind count like 4000 bytes at once, and rounds do not start new plans.
    const std::vector<G::Node> at_once{flow(0, 3000, {}, 0, 2, 3), flow(1, 4000, {}, 1, 0, 1)};
    std::vector<G::Node> rounds{flow(0, 3000, {}, 0, 2, 3)};
    for (uint64_t i = 1; i <= 4; ++i) {
        rounds.push_back(flow(i, 1000, i < 4 ? std::vector<size_t>{2 * i} : std::vector<size_t>{}, i, 0, 1));
        if (i < 4) rounds.push_back(compute({2 * i + 1}));
    }
    Planner whole(at_once, Scope::SENDING), parts(rounds, Scope::SENDING);
    for (auto* planner : {&whole, &parts}) { planner->started({0, 0}); planner->started({0, 1}); }
    assert(near(whole.onP(0), 0.875) && parts.onP(0) == whole.onP(0)); // 3500 on each link
    parts.ended({0, 1});
    parts.started({0, 2});
    assert(parts.onP(0) == whole.onP(0) && parts.plansMade() == 1);
    parts.ended({0, 0}); // now the plan counts what is left
    assert(near(parts.onP(0), 0.5) && parts.plansMade() == 2);

    // What is left decides: 4 to 5 begins when Y has 1000 of its 3000 bytes left.
    const std::vector<G::Node> later{flow(0, 2000, {}, 0, 2, 3), flow(1, 1000, {}, 0, 2, 3), flow(2, 3000, {}, 1, 4, 5)};
    Planner left(later, Scope::SENDING), left_job(later, Scope::JOB);
    left.started({0, 0});
    left.started({0, 1});
    left.ended({0, 0});
    left.started({0, 2});
    assert(near(left.onP(4), 2.0 / 3) && near(left_job.onP(4), 1));

    // With a delay packets follow the last plan until the next one is ready; what changes meanwhile is planned after it.
    auto& events = EventList::getTheEventList();
    events.setEndtime(1000000);
    Planner slow(in_turn, Scope::SENDING, 1000);
    slow.started({0, 0});
    assert(near(slow.onP(0), 1) && slow.plansMade() == 1); // the plan of the job
    slow.ended({0, 0});
    slow.started({0, 1});
    assert(slow.plansMade() == 1 && events.doNextEvent());
    assert(events.now() == 1000 && near(slow.onP(0), 0.5) && slow.plansMade() == 2);
    assert(events.doNextEvent() && events.now() == 2000 && near(slow.onP(0), 1) && near(slow.onP(2, 1), 1));
    assert(!events.doNextEvent() && slow.plansMade() == 2); // nothing more to do

    // X begins alone, Y while its plan is being made, on the link where that plan sends half of X. Z comes after both,
    // and is why the plan of the job keeps X off that link. The late plan would be worse than the one of the job if Y is
    // large; if Y is one byte, it is still much better.
    for (const uint64_t y : {800, 1}) {
        const auto begin = events.now();
        const std::vector<G::Node> xyz{flow(0, 1000, {2}, 0, 0, 1), flow(1, y, {2}, 1, 2, 3), flow(2, 1000, {}, 2, 6, 7)};
        Planner late(xyz, Scope::SENDING, 1000);
        late.started({0, 0});
        late.started({0, 1});
        assert(near(late.onP(0), 1) && events.doNextEvent() && events.now() == begin + 1000);
        assert(late.onP(0) == (y == 1 ? 0.5 : 1) && near(late.onP(2, 1), 1) && late.plansMade() == 2);
        assert(events.doNextEvent() && events.now() == begin + 2000 && near(late.onP(0), (1000.0 + y) / 2000));
        late.ended({0, 1}); // too much for X now, but not more than the plan of the job
        assert(near(late.onP(0), (1000.0 + y) / 2000) && events.doNextEvent() && near(late.onP(0), 0.5));
        assert(!events.doNextEvent());
    }

    // Traffic within a switch needs no plan.
    std::vector<G::Node> inside{flow(0, 1000, {}, 0, 0, 0), flow(1, 1000, {}, 1, 0, 1)};
    Planner some(inside, Scope::SENDING);
    some.started({0, 0});
    some.ended({0, 0});
    assert(near(some.onP(0, 1), 0.5) && !some.plansMade());
    std::cout << "traffic planner tests passed\n";
}
