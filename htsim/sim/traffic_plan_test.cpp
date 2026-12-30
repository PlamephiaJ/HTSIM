#ifdef NDEBUG
#undef NDEBUG
#endif

#include <cassert>
#include <cmath>
#include <iostream>
#include <stdexcept>

#include "traffic_plan.h"

namespace {
// The small price of every link moves the optimum by up to 0.025 towards short ways.
bool near(double a, double b) { return std::fabs(a - b) < 0.03; }

template<class Fn> bool rejects(Fn fn) {
    try { fn(); } catch (const std::invalid_argument&) { return true; }
    return false;
}
} // namespace

int main() {
    assert(planTraffic({}, 0).empty());
    // Alone, a demand fills its two ways equally: the detour costs more links, but the busiest link is what counts.
    auto shares = planTraffic({{5, {{0}, {1, 2}}}}, 3);
    assert(near(shares[0][0], 0.5) && near(shares[0][0] + shares[0][1], 1));
    // The second link of the detour is busy with a demand that has no other way: stay on the minimal one.
    shares = planTraffic({{5, {{0}, {1, 2}}}, {5, {{2}}}}, 3);
    assert(near(shares[0][0], 1) && shares[1] == std::vector<double>{1});
    // Half as busy: x = the load of link 2 = 1/2 + (1 - x).
    assert(near(planTraffic({{4, {{0}, {1, 2}}}, {2, {{2}}}}, 3)[0][0], 0.75));
    // Three groups in a ring, links 0>1, 1>2, 2>0 and back. Each detour uses two links in the idle direction,
    // where two detours meet: x = 2 (1 - x).
    const std::vector<TrafficDemand> ring{{1, {{0}, {5, 4}}}, {1, {{1}, {3, 5}}}, {1, {{2}, {4, 3}}}};
    shares = planTraffic(ring, 6);
    for (const auto& s : shares) assert(near(s[0], 2.0 / 3));
    // Only the proportions count, and the same input gives the same plan.
    auto larger = ring;
    for (auto& demand : larger) demand.bytes *= 1048576;
    assert(planTraffic(larger, 6) == shares && planTraffic(ring, 6) == shares);
    // A shared first link makes the ways equally busy: more than half stays on the short one.
    assert(planTraffic({{1, {{0, 1}, {0, 2, 3}}}}, 4)[0][0] > 0.5);
    assert(rejects([] { planTraffic({{1, {}}}, 1); }));
    assert(rejects([] { planTraffic({{0, {{0}}}}, 1); }));
    assert(rejects([] { planTraffic({{1, {{1}}}}, 1); }));
    std::cout << "traffic plan tests passed\n";
}
