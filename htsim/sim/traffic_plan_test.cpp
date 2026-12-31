#ifdef NDEBUG
#undef NDEBUG
#endif

#include <algorithm>
#include <cassert>
#include <cmath>
#include <iostream>
#include <stdexcept>

#include "traffic_plan.h"

namespace {
bool near(double a, double b) { return std::fabs(a - b) < 1e-9; }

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
    // However long the detour is.
    assert(near(planTraffic({{10, {{0}, {1, 2, 3}}}}, 4)[0][0], 0.5));
    // The second link of the detour is busy with a demand that has no other way: stay on the minimal one.
    shares = planTraffic({{5, {{0}, {1, 2}}}, {5, {{2}}}}, 3);
    assert(near(shares[0][0], 1) && near(shares[1][0], 1));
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
    // Behind a link that nothing can relieve, or beside a busier one, the other links are levelled all the same.
    assert(near(planTraffic({{1, {{0, 1}, {0, 2, 3}}}}, 4)[0][0], 0.5));
    assert(near(planTraffic({{4, {{0}, {1, 2}}}, {10, {{3}}}}, 4)[0][0], 0.5));
    // Three levels: 9 without a choice, then 4 + 2 over two links, then 1 over two others.
    shares = planTraffic({{9, {{0}}}, {4, {{1}, {2}}}, {2, {{2}}}, {1, {{3}, {4}}}}, 5);
    assert(near(shares[1][0], 0.75) && near(shares[3][0], 0.5));
    // Two demands over the same two ways: each spreads, although one way for each would load the links equally.
    shares = planTraffic({{10, {{0}, {1}}}, {10, {{0}, {1}}}}, 2);
    assert(near(shares[0][0], 0.5) && near(shares[1][0], 0.5));
    // Links 2 and 3 carry the detours of both. One whole detour each would load all links the same and leave every busiest
    // link of a demand as it is, but both demands would lose a way for nothing.
    shares = planTraffic({{10, {{0}, {1, 2}, {1, 3}}}, {10, {{4}, {5, 2}, {5, 3}}}}, 6);
    for (const auto& s : shares) assert(near(s[0], 0.5) && near(s[1], 0.25) && near(s[2], 0.25));
    // Only the total decides where it must: the small demand cannot use link 0 without making it busier than link 1.
    shares = planTraffic({{6, {{0}}}, {4, {{0}, {1}}}}, 2);
    assert(near(shares[1][0], 0));
    // Every pair of six switches, all ways over one other switch, sizes without a pattern: no plan can do better than
    // the traffic that leaves or enters a switch spread over its links, and no share is negative.
    std::vector<TrafficDemand> mesh;
    const auto link = [](size_t a, size_t b) { return a * 6 + b; };
    for (size_t a = 0; a < 6; ++a)
        for (size_t b = 0; b < 6; ++b) {
            if (a == b) continue;
            mesh.push_back({1.0 + (a * 7 + b * 11) % 13, {{link(a, b)}}});
            for (size_t c = 0; c < 6; ++c) if (c != a && c != b) mesh.back().ways.push_back({link(a, c), link(c, b)});
        }
    shares = planTraffic(mesh, 36);
    std::vector<double> load(36), out(6), in(6);
    for (size_t i = 0; i < mesh.size(); ++i) {
        double sum = 0;
        for (size_t w = 0; w < mesh[i].ways.size(); ++w) {
            assert(shares[i][w] >= 0);
            sum += shares[i][w];
            for (const auto l : mesh[i].ways[w]) load[l] += shares[i][w] * mesh[i].bytes;
        }
        assert(near(sum, 1));
        out[mesh[i].ways[0][0] / 6] += mesh[i].bytes / 5;
        in[mesh[i].ways[0][0] % 6] += mesh[i].bytes / 5;
    }
    // The plan is a property of the traffic, not of the order in which it is listed.
    std::vector<TrafficDemand> turned(mesh.rbegin(), mesh.rend());
    for (auto& demand : turned) {
        std::reverse(demand.ways.begin(), demand.ways.end());
        for (auto& way : demand.ways) for (auto& l : way) l = 35 - l;
    }
    const auto same = planTraffic(turned, 36);
    for (size_t i = 0; i < mesh.size(); ++i)
        for (size_t w = 0; w < mesh[i].ways.size(); ++w)
            assert(std::fabs(shares[i][w] - same[mesh.size() - 1 - i][mesh[i].ways.size() - 1 - w]) < 1e-6);
    const double lowest = std::max(*std::max_element(out.begin(), out.end()), *std::max_element(in.begin(), in.end()));
    const double reached = *std::max_element(load.begin(), load.end());
    assert(reached >= lowest - 1e-9);
    std::cout << "six switches: busiest link " << reached << ", not possible below " << lowest << "\n";
    assert(rejects([] { planTraffic({{1, {}}}, 1); }));
    assert(rejects([] { planTraffic({{0, {{0}}}}, 1); }));
    assert(rejects([] { planTraffic({{1, {{1}}}}, 1); }));
    std::cout << "traffic plan tests passed\n";
}
