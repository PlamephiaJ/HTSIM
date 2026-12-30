#ifndef TRAFFIC_PLAN_H
#define TRAFFIC_PLAN_H

#include <cstddef>
#include <vector>

// What one switch sends to another over a whole workload, and the links of every way it can take.
struct TrafficDemand {
    double bytes;
    std::vector<std::vector<size_t>> ways; // link numbers; the first way is the minimal one
};

// The share of every demand on each of its ways that keeps the busiest link of the network as idle as possible and
// then uses few links. Deterministic, so every group gets the same plan from the same workload without
// exchanging anything. Reads no queue.
std::vector<std::vector<double>> planTraffic(const std::vector<TrafficDemand>& demands, size_t links);

#endif
