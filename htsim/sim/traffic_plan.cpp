#include "traffic_plan.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <stdexcept>

// Method of successive averages: each round sends a shrinking part of every demand to the way that is cheapest at the
// loads of the round before. The 7th power is the derivative of the sum of (load / highest load)^8, close to
// minimizing the highest load; 1% of a full link per link breaks ties towards short ways.
std::vector<std::vector<double>> planTraffic(const std::vector<TrafficDemand>& demands, size_t links) {
    std::vector<std::vector<double>> shares;
    for (const auto& demand : demands) {
        if (demand.ways.empty() || !(demand.bytes > 0)) throw std::invalid_argument("Traffic demand without bytes or ways");
        for (const auto& way : demand.ways)
            for (const auto link : way) if (link >= links) throw std::invalid_argument("Unknown link in a traffic demand");
        shares.emplace_back(demand.ways.size(), 0.0);
        shares.back()[0] = 1;
    }
    std::vector<double> load(links);
    for (int round = 1; round <= 300; ++round) {
        std::fill(load.begin(), load.end(), 0.0);
        double most = 0;
        for (size_t i = 0; i < demands.size(); ++i)
            for (size_t w = 0; w < shares[i].size(); ++w)
                for (const auto link : demands[i].ways[w])
                    most = std::max(most, load[link] += demands[i].bytes * shares[i][w]);
        for (size_t i = 0; i < demands.size(); ++i) {
            size_t best = 0;
            double least = std::numeric_limits<double>::infinity();
            for (size_t w = 0; w < shares[i].size(); ++w) {
                double cost = 0;
                for (const auto link : demands[i].ways[w]) cost += std::pow(load[link] / most, 7) + 0.01;
                if (cost < least) {
                    least = cost;
                    best = w;
                }
            }
            for (size_t w = 0; w < shares[i].size(); ++w)
                shares[i][w] += ((w == best) - shares[i][w]) / (round + 1);
        }
    }
    return shares;
}
