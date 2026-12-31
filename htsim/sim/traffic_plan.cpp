#include "traffic_plan.h"

#include <algorithm>
#include <cmath>
#include <numeric>
#include <set>
#include <stdexcept>

namespace {
constexpr double zero = 1e-9; // rounding errors only; all loads are scaled to at most 1

// A linear program with a feasible starting point: every row holds one basic variable, its value is in the last column.
struct Simplex {
    std::vector<std::vector<double>> rows;
    std::vector<size_t> basic;
    std::vector<bool> allowed; // variables that may leave 0
    std::vector<size_t> start; // the basic variables at the start

    // One more variable for every column of 0s; the last column stays the value.
    void widen(size_t columns) {
        for (auto& row : rows) row.insert(row.end() - 1, columns, 0.0);
        allowed.resize(allowed.size() + columns, true);
    }

    void pivot(size_t row, size_t column, std::vector<double>* cost = nullptr) {
        auto& p = rows[row];
        const double scale = p[column];
        for (auto& x : p) x /= scale;
        const auto clear = [&](std::vector<double>& other) {
            const double factor = other[column];
            if (factor != 0)
                for (size_t k = 0; k < p.size(); ++k) other[k] -= factor * p[k];
        };
        for (size_t r = 0; r < rows.size(); ++r) if (r != row) clear(rows[r]);
        if (cost) clear(*cost);
        basic[row] = column;
    }

    // Which of two rows reaches 0 first when this variable grows. Equal ones are told apart by the columns of the
    // variables that were basic at the start; this lexicographic rule keeps the search from running in circles.
    bool before(size_t a, size_t b, size_t column) const {
        const auto &x = rows[a], &y = rows[b];
        const auto difference = [&](size_t k) { return x[k] / x[column] - y[k] / y[column]; };
        if (const double d = difference(allowed.size()); std::fabs(d) > zero) return d < 0;
        for (const auto k : start) if (const double d = difference(k); std::fabs(d) > zero) return d < 0;
        return false;
    }

    // Afterwards only the variables that do not make this goal worse stay allowed, so that a second call chooses
    // among the best points of the first.
    std::vector<double> minimize(std::vector<double> cost) {
        for (size_t r = 0; r < rows.size(); ++r)
            if (const double factor = cost[basic[r]]; factor != 0)
                for (size_t k = 0; k < cost.size(); ++k) cost[k] -= factor * rows[r][k];
        while (true) {
            size_t column = allowed.size();
            for (size_t k = 0; k < allowed.size(); ++k)
                if (allowed[k] && cost[k] < -zero && (column == allowed.size() || cost[k] < cost[column])) column = k;
            if (column == allowed.size()) break;
            size_t row = rows.size();
            for (size_t r = 0; r < rows.size(); ++r)
                if (rows[r][column] > zero && (row == rows.size() || before(r, row, column))) row = r;
            if (row == rows.size()) throw std::logic_error("Traffic plan without a lower limit");
            pivot(row, column, &cost);
        }
        for (size_t k = 0; k < allowed.size(); ++k) if (cost[k] > zero) allowed[k] = false;
        return cost;
    }

    // Whether anything could still move without making a goal so far worse.
    bool open() const {
        auto movable = allowed;
        for (const auto k : basic) movable[k] = false;
        return std::find(movable.begin(), movable.end(), true) != movable.end();
    }

    // Lowers the largest of some loads, then the largest of those that can still get lower, and so on. Every load has a
    // row "load + its spare room = limit"; the start is a point where the largest one reaches the limit.
    void level(size_t limit, const std::vector<size_t>& spares) {
        start = basic;
        std::vector<double> goal(allowed.size() + 1);
        goal[limit] = 1;
        std::vector<bool> settled(spares.size());
        while (true) {
            const auto price = minimize(goal);
            bool left = false;
            for (size_t i = 0; i < spares.size(); ++i) {
                settled[i] = settled[i] || price[spares[i]] > zero;
                left = left || !settled[i];
            }
            if (!left || !open()) return;
            const size_t lower = allowed.size(); // how far all loads that are not settled get below this level
            widen(1);
            for (auto& row : rows)
                for (size_t i = 0; i < spares.size(); ++i) if (!settled[i]) row[lower] += row[spares[i]];
            goal.assign(lower + 2, 0.0);
            goal[lower] = -1;
        }
    }
};
} // namespace

// Linear programs, solved exactly, each among the best plans of the one before:
// 1. The lowest possible load of the busiest link, then of the busiest of the links that can still get lower, and so on.
//    Stopping after the busiest link would fill many others up to the same load.
// 2. Many plans give these loads. What every demand puts on every link by itself is levelled in the same way: first the
//    largest of these loads, then the next one, and so on. Looking only at the busiest link of a demand would leave the
//    rest of it open, and it would lose ways for no reason.
// Variables: the share of every way, the spare room of every link, the load of the busiest link, for every later level
// how far it lies below the one before; then the same for the links of every demand. Start: all on the first ways.
std::vector<std::vector<double>> planTraffic(const std::vector<TrafficDemand>& demands, size_t links) {
    size_t ways = 0;
    std::vector<size_t> first; // variable of the first way of a demand
    std::vector<double> load(links);
    for (const auto& demand : demands) {
        if (demand.ways.empty() || !(demand.bytes > 0)) throw std::invalid_argument("Traffic demand without bytes or ways");
        for (const auto& way : demand.ways)
            for (const auto link : way) if (link >= links) throw std::invalid_argument("Unknown link in a traffic demand");
        for (const auto link : demand.ways[0]) load[link] += demand.bytes;
        first.push_back(ways);
        ways += demand.ways.size();
    }
    std::vector<std::vector<double>> shares;
    if (demands.empty()) return shares;
    const size_t busiest = std::max_element(load.begin(), load.end()) - load.begin();
    const double most = links && load[busiest] > 0 ? load[busiest] : 1;

    const size_t top = ways + links;
    Simplex plan{std::vector<std::vector<double>>(links + demands.size(), std::vector<double>(top + 2)),
                 std::vector<size_t>(links + demands.size()), std::vector<bool>(top + 1, true), {}};
    for (size_t link = 0; link < links; ++link) { // load + spare room = load of the busiest link
        plan.rows[link][ways + link] = 1;
        plan.rows[link][top] = -1;
        plan.basic[link] = ways + link;
    }
    for (size_t i = 0; i < demands.size(); ++i) {
        auto& row = plan.rows[links + i]; // the shares of a demand add up to 1
        for (size_t w = 0; w < demands[i].ways.size(); ++w) {
            row[first[i] + w] = 1;
            for (const auto link : demands[i].ways[w]) plan.rows[link][first[i] + w] += demands[i].bytes / most;
        }
        row.back() = 1;
        plan.pivot(links + i, first[i]);
    }
    if (links) plan.pivot(busiest, top);
    std::vector<size_t> spares(links);
    std::iota(spares.begin(), spares.end(), ways);
    plan.level(top, spares);

    const size_t fixed = plan.rows.size(), limit = plan.allowed.size();
    std::vector<std::set<std::vector<size_t>>> alone(demands.size()); // the ways of a demand that share a link
    size_t count = 0;
    for (size_t i = 0; i < demands.size(); ++i) {
        for (const auto& way : demands[i].ways)
            for (const auto link : way) {
                std::vector<size_t> with;
                for (size_t w = 0; w < demands[i].ways.size(); ++w)
                    if (std::count(demands[i].ways[w].begin(), demands[i].ways[w].end(), link)) with.push_back(w);
                alone[i].insert(with);
            }
        count += alone[i].size();
    }
    if (count && plan.open()) {
        plan.widen(1 + count);
        spares.clear();
        for (size_t i = 0; i < demands.size(); ++i)
            for (const auto& with : alone[i]) { // load of the demand on such a link + spare room = limit
                spares.push_back(limit + 1 + spares.size());
                std::vector<double> sum(plan.allowed.size() + 1);
                for (const auto w : with) sum[first[i] + w] = demands[i].bytes / most;
                sum[limit] = -1;
                sum[spares.back()] = 1;
                for (size_t r = 0; r < fixed; ++r)
                    if (const double factor = sum[plan.basic[r]]; factor != 0)
                        for (size_t k = 0; k < sum.size(); ++k) sum[k] -= factor * plan.rows[r][k];
                plan.basic.push_back(spares.back());
                plan.rows.push_back(std::move(sum));
            }
        const auto fullest = std::min_element(plan.rows.begin() + fixed, plan.rows.end(),
            [](const auto& a, const auto& b) { return a.back() < b.back(); });
        plan.pivot(fullest - plan.rows.begin(), limit);
        plan.level(limit, spares);
    }

    std::vector<double> value(plan.allowed.size());
    for (size_t r = 0; r < plan.rows.size(); ++r) value[plan.basic[r]] = std::max(0.0, plan.rows[r].back());
    for (size_t i = 0; i < demands.size(); ++i)
        shares.emplace_back(value.begin() + first[i], value.begin() + first[i] + demands[i].ways.size());
    return shares;
}
