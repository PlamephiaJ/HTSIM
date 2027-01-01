#ifndef TRAFFIC_PLANNER_H
#define TRAFFIC_PLANNER_H

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <unordered_map>
#include <utility>
#include <vector>

#include "eventlist.h"
#include "gra_static_graph.h"

// The traffic plan (traffic_plan.h) for the traffic that is there. What is sent at different times does not compete for
// links, so a plan for all of it together makes flows give way to others that are not there.
//
// JOB: one plan before the start, for everything the static graph sends.
// SENDING: a plan for the stretches of communication (GraStaticGraph::stretches) that are being sent, by the bytes that
//   they have left. Which ones those are is execution progress: a stretch is being sent from the moment its first flow can
//   go until its last one has ended. Planned again whenever a stretch begins or ends. Packets never wait for a plan: until
//   the next one is ready they follow the last one, and a pair of switches that is not in it follows the one of JOB. A
//   plan that leaves out what began meanwhile can be worse than none: whenever something changes, the last plan is kept
//   only if it does not make the busiest link busier than the one of JOB would, with the bytes that are left.
// PHASE, a control without execution progress: every stretch has its own plan, made before the start for all stretches
//   that the static graph does not keep apart from it.
//
// Knows what the GRA knows: the static graph, and which flows have started and ended. Hosts do not have this. All groups
// see the same progress and so make the same plan without exchanging anything; one object stands for all of them.
class TrafficPlanner : public EventSource {
public:
    enum class Scope { JOB, SENDING, PHASE };
    using Pair = std::pair<uint32_t, uint32_t>; // source and destination switch
    using Shares = std::shared_ptr<const std::vector<double>>;
    using SwitchOf = std::function<uint32_t(uint32_t nic)>;
    using Ways = std::vector<std::vector<const void*>>; // the links of every way
    using WaysOf = std::function<Ways(const Pair& pair)>;

    // delay: how long the GRA takes to make a plan while the job runs. Only SENDING does so.
    TrafficPlanner(std::shared_ptr<const GraStaticGraph> graph, SwitchOf switch_of, WaysOf ways_of, Scope scope,
                   simtime_picosec delay, EventList& events);

    void started(GraStaticGraph::FlowKey flow); // it could go from now on
    void ended(GraStaticGraph::FlowKey flow);
    // The share of every way between two switches, in the order of WaysOf; nullptr without traffic between them. PHASE
    // needs the flow: two stretches between the same switches may have different plans.
    const Shares* shares(const Pair& pair, const GraStaticGraph::FlowKey* flow = nullptr);

    void doNextEvent() override; // a plan is ready
    uint64_t plansMade() const { return _made; } // while the job runs

private:
    using Bytes = std::map<Pair, uint64_t>;
    using Plan = std::map<Pair, Shares>;
    struct Flow { size_t stretch; Pair pair; uint64_t bytes; };
    struct Stretch { size_t flows = 0; Bytes left; }; // that have not ended; left: between switches only
    Plan make(const Bytes& bytes) const;
    Plan makeForSending();
    Bytes beingSent() const;
    double busiest(const Plan& plan, const Bytes& bytes) const; // the bytes on the busiest link; pairs not in the plan follow _job
    void changed();

    WaysOf _ways_of;
    Scope _scope;
    simtime_picosec _delay;
    Plan _job, _now, _next;
    std::vector<Plan> _by_stretch; // PHASE
    std::unordered_map<uint64_t, Flow> _flows;
    std::vector<Stretch> _stretches;
    std::set<size_t> _sending;
    bool _stale = false;  // something changed since the last plan was begun
    bool _making = false; // with a delay
    bool _outdated = false; // with a delay: until the next plan is ready, _job is better than _now
    uint64_t _made = 0;
};

#endif
