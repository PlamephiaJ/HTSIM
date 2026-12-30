#ifndef MEASURED_WORK_H
#define MEASURED_WORK_H

#include <algorithm>
#include <map>
#include <memory>
#include <vector>

#include "gra_static_graph.h"

// The work after every flow (GraStaticGraph::workAfter() with Work::NIC) corrected by the execution progress: a flow
// counts for as long as its kind of communication really takes. A kind is a set of (sender, receiver) pairs, so all
// collectives that connect the same NICs in the same way are one kind, like the gradient ring of one pipeline stage.
//
// The static graph assumes a network without contention and cannot see that one kind is slowed down by its placement or
// by others. That kind has more work left than the graph says. As long as the measured speeds of all kinds are alike,
// the static order stays untouched: scores of different moments share the queues, so every change costs a little, and
// small differences are noise.
//
// Knows what the GRA knows: which flows have ended and when. Hosts do not have this. A single DAG only.
class MeasuredWork {
public:
    // evidence: kinds whose slowdowns differ by less than this part count as equal, e.g. 0.4 = 40%.
    MeasuredWork(std::shared_ptr<const GraStaticGraph> graph, uint64_t bps, double evidence);

    // Flows in the order in which they end. True if this changed the work after some flows.
    bool completed(GraStaticGraph::FlowKey flow, uint64_t first_sent_ps, uint64_t end_ps);

    uint64_t workAfter(GraStaticGraph::FlowKey flow) const { return _work.at(flow); }
    // workAfter() in 26 bits: in ns if the whole graph takes less than 17 ms, else in steps of up to 1/2^24 of it, which
    // is much less than the duration of a large flow. Flows on one level are equally urgent.
    uint64_t level(GraStaticGraph::FlowKey flow) const {
        return std::min<uint64_t>(workAfter(flow) / _step, (uint64_t{1} << 26) - 1);
    }
    uint64_t version() const { return _version; } // counts the changes
    // How many times as long as in the static graph each kind counts now, relative to the fastest kind.
    const std::vector<double>& slowdowns() const { return _used; }
    size_t kindOf(GraStaticGraph::FlowKey flow) const { return _flows.at(flow).kind; }

private:
    struct Flow { size_t kind; uint32_t src, dst; double nominal_ps; };
    struct Taken { double measured = 0, nominal = 0; };
    std::shared_ptr<const GraStaticGraph> _graph;
    double _evidence;
    std::map<GraStaticGraph::FlowKey, Flow> _flows;
    std::vector<size_t> _kind_of_node;
    std::vector<Taken> _taken;
    std::vector<double> _used;
    std::map<uint32_t, uint64_t> _sent_until, _received_until; // last end at every NIC
    GraStaticGraph::DTable _work;
    uint64_t _step = 1, _completed = 0, _version = 0;
};

#endif
