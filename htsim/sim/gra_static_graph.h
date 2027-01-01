#ifndef GRA_STATIC_GRAPH_H
#define GRA_STATIC_GRAPH_H

#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <tuple>
#include <optional>
#include <utility>
#include <vector>

// Startup-only global logical graphs and their nominal (not measured) costs.
// A COMM has one identity/cost, separate SEND/RECV starts, and a shared finish.
class GraStaticGraph {
public:
    enum class Type { COMM, COMP };
    // START means SEND issue for COMM, or task start for COMP. Matched FINISH
    // is shared by a COMM's endpoints; RECEIVE_START preserves RECV posting.
    enum class Event { START, RECEIVE_START, FINISH };
    struct Node {
        Type type;
        uint64_t flow_id; // used only by COMM
        uint64_t work; // COMM: payload bytes; COMP: estimated nanoseconds
        std::vector<size_t> successors; // shorthand for FINISH -> START dependencies
        std::optional<uint64_t> collective_id = std::nullopt; // workload metadata only; the same in every iteration
        std::optional<uint64_t> comm_position = std::nullopt;
        uint32_t src_nic = 0, dst_nic = 0; // COMM: any number per NIC, read only by Work::NIC
        std::optional<uint64_t> collective_instance_id = std::nullopt; // one collective of one iteration, read only by stretches()
    };
    // What workAfter() of a flow means. PATH: the longest path after it, as if a NIC could send any number of flows
    // at once. NIC: when the flow would end, counted from the end of the graph, if every NIC sent one flow and
    // received one flow at a time and the network between them were free (see workWithNics()).
    enum class Work { PATH, NIC };
    struct Dependency {
        size_t predecessor, successor;
        Event release = Event::FINISH;
        Event target = Event::START; // START or (for COMM) RECEIVE_START
    };
    using TaskKey = std::pair<uint32_t, uint32_t>; // original rank, task_offset
    struct TaskBinding {
        size_t node_index;
        Event start_event; // START for SEND/COMP; RECEIVE_START for RECV
    };
    using TaskIndex = std::map<TaskKey, TaskBinding>;
    struct EventKey {
        uint64_t dag_index;
        size_t node_index;
        Event event;
        bool operator<(const EventKey& other) const {
            return std::tie(dag_index, node_index, event) <
                std::tie(other.dag_index, other.node_index, other.event);
        }
        bool operator==(const EventKey& other) const {
            return std::tie(dag_index, node_index, event) ==
                std::tie(other.dag_index, other.node_index, other.event);
        }
    };
    using EventPredecessors = std::map<EventKey, std::vector<EventKey>>;
    using BranchKey = std::tuple<uint64_t, uint64_t, uint64_t>; // DAG, Join, branch
    struct EventArc {
        EventKey source, target;
        uint64_t cost_ns;
        std::optional<BranchKey> join_entry;
    };
    struct Dag {
        uint64_t dag_index;
        std::vector<Node> nodes;
        // The node projection may be cyclic. Only the expanded event graph
        // must be acyclic; all dependencies retain their event endpoints.
        std::vector<Dependency> dependencies = {};
        TaskIndex tasks = {}; // retained build-time lookup, not an analysis table
    };
    using FlowKey = std::pair<uint64_t, uint64_t>; // dag_index, DAG flow_id
    using JoinKey = std::pair<uint64_t, uint64_t>; // dag_index, join_id
    struct StructureRecord {
        uint64_t dag_index, flow_id, join_id, branch_id, tail_to_join_ns;
    };
    struct JoinRecord {
        uint64_t dag_index, join_id, branch_count;
    };
    // D is the longest weighted event path from SEND START. Structure tails
    // start at matched FINISH, stop before the first logical Join, and exclude
    // START-only branches already released independently of that FINISH.
    using DTable = std::map<FlowKey, uint64_t>;
    using StructureTable = std::map<FlowKey, std::vector<StructureRecord>>;
    using JoinTable = std::map<JoinKey, JoinRecord>;

    // reference_bandwidth_bps uses the topology's bits/s unit. Conversion to
    // ceil(bytes * 8 * 10^9 / bps) is exact, including fractional Byte/s.
    static std::shared_ptr<const GraStaticGraph> build(
        std::vector<Dag> dags, uint64_t reference_bandwidth_bps, Work work = Work::PATH);
    // The same rejection of cyclic event graphs and invalid dependency events as build(),
    // without building or keeping any table.
    static void checkAcyclic(const Dag& dag);

    const std::map<uint64_t, Dag>& dags() const { return _dags; }
    const DTable& dTable() const { return _d; }
    const StructureTable& structureTable() const { return _structure; }
    const JoinTable& joinTable() const { return _joins; }
    // With Work::PATH the D of a flow without the flow itself. The rank is among all different values (0: least).
    uint64_t workAfter(FlowKey flow, uint64_t bytes) const;
    uint64_t workAfterRank(FlowKey flow, uint64_t bytes) const;
    // workAfter() of all flows with Work::NIC when the flow of node v takes slower[v] times its nominal duration.
    // Takes as long as build() with Work::NIC. A single DAG only.
    DTable nicWork(const std::vector<double>& slower) const;
    // The kind of communication of every COMM node: all collectives that connect the same (sender, receiver) pairs are
    // one kind, like the gradient ring of one pipeline stage. Needs collective_id metadata.
    static constexpr size_t none = std::numeric_limits<size_t>::max(); // of COMP nodes
    static std::vector<size_t> kinds(const Dag& dag);
    // Cuts the communication of every kind into stretches: what it sends without having to wait for another kind in
    // between, whole collectives only (of one iteration, hence collective_instance_id metadata). By node, like kinds(),
    // numbered from 0. A single DAG only.
    std::vector<size_t> stretches(const std::vector<size_t>& kinds) const;
    // Which stretches the graph does not keep apart: result[s][t] is false if every flow of one waits for every flow of
    // the other. Visits the whole graph for every 512 stretches or last flows.
    std::vector<std::vector<bool>> together(const std::vector<size_t>& stretches) const;
    const EventPredecessors& eventPredecessors() const { return _event_predecessors; }
    const std::vector<EventKey>& eventOrder() const { return _event_order; }
    const std::vector<EventArc>& eventArcs() const { return _event_arcs; }
    const std::map<BranchKey, std::vector<EventKey>>& joinBranches() const { return _join_branches; }
    size_t eventIndex(const EventKey& key) const { return _event_indices.at(key); }
    size_t eventComponent(size_t index) const { return _event_components[index]; }
    size_t componentCount() const { return _component_count; }

private:
    GraStaticGraph(std::vector<Dag> dags, uint64_t reference_bandwidth_bps, Work work);
    struct Edge;
    struct Events { size_t start, finish, receive_start; };
    struct Expanded; // the events of a DAG and what connects them
    static Expanded expand(const Dag& dag, uint64_t bps, const std::vector<double>& slower, JoinTable* join_table);
    void workWithNics(const Dag& dag, const Expanded& expanded, const std::vector<uint64_t>& downstream,
                      const std::vector<double>& slower, DTable& result) const;
    std::map<uint64_t, Dag> _dags;
    uint64_t _bps;
    DTable _d, _nic_work; // _nic_work: workAfter() with Work::NIC, else empty
    std::vector<uint64_t> _works_after; // the different values of workAfter(), ascending
    StructureTable _structure;
    JoinTable _joins;
    EventPredecessors _event_predecessors;
    std::vector<EventKey> _event_order;
    std::vector<EventArc> _event_arcs;
    std::map<BranchKey, std::vector<EventKey>> _join_branches;
    std::map<EventKey, size_t> _event_indices;
    std::vector<size_t> _event_components;
    size_t _component_count = 0;
};

#endif
