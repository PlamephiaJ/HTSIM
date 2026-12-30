#ifdef NDEBUG
#undef NDEBUG
#endif

#include <cassert>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <limits>
#include <random>
#include <sstream>
#include <stdexcept>
#include <unistd.h>

#include "atlahs_dragonfly_api.h"
#include "datacenter/dragonfly_topology.h"
#include "gra_goal_graph.h"
#include "lgs/Parser.hpp"
#include "messagelet_runtime.h"
#include "uec_mp.h"

namespace {
using Type = GraStaticGraph::Type;
using Dag = GraStaticGraph::Dag;
using Event = GraStaticGraph::Event;

template<class Exception, class Fn> void rejects(Fn fn) {
    bool caught = false;
    try { fn(); } catch (const Exception&) { caught = true; }
    assert(caught);
}

void checkTables() {
    Dag dag{0, {
        {Type::COMM, 10, 26, {1, 2, 9}},
        {Type::COMP, 0, 3, {3}},
        {Type::COMM, 20, 50, {3}},
        {Type::COMP, 0, 7, {4}},
        {Type::COMM, 30, 25, {7}},
        {Type::COMM, 40, 0, {6}},
        {Type::COMP, 0, 11, {7}},
        {Type::COMM, 50, 1, {8}},
        {Type::COMP, 0, 13, {}},
        {Type::COMP, 0, 5, {7}},
    }};
    auto graph = GraStaticGraph::build({dag, {7, {{Type::COMM, 10, 1, {}}}}}, 200000000000ULL);
    const auto& d = graph->dTable();
    assert(d.size() == 6);
    assert(d.at({0, 10}) == 27);
    assert(d.at({0, 20}) == 24);
    assert(d.at({0, 30}) == 15);
    assert(d.at({0, 40}) == 25);
    assert(d.at({0, 50}) == 14);
    assert(d.at({7, 10}) == 1);
    assert(graph->joinTable().size() == 2);
    assert(graph->joinTable().at({0, 0}).branch_count == 2);
    assert(graph->joinTable().at({0, 1}).branch_count == 3);
    const auto& structure = graph->structureTable();
    const auto& records = structure.at({0, 10});
    assert(records.size() == 3);
    assert(records[0].dag_index == 0 && records[0].flow_id == 10);
    assert(records[0].join_id == 0 && records[0].branch_id == 0 && records[0].tail_to_join_ns == 3);
    assert(records[1].join_id == 0 && records[1].branch_id == 1 && records[1].tail_to_join_ns == 2);
    // The nested join is visible only through the bypass, not through join 0.
    assert(records[2].join_id == 1 && records[2].branch_id == 2 && records[2].tail_to_join_ns == 5);
    assert(structure.at({0, 20}).size() == 1 && structure.at({0, 20})[0].tail_to_join_ns == 0);
    assert(structure.at({0, 30})[0].tail_to_join_ns == 0);
    assert(structure.at({0, 40})[0].tail_to_join_ns == 11);
    assert(structure.at({0, 50}).empty());
    assert(structure.at({7, 10}).empty());

    // Node IDs need not be in topological order. Duplicate endpoint edges
    // represent one logical dependency, rather than extra join branches.
    auto reordered = GraStaticGraph::build({{0, {
        {Type::COMP, 0, 5, {}}, {Type::COMM, 9, 1, {0, 0}},
    }}}, 3);
    assert(reordered->dTable().at({0, 9}) == 2666666672ULL);
    assert(reordered->joinTable().empty());
    assert(reordered->dags().at(0).nodes[1].successors.size() == 1);

    // A COMM that is itself a join still records its own downstream joins.
    auto comm_join = GraStaticGraph::build({{0, {
        {Type::COMM, 1, 25, {2}}, {Type::COMM, 2, 25, {2}},
        {Type::COMM, 3, 25, {3, 4}}, {Type::COMP, 0, 5, {5}},
        {Type::COMP, 0, 7, {5}}, {Type::COMP, 0, 11, {}},
    }}}, 200000000000ULL);
    assert(comm_join->dTable().at({0, 3}) == 19);
    const auto& onward = comm_join->structureTable().at({0, 3});
    assert(onward.size() == 2);
    assert(onward[0].join_id == 1 && onward[0].tail_to_join_ns == 5);
    assert(onward[1].join_id == 1 && onward[1].tail_to_join_ns == 7);
    assert(comm_join->structureTable().at({0, 1}).size() == 1);
    assert(comm_join->structureTable().at({0, 1})[0].join_id == 0);
}

// Work after a flow and its rank; transfers of 25 bytes cost 1 ns.
void checkWorkAfter() {
    auto graph = GraStaticGraph::build({{0, {
        {Type::COMM, 1, 25, {3}}, {Type::COMM, 2, 25, {4}}, {Type::COMM, 3, 50, {5}},
        {Type::COMM, 4, 25, {5}}, {Type::COMM, 5, 25, {5}}, {Type::COMP, 0, 7, {}},
    }}}, 200000000000ULL);
    for (const uint64_t flow : {1, 2}) assert(graph->workAfter({0, flow}, 25) == 8 && graph->workAfterRank({0, flow}, 25) == 1);
    assert(graph->workAfter({0, 3}, 50) == 7 && graph->workAfterRank({0, 3}, 50) == 0);
    rejects<std::invalid_argument>([&] { graph->workAfterRank({0, 1}, 500); });
}

// The same with one flow at a time per NIC; transfers of 25 bytes cost 1 ns.
void checkWorkWithNics() {
    const uint64_t bps = 200000000000ULL;
    const auto comm = [](uint64_t id, uint64_t bytes, std::vector<size_t> next, uint32_t src, uint32_t dst) {
        return GraStaticGraph::Node{Type::COMM, id, bytes, std::move(next), {}, {}, src, dst};
    };
    const auto work = [&](std::vector<GraStaticGraph::Node> nodes) {
        const Dag dag{0, std::move(nodes)};
        const auto graph = GraStaticGraph::build({dag}, bps, GraStaticGraph::Work::NIC);
        assert(graph->dTable() == GraStaticGraph::build({dag}, bps)->dTable());
        std::vector<uint64_t> result;
        for (const auto& node : dag.nodes)
            if (node.type == Type::COMM) result.push_back(graph->workAfter({0, node.flow_id}, node.work));
        return result;
    };
    using V = std::vector<uint64_t>;
    // Flow 1 lets NIC 1 send three flows, one after the other: 3 ns after it, not 1. Flow 5 lets NIC 9 send one.
    assert((work({comm(1, 25, {1, 2, 3}, 0, 1), comm(2, 25, {}, 1, 2), comm(3, 25, {}, 1, 3), comm(4, 25, {}, 1, 4),
                  comm(5, 25, {5}, 0, 9), comm(6, 25, {}, 9, 10)}) == V{3, 0, 1, 2, 1, 0}));
    // A receiver takes one flow at a time too. The longer path before flow 2 puts it last in time, so first here.
    assert((work({comm(1, 25, {}, 0, 5), comm(2, 25, {}, 1, 5), {Type::COMP, 0, 9, {1}}}) == V{1, 0}));
    // Compute time counts, computing NICs or none; a flow without bytes occupies no NIC.
    assert((work({comm(1, 25, {1}, 0, 1), {Type::COMP, 0, 7, {}}, comm(2, 0, {}, 2, 3), comm(3, 25, {}, 2, 3)}) == V{7, 0, 0}));
    // All-to-all of three NICs before one step of each: the graph prefers none, so the flows of a NIC tie.
    std::vector<GraStaticGraph::Node> all;
    for (uint32_t s = 0; s < 3; ++s)
        for (uint32_t d = 0; d < 3; ++d) if (s != d) all.push_back(comm(all.size() + 1, 25, {6 + size_t{d}}, s, d));
    for (int i = 0; i < 3; ++i) all.push_back({Type::COMP, 0, 5, {}});
    auto tied = work(all);
    assert(tied[0] == tied[1] && tied[2] == tied[3] && tied[4] == tied[5]);
    // Two senders with two parts each for one receiver: the parts keep an order, the same for both senders.
    const auto parts = work({comm(1, 25, {4}, 0, 2), comm(2, 25, {5}, 0, 2), comm(3, 25, {4}, 1, 2), comm(4, 25, {5}, 1, 2),
                             {Type::COMP, 0, 5, {}}, {Type::COMP, 0, 5, {}}});
    assert(parts[0] != parts[1] && parts[2] != parts[3]);
    // A receive that is posted late, and a dependency on the start of a flow.
    const auto graph = GraStaticGraph::build({{0, {comm(1, 25, {}, 0, 1), comm(2, 25, {}, 2, 3), comm(3, 25, {}, 4, 5)},
        {{0, 1, Event::FINISH, Event::RECEIVE_START}, {2, 1, Event::START, Event::START}}}}, bps, GraStaticGraph::Work::NIC);
    assert(graph->workAfter({0, 1}, 25) == 0 && graph->workAfter({0, 2}, 25) == 0 && graph->workAfter({0, 3}, 25) == 0);
}

void checkInvalidGraphs() {
    const uint64_t max = std::numeric_limits<uint64_t>::max();
    rejects<std::invalid_argument>([] { GraStaticGraph::build({}, 0); });
    rejects<std::invalid_argument>([] {
        GraStaticGraph::build({{0, {}}, {0, {}}}, 8);
    });
    rejects<std::invalid_argument>([] {
        GraStaticGraph::build({{0, {{Type::COMM, 1, 0, {1}}}}}, 8);
    });
    rejects<std::invalid_argument>([] {
        GraStaticGraph::build({{0, {{Type::COMM, 1, 0, {1}}, {Type::COMP, 0, 0, {0}}}}}, 8);
    });
    rejects<std::invalid_argument>([] {
        GraStaticGraph::build({{0, {{Type::COMM, 1, 0, {}}, {Type::COMM, 1, 0, {}}}}}, 8);
    });
    rejects<std::invalid_argument>([] {
        GraStaticGraph::build({{0, {{Type::COMP, 0, 0, {}}},
            {{0, 0, Event::RECEIVE_START, Event::START}}}}, 8);
    });
    rejects<std::invalid_argument>([] {
        GraStaticGraph::build({{0, {{Type::COMM, 0, 0, {}}},
            {{0, 0, Event::START, Event::FINISH}}}}, 8);
    });
    rejects<std::invalid_argument>([] {
        GraStaticGraph::build({{0, {{Type::COMP, 0, 1, {}}, {Type::COMP, 0, 1, {}}},
            {{0, 1, Event::START}, {1, 0, Event::START}}}}, 8);
    });
    rejects<std::overflow_error>([&] {
        GraStaticGraph::build({{0, {{Type::COMM, 1, max, {}}}}}, 1);
    });
    rejects<std::overflow_error>([&] {
        GraStaticGraph::build({{0, {{Type::COMM, 1, 1, {1}}, {Type::COMP, 0, max, {}}}}}, 8000000000ULL);
    });
    auto large = GraStaticGraph::build({{0, {{Type::COMM, 1, max, {}}}}}, 8000000000ULL);
    assert(large->dTable().at({0, 1}) == max);
    auto empty = GraStaticGraph::build({{0, {}}}, 8);
    assert(empty->dTable().empty() && empty->joinTable().empty() && empty->structureTable().empty());
}

// Minimal GOAL binary with dependencies on both communication endpoints:
// rank 0: SEND -> COMP(3); rank 1: COMP(7) -> RECV -> COMP(5).
// The two rank-local outgoing edges must survive as a COMM fanout.
template<class T> void write(std::ostream& stream, T value) {
    stream.write(reinterpret_cast<const char*>(&value), sizeof(value));
}
void node(std::ofstream& stream, uint32_t indegree, char type, uint32_t peer,
          uint64_t size, uint32_t outgoing, uint32_t appendix) {
    write(stream, indegree); write(stream, type); write(stream, peer);
    write(stream, size); write(stream, uint32_t{17});
    write(stream, uint8_t{0}); write(stream, uint8_t{0});
    write(stream, outgoing); write(stream, appendix);
    write(stream, uint32_t{0}); write(stream, uint32_t{0});
}

void checkGoalStartup() {
    char filename[] = "/tmp/htsim-gra-XXXXXX";
    const int fd = mkstemp(filename);
    assert(fd >= 0);
    close(fd);
    {
        std::ofstream out(filename, std::ios::binary);
        write(out, uint64_t{MAGIC_COOKIE});
        write(out, uint32_t{2}); write(out, uint8_t{0}); write(out, uint8_t{0});
        const uint64_t start = 4 + 1 + 1 + 16 * 2;
        const uint64_t rank0_size = 8 + 4 + 39 * 2 + 4;
        const uint64_t rank1_size = 8 + 4 + 39 * 3 + 8;
        write(out, start); write(out, start + rank0_size);
        write(out, start + rank0_size); write(out, start + rank0_size + rank1_size);
        write(out, uint32_t{2}); write(out, uint32_t{1}); write(out, uint32_t{0});
        node(out, 0, OPTYPE_SEND, 1, 26, 1, 0);
        node(out, 1, OPTYPE_CALC, 0, 3, 0, 1);
        write(out, uint32_t{1});
        write(out, uint32_t{3}); write(out, uint32_t{1}); write(out, uint32_t{0});
        node(out, 0, OPTYPE_CALC, 0, 7, 1, 0);
        node(out, 1, OPTYPE_RECV, 0, 26, 1, 1);
        node(out, 1, OPTYPE_CALC, 0, 5, 0, 2);
        write(out, uint32_t{1}); write(out, uint32_t{2});
        assert(out.good());
    }
    {
        Parser parser(filename, false);
        auto& events = EventList::getTheEventList();
        DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
        topology.construct_topology(2, 4, 2);
        AtlahsDragonflyApi api;
        api.setDragonflyTopology(&topology);
        rejects<std::logic_error>([&] { topology.groupRoutingAgent(0).staticGraph(); });
        api.initializeGoalGraph(parser);
        const auto& graph = topology.groupRoutingAgent(0).staticGraph();
        assert(graph.dTable().at({0, 0}) == 7); // ceil(26/25) + max(3,5)
        assert(graph.dags().at(0).nodes.size() == 4); // one COMM and three COMP
        const auto& tasks = graph.dags().at(0).tasks;
        assert(tasks.size() == 5);
        assert(tasks.at({0, 0}).node_index == tasks.at({1, 1}).node_index);
        assert(tasks.at({0, 0}).start_event == Event::START);
        assert(tasks.at({1, 1}).start_event == Event::RECEIVE_START);
        assert(tasks.at({1, 0}).node_index == 2);
        const auto& dependencies = graph.dags().at(0).dependencies;
        assert(dependencies.size() == 3);
        assert(dependencies[0].predecessor == 0 && dependencies[0].successor == 1);
        assert(dependencies[2].predecessor == 2 && dependencies[2].successor == 0);
        assert(dependencies[2].target == Event::RECEIVE_START);
        for (uint32_t group = 0; group < topology.get_no_groups(); ++group)
            assert(&graph == &topology.groupRoutingAgent(group).staticGraph());
        rejects<std::logic_error>([&] { api.initializeGoalGraph(parser); });
        rejects<std::logic_error>([&] { topology.initializeGraStaticGraphs({}); });
        // Snapshotting has not consumed roots or modified dependency counts.
        assert(parser.schedules[1].GetAllNodes()[1].DependenciesCnt == 1);
        assert(parser.schedules[0].GetExecutableNodes_DSN().size() == 1);
        assert(parser.schedules[1].GetExecutableNodes_DSN().size() == 1);

        FlowRoutingConfig identities;
        identities.sends.emplace(std::make_pair(0, 0),
            FlowRoutingConfig::Entry{123, 0, 1, 17, 0, 26, "minimum", 1});
        auto with_ids = buildGraGoalGraph(parser, 7, &identities);
        auto with_tables = GraStaticGraph::build({with_ids.dag}, 200000000000ULL);
        assert(with_tables->dTable().at({7, 123}) == 7);
        assert(with_ids.identities.sends.at({0, 0}).flow_id == 123);
        identities.sends.at({0, 0}).recv_task_id = 0;
        rejects<std::invalid_argument>([&] { buildGraGoalGraph(parser, 0, &identities); });
        identities.sends.at({0, 0}).recv_task_id = 99;
        rejects<std::invalid_argument>([&] { buildGraGoalGraph(parser, 0, &identities); });
    }
    unlink(filename);
}

void checkGoalDagPartition() {
    Dag combined{0, {{Type::COMM, 10, 2500, {}}, {Type::COMP, 0, 10, {}},
                     {Type::COMM, 20, 2500, {}}, {Type::COMP, 0, 20, {}}},
                 {{0, 1, Event::FINISH}, {2, 3, Event::FINISH}}};
    combined.tasks = {{{0, 0}, {0, Event::START}}, {{1, 0}, {0, Event::RECEIVE_START}},
                      {{1, 1}, {1, Event::START}}, {{2, 0}, {2, Event::START}},
                      {{3, 0}, {2, Event::RECEIVE_START}}, {{3, 1}, {3, Event::START}}};
    const auto graph = GraStaticGraph::build(partitionGraGoalDag(combined, {7, 7, 9, 9}), 200000000000ULL);
    assert(graph->dags().size() == 2);
    assert(graph->dags().at(7).tasks.at({1, 0}).node_index == 0);
    assert(graph->dags().at(9).tasks.at({3, 0}).node_index == 0);
    assert(graph->dTable().at({7, 10}) == 110);
    assert(graph->dTable().at({9, 20}) == 120);
    assert(!graph->dTable().count({7, 20}));
    rejects<std::invalid_argument>([&] { partitionGraGoalDag(combined, {7, 9, 9, 9}); });
    combined.dependencies.push_back({1, 2, Event::FINISH});
    rejects<std::invalid_argument>([&] { partitionGraGoalDag(combined, {7, 7, 9, 9}); });
}

void checkStartTables() {
    // START releases overlap with the originating COMM instead of paying its
    // duration before the branch. FINISH retains the original serial formula.
    Dag overlap{0, {{Type::COMM, 1, 2500, {}}, {Type::COMP, 0, 1000, {}}},
        {{0, 1, Event::START}}};
    auto start = GraStaticGraph::build({overlap}, 200000000000ULL);
    assert(start->dTable().at({0, 1}) == 1000); // max(100,1000), not 1100
    assert(start->structureTable().at({0, 1}).empty());
    assert(start->joinTable().empty()); // lifecycle gates do not create Joins
    overlap.dependencies[0].release = Event::FINISH;
    auto finish = GraStaticGraph::build({overlap}, 200000000000ULL);
    assert(finish->dTable().at({0, 1}) == 1100);

    // The tail after a completed COMM also respects START overlap between COMP
    // tasks. Both branches meet the same first Join; their tails are 100/200.
    auto tails = GraStaticGraph::build({{0, {
        {Type::COMM, 1, 2500, {1}}, {Type::COMP, 0, 100, {3}},
        {Type::COMP, 0, 200, {3}}, {Type::COMP, 0, 20, {}},
    }, {{1, 2, Event::START}}}}, 200000000000ULL);
    assert(tails->dTable().at({0, 1}) == 320);
    assert(tails->joinTable().size() == 1);
    assert(tails->joinTable().at({0, 0}).branch_count == 2);
    const auto& records = tails->structureTable().at({0, 1});
    assert(records.size() == 2);
    assert(records[0].branch_id == 0 && records[0].tail_to_join_ns == 100);
    assert(records[1].branch_id == 1 && records[1].tail_to_join_ns == 200);

    // A branch released by the COMM's START is not causal downstream work of
    // its FINISH. Only the FINISH branch appears in the structure table.
    auto early = GraStaticGraph::build({{0, {
        {Type::COMM, 1, 2500, {2}}, {Type::COMP, 0, 1000, {3}},
        {Type::COMP, 0, 10, {3}}, {Type::COMP, 0, 20, {}},
    }, {{0, 1, Event::START}}}}, 200000000000ULL);
    assert(early->dTable().at({0, 1}) == 1020);
    const auto& late = early->structureTable().at({0, 1});
    assert(late.size() == 1 && late[0].branch_id == 1 && late[0].tail_to_join_ns == 10);

    // Different releases from one predecessor are still one logical branch.
    overlap.dependencies.push_back({0, 1, Event::START});
    overlap.dependencies.push_back({0, 1, Event::START});
    auto redundant = GraStaticGraph::build({overlap}, 200000000000ULL);
    assert(redundant->dTable().at({0, 1}) == 1100);
    assert(redundant->joinTable().empty());
    assert(redundant->dags().at(0).dependencies.size() == 2);

    // A sender need not wait for RECV posting to incur transmission cost.
    auto posted = GraStaticGraph::build({{0, {
        {Type::COMM, 1, 2500, {2}}, {Type::COMP, 0, 1000, {}},
        {Type::COMP, 0, 50, {}},
    }, {{1, 0, Event::FINISH, Event::RECEIVE_START}}}}, 200000000000ULL);
    assert(posted->dTable().at({0, 1}) == 150);
    assert(posted->joinTable().empty());

    // Preserve joins whose predecessors enter different endpoints of a COMM.
    auto endpoint_join = GraStaticGraph::build({{0, {
        {Type::COMM, 1, 2500, {}}, {Type::COMM, 2, 2500, {}},
        {Type::COMM, 3, 2500, {}},
    }, {{0, 2}, {1, 2, Event::FINISH, Event::RECEIVE_START}}}}, 200000000000ULL);
    assert(endpoint_join->joinTable().at({0, 0}).branch_count == 2);
    assert(endpoint_join->structureTable().at({0, 1})[0].branch_id == 0);
    assert(endpoint_join->structureTable().at({0, 2})[0].branch_id == 1);
    assert(endpoint_join->dTable().at({0, 1}) == 200);
    assert(endpoint_join->dTable().at({0, 2}) == 100);
}

struct GoalTask {
    char type;
    uint32_t peer, tag;
    uint64_t work;
    std::vector<uint32_t> finish = {}, start = {};
};

class GoalFile {
public:
    std::string path;
    explicit GoalFile(const std::vector<std::vector<GoalTask>>& ranks) {
        char name[] = "/tmp/htsim-gra-start-XXXXXX";
        const int fd = mkstemp(name);
        assert(fd >= 0);
        close(fd);
        path = name;
        std::vector<std::string> blobs;
        for (const auto& rank : ranks) {
            std::vector<uint32_t> indegree(rank.size()), roots, appendix;
            for (const auto& task : rank) {
                for (auto target : task.finish) ++indegree.at(target);
                for (auto target : task.start) ++indegree.at(target);
            }
            for (uint32_t i = 0; i < rank.size(); ++i)
                if (!indegree[i]) roots.push_back(i);
            std::ostringstream blob;
            write(blob, uint32_t(rank.size())); write(blob, uint32_t(roots.size()));
            for (auto root : roots) write(blob, root);
            for (size_t i = 0; i < rank.size(); ++i) {
                const auto& task = rank[i];
                write(blob, indegree[i]); write(blob, task.type); write(blob, task.peer);
                write(blob, task.work); write(blob, task.tag);
                write(blob, uint8_t{0}); write(blob, uint8_t{0});
                write(blob, uint32_t(task.finish.size())); write(blob, uint32_t(appendix.size()));
                write(blob, uint32_t(task.start.size()));
                write(blob, uint32_t(appendix.size() + task.finish.size()));
                appendix.insert(appendix.end(), task.finish.begin(), task.finish.end());
                appendix.insert(appendix.end(), task.start.begin(), task.start.end());
            }
            for (auto target : appendix) write(blob, target);
            blobs.push_back(blob.str());
        }
        std::ofstream out(path, std::ios::binary);
        write(out, uint64_t{MAGIC_COOKIE}); write(out, uint32_t(ranks.size()));
        write(out, uint8_t{0}); write(out, uint8_t{0});
        uint64_t offset = 6 + ranks.size() * 16;
        for (const auto& blob : blobs) {
            write(out, offset); write(out, offset + blob.size());
            offset += blob.size();
        }
        for (const auto& blob : blobs) out.write(blob.data(), blob.size());
        assert(out.good());
    }
    ~GoalFile() { unlink(path.c_str()); }
};

void checkGoalStarts() {
    for (bool first_start : {false, true}) {
        for (bool second_start : {false, true}) {
            GoalTask a{OPTYPE_SEND, 1, 1, 2500}, b{OPTYPE_SEND, 0, 2, 2500};
            (first_start ? a.start : a.finish) = {1};
            (second_start ? b.start : b.finish) = {1};
            GoalFile file({{a, {OPTYPE_RECV, 1, 2, 2500}},
                           {b, {OPTYPE_RECV, 0, 1, 2500}}});
            Parser parser(file.path, false);
            auto goal = buildGraGoalGraph(parser, 0);
            assert(goal.dag.nodes.size() == 2 && goal.dag.dependencies.size() == 2);
            for (const auto& dep : goal.dag.dependencies) assert(dep.target == Event::RECEIVE_START);
            if (!first_start && !second_start) {
                // Both RECVs waiting for matched SEND completion is a real deadlock.
                rejects<std::invalid_argument>([&] { GraStaticGraph::build({goal.dag}, 200000000000ULL); });
            } else {
                // Either START edge breaks that dependency cycle. In particular,
                // two opposite START edges must not become a fake COMM cycle.
                auto graph = GraStaticGraph::build({goal.dag}, 200000000000ULL);
                assert(graph->dTable().at({0, 0}) == 100);
                assert(graph->dTable().at({0, uint64_t{1} << 32}) == 100);
                assert(graph->joinTable().empty());
            }
        }
    }

    // SEND START and RECV START are independent even within the same flow.
    GoalFile endpoints({{
        {OPTYPE_SEND, 1, 1, 2500, {}, {1}}, {OPTYPE_CALC, 0, 0, 1000},
    }, {
        {OPTYPE_RECV, 0, 1, 2500, {}, {1}}, {OPTYPE_CALC, 0, 0, 2000},
    }});
    Parser parser(endpoints.path, false);
    auto goal = buildGraGoalGraph(parser, 0);
    assert(goal.dag.dependencies[0].release == Event::START);
    assert(goal.dag.dependencies[1].release == Event::RECEIVE_START);
    auto graph = GraStaticGraph::build({goal.dag}, 200000000000ULL);
    assert(graph->dTable().at({0, 0}) == 1000); // RECV's 2000 ns branch is independent
    assert(graph->structureTable().at({0, 0}).empty());
}

// The light check must accept and reject exactly what the full builder does.
void checkAcyclicMatchesBuild() {
    std::mt19937 random(1);
    size_t accepted = 0, rejected = 0;
    for (int round = 0; round < 20000; ++round) {
        const auto pick = [&](size_t n) { return random() % n; };
        Dag dag{0, {}};
        const size_t count = 1 + pick(6);
        for (size_t v = 0; v < count; ++v)
            dag.nodes.push_back({pick(2) ? Type::COMM : Type::COMP, v, pick(50), {}});
        for (size_t k = pick(7); k-- > 0;) {
            if (pick(4) == 0) {
                dag.nodes[pick(count)].successors.push_back(pick(count));
                continue;
            }
            // Rarely an invalid node, a RECEIVE_START of a COMP, or a FINISH target.
            dag.dependencies.push_back({pick(count), pick(40) ? pick(count) : count, Event(pick(3)),
                                        pick(20) ? Event(pick(2)) : Event::FINISH});
        }
        const auto accepts = [](auto fn) {
            try { fn(); } catch (const std::invalid_argument&) { return false; }
            return true;
        };
        const bool full = accepts([&] { GraStaticGraph::build({dag}, 200000000000ULL); });
        assert(accepts([&] { GraStaticGraph::checkAcyclic(dag); }) == full);
        ++(full ? accepted : rejected);
    }
    assert(accepted > 2000 && rejected > 2000);
}

struct TextFile {
    std::string path;
    explicit TextFile(const std::string& text) {
        char name[] = "/tmp/htsim-gra-json-XXXXXX";
        const int fd = mkstemp(name);
        assert(fd >= 0);
        close(fd);
        path = name;
        std::ofstream(path) << text;
    }
    ~TextFile() { unlink(path.c_str()); }
};

// Native switch routing keeps no graph, but rejects the same invalid workloads as the other modes.
void checkNativeStartup() {
    auto& events = EventList::getTheEventList();
    DragonflyTopology topology(COMPOSITE, 1000000, nullptr, &events);
    topology.construct_topology(2, 4, 2);
    const TextFile config(R"({"runtime":{"mode":"transparent"},"routing":{"network_decision":"none"}})");
    const auto native = [&](const std::string& goal, const std::string& metadata = "") {
        AtlahsDragonflyApi api;
        api.setDragonflyTopology(&topology);
        auto& runtime = api.getMessageletRuntime();
        runtime.loadConfig(config.path);
        assert(runtime.transparent());
        if (!metadata.empty()) runtime.loadFlowMetadata(TextFile(metadata).path);
        Parser parser(goal, false);
        api.initializeGoalGraph(parser);
        // Accepted: nothing is kept, and the workload cannot be replaced or reconfigured any more.
        rejects<std::logic_error>([&] { topology.groupRoutingAgent(0).staticGraph(); });
        rejects<std::logic_error>([&] { api.initializeGoalGraph(parser); });
        rejects<std::logic_error>([&] { runtime.loadConfig(config.path); });
    };
    const GoalTask send{OPTYPE_SEND, 1, 1, 2500}, recv{OPTYPE_RECV, 0, 1, 2500}, calc{OPTYPE_CALC, 0, 0, 10};
    const GoalFile valid({{send}, {calc, recv}});
    const auto metadata = [](uint32_t recv_task) {
        return R"({"schema_version":1,"workload":{"dag_id":0,"p2p_flows":1},"flows":{"5":{"flow_id":5,"src":0,"dst":1,)"
               R"("bytes":2500,"tag":1,"send_task":{"rank":0,"task_id":0},"recv_task":{"rank":1,"task_id":)" +
            std::to_string(recv_task) + "}}}}";
    };
    native(valid.path);
    native(valid.path, metadata(1));
    // The metadata names a task that is not the matching RECV, or does not exist.
    rejects<std::invalid_argument>([&] { native(valid.path, metadata(0)); });
    rejects<std::invalid_argument>([&] { native(valid.path, metadata(9)); });
    // Without metadata, two SEND/RECV pairs with the same endpoints and tag are ambiguous.
    const GoalFile ambiguous({{send, send}, {recv, recv}});
    rejects<std::invalid_argument>([&] { native(ambiguous.path); });
    const GoalFile unmatched({{calc}, {recv}});
    rejects<std::invalid_argument>([&] { native(unmatched.path); });
    // Each rank sends only after it has received: a deadlock across ranks.
    const GoalFile deadlock({{{OPTYPE_SEND, 1, 1, 2500}, {OPTYPE_RECV, 1, 2, 2500, {0}}},
                             {{OPTYPE_SEND, 0, 2, 2500}, {OPTYPE_RECV, 0, 1, 2500, {0}}}});
    rejects<std::invalid_argument>([&] { native(deadlock.path); });
}
} // namespace

int main() {
    checkTables();
    checkWorkAfter();
    checkWorkWithNics();
    checkInvalidGraphs();
    checkGoalStartup();
    checkGoalDagPartition();
    checkStartTables();
    checkGoalStarts();
    checkAcyclicMatchesBuild();
    checkNativeStartup();
    std::cout << "GRA static graph tests passed\n";
}
