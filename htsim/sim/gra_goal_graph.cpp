#include "gra_goal_graph.h"

#include <stdexcept>
#include <tuple>

#include "lgs/Parser.hpp"

GraGoalGraph buildGraGoalGraph(const Parser& parser, uint64_t dag_index,
                              const FlowRoutingConfig* identities,
                              const std::function<uint32_t(uint32_t, uint8_t)>& host) {
    using Task = std::pair<uint32_t, uint32_t>;
    using Message = std::tuple<uint32_t, uint32_t, uint32_t>; // src, dst, tag
    std::vector<std::vector<DeserializedNode>> ranks;
    std::map<Message, std::vector<Task>> receives;
    for (const auto& schedule : parser.schedules) ranks.push_back(schedule.GetAllNodes());
    for (size_t rank = 0; rank < ranks.size(); ++rank) {
        for (const auto& node : ranks[rank]) {
            if (node.Type == OPTYPE_RECV)
                receives[{node.Peer, static_cast<uint32_t>(rank), node.Tag}].push_back(
                    {static_cast<uint32_t>(rank), node.offset});
        }
    }

    GraGoalGraph result{{dag_index, {}}, {}};
    GraStaticGraph::TaskIndex logical;
    for (size_t rank = 0; rank < ranks.size(); ++rank) {
        for (const auto& node : ranks[rank]) {
            const Task task{static_cast<uint32_t>(rank), node.offset};
            if (node.Type == OPTYPE_RECV) continue;
            if (node.Type == OPTYPE_CALC) {
                logical.emplace(task, GraStaticGraph::TaskBinding{
                    result.dag.nodes.size(), GraStaticGraph::Event::START});
                result.dag.nodes.push_back({GraStaticGraph::Type::COMP, 0, node.Size, {}});
                continue;
            }
            if (node.Type != OPTYPE_SEND) throw std::invalid_argument("Unknown GOAL node type for GRA");
            FlowRoutingConfig::Entry entry{(uint64_t{rank} << 32) | node.offset,
                static_cast<uint32_t>(rank), node.Peer, node.Tag, node.offset, node.Size, "minimum"};
            if (identities) {
                const auto found = identities->sends.find(task);
                if (found == identities->sends.end())
                    throw std::invalid_argument("GRA flow identity missing for GOAL send task");
                entry = found->second;
                if (entry.src != rank || entry.send_task_id != node.offset || entry.dst != node.Peer ||
                    entry.tag != node.Tag || entry.bytes != node.Size)
                    throw std::invalid_argument("GRA flow identity does not match GOAL send task");
            }

            Task recv;
            if (entry.recv_task_id) {
                recv = {entry.dst, *entry.recv_task_id};
                if (recv.first >= ranks.size() || recv.second >= ranks[recv.first].size())
                    throw std::invalid_argument("GRA metadata receive task is outside GOAL graph");
            } else {
                const auto found = receives.find({entry.src, entry.dst, entry.tag});
                if (found == receives.end() || found->second.size() != 1)
                    throw std::invalid_argument("GRA requires an unambiguous SEND/RECV pair; supply recv_task metadata");
                recv = found->second.front();
                entry.recv_task_id = recv.second;
            }
            const auto& receiver = ranks[recv.first][recv.second];
            if (receiver.Type != OPTYPE_RECV || receiver.Peer != entry.src ||
                receiver.Tag != entry.tag || receiver.Size != entry.bytes)
                throw std::invalid_argument("GRA flow identity does not match GOAL receive task");
            const size_t index = result.dag.nodes.size();
            if (!logical.emplace(task, GraStaticGraph::TaskBinding{index, GraStaticGraph::Event::START}).second ||
                !logical.emplace(recv, GraStaticGraph::TaskBinding{index, GraStaticGraph::Event::RECEIVE_START}).second)
                throw std::invalid_argument("GRA communication endpoint belongs to multiple flows");
            result.dag.nodes.push_back({GraStaticGraph::Type::COMM, entry.flow_id, node.Size, {},
                                        entry.collective_id, entry.comm_position,
                                        host ? host(entry.src, node.Nic) : entry.src,
                                        host ? host(entry.dst, node.Nic) : entry.dst,
                                        entry.collective_instance_id});
            result.identities.sends.emplace(task, std::move(entry));
        }
    }
    if (identities && result.identities.sends.size() != identities->sends.size())
        throw std::invalid_argument("GRA metadata contains flows absent from GOAL graph");

    // A GOAL task's START is endpoint-specific, while SEND and RECV share
    // matched FINISH. Preserve the release and target event of every edge.
    for (size_t rank = 0; rank < ranks.size(); ++rank) {
        for (const auto& node : ranks[rank]) {
            const Task task{static_cast<uint32_t>(rank), node.offset};
            const auto found = logical.find(task);
            if (found == logical.end()) throw std::invalid_argument("Unmatched GOAL receive task for GRA");
            const auto add = [&](uint32_t target, GraStaticGraph::Event release) {
                const auto next = logical.find({static_cast<uint32_t>(rank), target});
                if (next == logical.end()) throw std::invalid_argument("Invalid GOAL dependency for GRA");
                const auto target_event = ranks[rank][target].Type == OPTYPE_RECV ?
                    GraStaticGraph::Event::RECEIVE_START : GraStaticGraph::Event::START;
                result.dag.dependencies.push_back({found->second.node_index, next->second.node_index,
                                                   release, target_event});
            };
            for (auto target : node.DependOnMe) add(target, GraStaticGraph::Event::FINISH);
            const auto start = node.Type == OPTYPE_RECV ? GraStaticGraph::Event::RECEIVE_START :
                GraStaticGraph::Event::START;
            for (auto target : node.StartDependOnMe) add(target, start);
        }
    }
    result.dag.tasks = std::move(logical);
    return result;
}

std::vector<GraStaticGraph::Dag> partitionGraGoalDag(GraStaticGraph::Dag combined,
                                                   const std::vector<uint64_t>& rank_dags) {
    std::map<uint64_t, GraStaticGraph::Dag> dags;
    std::vector<std::optional<uint64_t>> owners(combined.nodes.size());
    std::vector<size_t> indices(combined.nodes.size());
    for (const auto& [task, binding] : combined.tasks) {
        const auto dag = rank_dags.at(task.first);
        auto& owner = owners.at(binding.node_index);
        if (owner && *owner != dag) throw std::invalid_argument("GOAL COMM endpoints cross DAGs");
        owner = dag;
    }
    for (size_t i = 0; i < combined.nodes.size(); ++i) {
        const auto dag = owners[i].value();
        auto& split = dags.try_emplace(dag, GraStaticGraph::Dag{dag, {}}).first->second;
        indices[i] = split.nodes.size();
        split.nodes.push_back(std::move(combined.nodes[i]));
    }
    const auto localIndex = [&](uint64_t dag, size_t node) {
        if (owners.at(node) != dag) throw std::invalid_argument("GOAL dependency crosses DAGs");
        return indices[node];
    };
    for (const auto& [task, binding] : combined.tasks) {
        auto local = binding;
        local.node_index = indices[binding.node_index];
        dags.at(rank_dags.at(task.first)).tasks.emplace(task, local);
    }
    for (auto dep : combined.dependencies) {
        const auto dag = owners.at(dep.predecessor).value();
        dep.predecessor = indices[dep.predecessor];
        dep.successor = localIndex(dag, dep.successor);
        dags.at(dag).dependencies.push_back(dep);
    }
    std::vector<GraStaticGraph::Dag> result;
    for (auto& [dag, split] : dags) {
        for (auto& node : split.nodes)
            for (auto& successor : node.successors) successor = localIndex(dag, successor);
        result.push_back(std::move(split));
    }
    return result;
}
