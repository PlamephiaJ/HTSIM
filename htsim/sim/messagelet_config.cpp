#include "messagelet_config.h"

#include <stdexcept>
#include <cmath>

#include <boost/property_tree/json_parser.hpp>
#include <boost/property_tree/ptree.hpp>

namespace {
template <typename T>
void readOptional(const boost::property_tree::ptree& tree,
                  const std::string& key,
                  T& destination,
                  const std::string& filename) {
    auto value = tree.get_child_optional(key);
    if (!value) {
        return;
    }

    try {
        destination = value->get_value<T>();
    } catch (const boost::property_tree::ptree_error&) {
        throw std::runtime_error("Invalid value for '" + key +
                                 "' in messagelet config '" + filename + "'");
    }
}
} // namespace

MessageletConfig MessageletConfig::loadFromFile(const std::string& filename) {
    boost::property_tree::ptree tree;
    try {
        boost::property_tree::read_json(filename, tree);
    } catch (const boost::property_tree::json_parser_error& error) {
        throw std::runtime_error("Failed to parse messagelet config '" + filename +
                                 "': " + error.message());
    }

    uint32_t schema_version = kSchemaVersion;
    MessageletConfig config;
    readOptional(tree, "schema_version", schema_version, filename);
    std::string mode = "label";
    readOptional(tree, "runtime.mode", mode, filename);
    if (mode == "label") {
        config.runtime.mode = Mode::Label;
    } else if (mode == "transparent") {
        config.runtime.mode = Mode::Transparent;
    } else {
        throw std::invalid_argument("Unsupported runtime mode '" + mode + "'");
    }
    readOptional(tree, "messagelet.size_bytes", config.messagelet.size_bytes, filename);
    std::string routing_mode = "SOURCE";
    readOptional(tree, "runtime.routing_mode", routing_mode, filename);
    if (routing_mode == "SOURCE") {
        config.runtime.routing_mode = RoutingMode::SOURCE;
    } else if (routing_mode == "ENTRY_SWITCH") {
        config.runtime.routing_mode = RoutingMode::ENTRY_SWITCH;
    } else {
        throw std::invalid_argument("Unsupported runtime routing_mode '" + routing_mode + "'");
    }
    if (tree.get_child_optional("runtime.dag_id")) {
        uint64_t dag_id = 0;
        readOptional(tree, "runtime.dag_id", dag_id, filename);
        config.runtime.dag_id = dag_id;
    }
    // Legacy configs select granularity through size_bytes alone.
    std::string granularity = config.messagelet.size_bytes == 0 ? "flow" : "messagelet";
    readOptional(tree, "runtime.granularity", granularity, filename);
    if (granularity == "flow") {
        config.runtime.granularity = Granularity::Flow;
    } else if (granularity == "messagelet") {
        config.runtime.granularity = Granularity::Messagelet;
    } else if (granularity == "packet") {
        config.runtime.granularity = Granularity::Packet;
    } else {
        throw std::invalid_argument("Unsupported runtime granularity '" + granularity + "'");
    }
    readOptional(tree, "routing.default", config.routing.default_route, filename);
    readOptional(tree, "routing.network_decision", config.routing.network_decision, filename);
    readOptional(tree, "routing.commitment_alpha", config.routing.commitment_alpha, filename);
    {
        int64_t candidates = config.routing.valiant_candidates;
        readOptional(tree, "routing.valiant_candidates", candidates, filename);
        if (candidates < 0 || candidates > 65535)
            throw std::invalid_argument("routing.valiant_candidates must be in [0, 65535]");
        config.routing.valiant_candidates = static_cast<uint32_t>(candidates);
    }
    readOptional(tree, "routing.soft_claim.enabled", config.routing.soft_claim.enabled, filename);
    readOptional(tree, "routing.soft_claim.policy", config.routing.soft_claim.policy, filename);
    readOptional(tree, "routing.soft_claim.priority", config.routing.soft_claim.priority, filename);
    if (tree.get_child_optional("routing.soft_claim.beta")) {
        double beta = 0;
        readOptional(tree, "routing.soft_claim.beta", beta, filename);
        config.routing.soft_claim.beta = beta;
    }
    readOptional(tree, "scheduling.priority_dequeue", config.scheduling.priority_dequeue, filename);
    readOptional(tree, "scheduling.priority_source", config.scheduling.priority_source, filename);
    readOptional(tree, "scheduling.static_work", config.scheduling.static_work, filename);
    readOptional(tree, "scheduling.speed_evidence", config.scheduling.speed_evidence, filename);
    readOptional(tree, "scheduling.priority_file", config.scheduling.priority_file, filename);
    readOptional(tree, "scheduling.nic_order", config.scheduling.nic_order, filename);
    readOptional(tree, "scheduling.nic_ties", config.scheduling.nic_ties, filename);
    readOptional(tree, "scheduling.trim_victim", config.scheduling.trim_victim, filename);
    readOptional(tree, "scheduling.priority_key", config.scheduling.priority_key, filename);
    readOptional(tree, "scheduling.fifo_delay_feedback", config.scheduling.fifo_delay_feedback, filename);
    readOptional(tree, "routing.reroute_retransmissions", config.routing.reroute_retransmissions, filename);
    readOptional(tree, "routing.live_packets", config.routing.live_packets, filename);
    readOptional(tree, "routing.dag_ways", config.routing.dag_ways, filename);
    readOptional(tree, "routing.dag_move", config.routing.dag_move, filename);
    readOptional(tree, "routing.live_hops", config.routing.live_hops, filename);
    readOptional(tree, "routing.live_queue", config.routing.live_queue, filename);
    readOptional(tree, "routing.traffic_plan", config.routing.traffic_plan, filename);
    readOptional(tree, "routing.plan_scope", config.routing.plan_scope, filename);
    readOptional(tree, "routing.plan_delay_us", config.routing.plan_delay_us, filename);
    readOptional(tree, "logging.trace_decisions", config.logging.trace_decisions, filename);
    if (tree.get_child_optional("logging.gra_events")) {
        bool gra_events = false;
        readOptional(tree, "logging.gra_events", gra_events, filename);
        config.logging.gra_events = gra_events;
    }
    readOptional(tree, "logging.priority_history", config.logging.priority_history, filename);
    readOptional(tree, "logging.queue_service", config.logging.queue_service, filename);
    readOptional(tree, "logging.retransmissions", config.logging.retransmissions, filename);
    readOptional(tree, "logging.nic_wait", config.logging.nic_wait, filename);
    readOptional(tree, "logging.rtx_diagnosis", config.logging.rtx_diagnosis, filename);
    readOptional(tree, "logging.rtx_diagnosis_window_us", config.logging.rtx_diagnosis_window_us, filename);
    readOptional(tree, "logging.rtx_diagnosis_sample", config.logging.rtx_diagnosis_sample, filename);
    readOptional(tree, "estimation.implementation", config.estimation.implementation, filename);
    readOptional(tree, "estimation.cold_start", config.estimation.cold_start, filename);
    readOptional(tree, "compute.merge_off_lane", config.compute.merge_off_lane, filename);

    if (schema_version != kSchemaVersion) {
        throw std::runtime_error("Unsupported messagelet config schema_version " +
                                 std::to_string(schema_version));
    }

    config.validate();
    return config;
}

void MessageletConfig::validate() const {
    if (routing.soft_claim.priority != "global_slack" && routing.soft_claim.priority != "global_slack_online" &&
        routing.soft_claim.priority != "join_slack" &&
        routing.soft_claim.priority != "dag_downstream")
        throw std::invalid_argument("Unsupported soft claim priority '" + routing.soft_claim.priority + "'");
    if (estimation.implementation != "full" && estimation.implementation != "incremental")
        throw std::invalid_argument("Unsupported estimation implementation '" + estimation.implementation + "'");
    if (estimation.cold_start != "nominal" && estimation.cold_start != "size_class")
        throw std::invalid_argument("Unsupported estimation cold_start '" + estimation.cold_start + "'");
    if (estimation.sizeClass() && routing.soft_claim.priority != "global_slack_online")
        throw std::invalid_argument("cold_start 'size_class' requires the global_slack_online strategy");
    if (routing.soft_claim.policy != "dag_priority")
        throw std::invalid_argument("Unsupported soft claim policy '" + routing.soft_claim.policy + "'");
    if (routing.soft_claim.enabled &&
        (runtime.mode != Mode::Label || runtime.routing_mode != RoutingMode::ENTRY_SWITCH ||
         routing.network_decision != "commitment_aware_ugal"))
        throw std::invalid_argument("Soft claim requires label ENTRY_SWITCH with commitment_aware_ugal");
    if (scheduling.priority_dequeue &&
        (runtime.mode != Mode::Label || runtime.routing_mode != RoutingMode::ENTRY_SWITCH))
        throw std::invalid_argument("Priority dequeue requires label ENTRY_SWITCH");
    if (!scheduling.strategyPriority() && scheduling.priority_source != "random" &&
        scheduling.priority_source != "flow_start" && scheduling.priority_source != "file" &&
        scheduling.priority_source != "static_graph")
        throw std::invalid_argument("Unsupported scheduling.priority_source '" + scheduling.priority_source + "'");
    if (scheduling.static_work != "path" && (scheduling.static_work != "nic" || scheduling.priority_source != "static_graph"))
        throw std::invalid_argument("static_work must be path, or nic with priority_source static_graph");
    if (!(scheduling.speed_evidence >= 0) || (scheduling.speed_evidence > 0 && scheduling.static_work != "nic"))
        throw std::invalid_argument("speed_evidence must not be negative and requires static_work nic");
    if (!scheduling.priority_dequeue && (!scheduling.strategyPriority() || scheduling.fifo_delay_feedback))
        throw std::invalid_argument("priority_source '" + scheduling.priority_source +
                                    "' and fifo_delay_feedback require priority_dequeue");
    if ((scheduling.priority_source == "file") == scheduling.priority_file.empty())
        throw std::invalid_argument("priority_source 'file' and priority_file require each other");
    if (scheduling.nic_order != "round_robin" && scheduling.nic_order != "oldest_flow" && scheduling.nic_order != "oldest_serial" &&
        scheduling.nic_order != "tail" &&
        scheduling.nic_order != "deadline" && scheduling.nic_order != "random" && scheduling.nic_order != "oldest_random")
        throw std::invalid_argument("Unsupported scheduling.nic_order '" + scheduling.nic_order + "'");
    if (scheduling.nic_ties != "default" && scheduling.nic_ties != "destination")
        throw std::invalid_argument("Unsupported scheduling.nic_ties '" + scheduling.nic_ties + "'");
    if (scheduling.nic_ties != "default" && ((scheduling.nic_order != "oldest_flow" && scheduling.nic_order != "tail") ||
        runtime.routing_mode != RoutingMode::ENTRY_SWITCH))
        throw std::invalid_argument("nic_ties '" + scheduling.nic_ties + "' requires ENTRY_SWITCH and nic_order oldest_flow or tail");
    if (scheduling.priority_source == "static_graph" && runtime.granularity != Granularity::Flow)
        throw std::invalid_argument("priority_source 'static_graph' requires granularity 'flow'");
    if (scheduling.trim_victim != "newest" && scheduling.trim_victim != "least_urgent" && scheduling.trim_victim != "random")
        throw std::invalid_argument("Unsupported scheduling.trim_victim '" + scheduling.trim_victim + "'");
    if (scheduling.trim_victim != "newest" && !scheduling.priority_dequeue)
        throw std::invalid_argument("trim_victim '" + scheduling.trim_victim + "' requires priority_dequeue");
    if (!scheduling.slackKey() && scheduling.priority_key != "remaining_path" && scheduling.priority_key != "latest_finish")
        throw std::invalid_argument("Unsupported scheduling.priority_key '" + scheduling.priority_key + "'");
    if (!scheduling.slackKey() && (!scheduling.priority_dequeue || !scheduling.strategyPriority() ||
        (routing.soft_claim.priority != "global_slack" && routing.soft_claim.priority != "global_slack_online")))
        throw std::invalid_argument("priority_key '" + scheduling.priority_key + "' requires priority_dequeue with a global slack strategy");
    if (!scheduling.strategyPriority() && routing.soft_claim.enabled)
        throw std::invalid_argument("priority_source '" + scheduling.priority_source + "' is not supported with soft claim");
    if (routing.reroute_retransmissions &&
        (runtime.routing_mode != RoutingMode::ENTRY_SWITCH || routing.network_decision == "none" ||
         routing.soft_claim.enabled))
        throw std::invalid_argument("routing.reroute_retransmissions requires ENTRY_SWITCH with a network decision "
                                    "and no soft claim");
    if (routing.live_packets != "none" && routing.live_packets != "retransmissions" && routing.live_packets != "all")
        throw std::invalid_argument("Unsupported routing.live_packets '" + routing.live_packets + "'");
    if (routing.dag_ways != "none" && routing.dag_ways != "finish" && routing.dag_ways != "size")
        throw std::invalid_argument("Unsupported routing.dag_ways '" + routing.dag_ways + "'");
    if (routing.dag_move && routing.dag_ways == "none") throw std::invalid_argument("routing.dag_move requires dag_ways");
    if (routing.dag_ways != "none" && (!scheduling.priority_dequeue || !routing.reroute_retransmissions || routing.live_packets != "none" ||
        (scheduling.strategyPriority() && scheduling.priority_key != "latest_finish")))
        throw std::invalid_argument("routing.dag_ways requires priority_dequeue with scores that are deadlines, reroute_retransmissions and no live_packets");
    if (routing.live_hops != "add" && routing.live_hops != "multiply")
        throw std::invalid_argument("Unsupported routing.live_hops '" + routing.live_hops + "'");
    if (routing.live_queue != "ahead" && (routing.live_queue != "whole" || routing.live_packets == "none"))
        throw std::invalid_argument("routing.live_queue must be ahead, or whole with live_packets");
    if (routing.traffic_plan && (!routing.liveAll() || runtime.granularity != Granularity::Flow))
        throw std::invalid_argument("routing.traffic_plan requires live_packets all and granularity flow");
    if (routing.plan_scope != "job" && ((routing.plan_scope != "sending" && routing.plan_scope != "phase") || !routing.traffic_plan))
        throw std::invalid_argument("routing.plan_scope must be job, or sending or phase with traffic_plan");
    if (!(routing.plan_delay_us >= 0) || (routing.plan_delay_us > 0 && routing.plan_scope != "sending"))
        throw std::invalid_argument("routing.plan_delay_us must not be negative and requires plan_scope sending");
    if (routing.live_packets != "none" && !routing.reroute_retransmissions)
        throw std::invalid_argument("routing.live_packets requires reroute_retransmissions");
    if (!logging.rtx_diagnosis.empty() &&
        (runtime.routing_mode != RoutingMode::ENTRY_SWITCH || !logging.rtx_diagnosis_window_us ||
         !logging.rtx_diagnosis_sample))
        throw std::invalid_argument("logging.rtx_diagnosis requires ENTRY_SWITCH, a positive window and sample");
    if (runtime.routing_mode != RoutingMode::SOURCE && runtime.routing_mode != RoutingMode::ENTRY_SWITCH)
        throw std::invalid_argument("Unsupported runtime routing_mode");
    if (runtime.mode == Mode::Transparent && runtime.routing_mode == RoutingMode::ENTRY_SWITCH)
        throw std::invalid_argument("ENTRY_SWITCH requires runtime.mode 'label'");
    if (runtime.mode != Mode::Label && runtime.mode != Mode::Transparent) {
        throw std::invalid_argument("Unsupported runtime mode");
    }
    if (runtime.mode == Mode::Transparent && routing.network_decision != "none") {
        throw std::invalid_argument("runtime.mode 'transparent' requires routing.network_decision = 'none'");
    }
    granularityName(runtime.granularity);
    if (runtime.granularity == Granularity::Flow && messagelet.size_bytes != 0) {
        throw std::invalid_argument("runtime.granularity 'flow' requires messagelet.size_bytes = 0");
    }
    if (runtime.granularity == Granularity::Messagelet && messagelet.size_bytes == 0) {
        throw std::invalid_argument("runtime.granularity 'messagelet' requires messagelet.size_bytes > 0");
    }
    if (runtime.granularity == Granularity::Packet && messagelet.size_bytes != 0) {
        throw std::invalid_argument("runtime.granularity 'packet' requires messagelet.size_bytes = 0");
    }
    if (routing.network_decision != "none" && routing.network_decision != "ugal_l" &&
        routing.network_decision != "commitment_aware_ugal") {
        throw std::invalid_argument("Unsupported network decision strategy '" +
                                    routing.network_decision + "'");
    }
    if (routing.valiant_candidates && routing.network_decision != "commitment_aware_ugal")
        throw std::invalid_argument("routing.valiant_candidates requires commitment_aware_ugal");
    if (routing.valiant_candidates && routing.soft_claim.enabled)
        throw std::invalid_argument("routing.valiant_candidates is not supported with soft claim, "
                                    "whose demand preview uses the native candidate");
    if (!std::isfinite(routing.commitment_alpha) || routing.commitment_alpha < 0) {
        throw std::invalid_argument("routing.commitment_alpha must be finite and nonnegative");
    }
    if (!std::isfinite(routing.softClaimBeta()) || routing.softClaimBeta() < 0)
        throw std::invalid_argument("routing.soft_claim.beta must be finite and nonnegative");
    if (routing.default_route != "minimum") {
        throw std::invalid_argument("Unsupported default messagelet route '" +
                                    routing.default_route + "'");
    }
}

const char* MessageletConfig::granularityName(Granularity granularity) {
    switch (granularity) {
        case Granularity::Flow: return "flow";
        case Granularity::Messagelet: return "messagelet";
        case Granularity::Packet: return "packet";
    }
    throw std::invalid_argument("Unsupported runtime granularity");
}
