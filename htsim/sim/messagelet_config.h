#ifndef MESSAGELET_CONFIG_H
#define MESSAGELET_CONFIG_H

#include <cstdint>
#include <string>
#include <optional>

struct MessageletConfig {
    static constexpr uint32_t kSchemaVersion = 1;

    enum class Granularity { Flow, Messagelet, Packet };
    enum class Mode { Label, Transparent };
    enum class RoutingMode { SOURCE, ENTRY_SWITCH };

    struct RuntimeSettings {
        // Transparent mode bypasses runtime routing and granularity handling.
        Mode mode = Mode::Label;
        Granularity granularity = Granularity::Flow;
        // Must match the Dragonfly switch strategy for ENTRY_SWITCH.
        RoutingMode routing_mode = RoutingMode::SOURCE;
        std::optional<uint64_t> dag_id; // defaults to the workload ID, or zero for legacy metadata
    } runtime;

    struct MessageletSettings {
        // Positive only in messagelet mode. Legacy configs infer flow mode
        // from zero; explicit packet mode uses the transport packet size.
        uint64_t size_bytes = 0;
    } messagelet;

    struct RoutingSettings {
        std::string default_route = "minimum";
        std::string network_decision = "none";
        double commitment_alpha = 1.0;
        // Non-minimal global egresses compared by commitment_aware_ugal between
        // groups; 0 keeps HTSim's single sampled Valiant candidate (see
        // DragonflySwitch::egressUgalDecision).
        uint32_t valiant_candidates = 0;
        struct SoftClaimSettings {
            bool enabled = false;
            std::string policy = "dag_priority";
            std::string priority = "global_slack";
            // Unset follows commitment_alpha, including programmatic changes.
            std::optional<double> beta;
        } soft_claim;
        // Route every retransmitted copy with a fresh decision at the entry switch instead of
        // reusing its messagelet's path. Part of the main scheme since Exp10.3; off by default
        // so that earlier configurations keep their behaviour.
        bool reroute_retransmissions = false;
        // Way of a flow from what the DAG knows: its size, and its score read as a deadline (minus the latest
        // finish in ns, so with scheduling.priority_key "latest_finish", or any priority_source but "strategy": only
        // the order of the scores counts). Every link of the own group serves
        // earlier deadlines first, hence the flows assigned to it, their bytes to come and their deadlines
        // tell when each of them arrives. "none"; "finish": the way on which this flow arrives first, if it waits
        // for the flows with an earlier or equal deadline only; "size": the control of "finish" that waits for
        // every flow, so sizes choose the way and deadlines only the order in queues. Retransmitted copies
        // choose for themselves. Reads the own group only; replaces the cost of network_decision.
        std::string dag_ways = "none";
        // The rest of a flow changes to another way at any of its packets, if it arrives earlier there by more
        // than the time to send one packet.
        bool dag_move = false;
        // Data packets that ignore the cost of network_decision and take the way whose fullest queue is
        // shortest at this moment (DragonflySwitch::liveWay). "none"; "retransmissions": first copies
        // keep the path of their messagelet; "all": every packet chooses for itself, so nothing is
        // committed. Scores stay one per messagelet. The choice reads the queues of its own group, which
        // the group's GRA collects, and never those of another group.
        std::string live_packets = "none";
        // Cost of a way, F = its fullest queue. "add": F + the way's own delay (links, switches and sending the
        // packet once per hop, as bytes at link rate). "multiply": F * hops + that delay, with UGAL's guard
        // against detours that use up more links than they relieve.
        std::string live_hops = "add";
        // What the fullest queue of a way counts. "ahead": the bytes served before this packet, by the scores.
        // "whole": all bytes. Those behind the packet are what it delays, and as an urgent packet is served first
        // anyway, counting them keeps it from pushing into a long queue.
        std::string live_queue = "ahead";
        // Follow a plan made from the computation graph and the placement (traffic_plan.h): the share of each way that
        // spreads the bytes of the whole workload over the network. The bytes that all flows from one switch to
        // another have sent on a way beyond its share count as waiting there. That stands for the links of other groups,
        // whose queues are never read.
        bool traffic_plan = false;
        // What the plan is for, see TrafficPlanner. "job": everything that the static graph sends, once before the start.
        // "sending": what is being sent now, from the execution progress, again whenever a stretch of communication
        // begins or ends. "phase": a control without execution progress, one plan before the start for every stretch.
        std::string plan_scope = "job";
        // Not a setting of the scheme but a property of the simulated GRA: how long it takes to make a plan while the
        // job runs. Packets follow the last plan until then. "sending" only.
        double plan_delay_us = 0;
        bool liveAll() const { return live_packets == "all"; }
        bool live(bool retransmitted) const {
            return liveAll() || (retransmitted && live_packets == "retransmissions");
        }
        double softClaimBeta() const { return soft_claim.beta.value_or(commitment_alpha); }
    } routing;

    struct LoggingSettings {
        bool trace_decisions = false;
        // Per-packet gra_events.csv. Unset follows trace_decisions. Off is
        // useful for large runs: CsvMetric keeps every row in memory until exit.
        std::optional<bool> gra_events;
        bool graEvents() const { return gra_events.value_or(trace_decisions); }
        // Optional output files, relative to the working directory; empty = off.
        // priority_history: one row per committed service priority, flushed as written.
        std::string priority_history;
        // queue_service: per queue data-service, trim and drop counts, written at exit.
        std::string queue_service;
        // retransmissions: one row per completed flow, retransmissions by cause.
        std::string retransmissions;
        // rtx_diagnosis: file prefix of the aggregated trim/retransmission diagnosis (rtx_diagnosis.h),
        // with its time window and the "every n-th GOAL flow" sample of the full event log.
        std::string rtx_diagnosis;
        // nic_wait: one row per completed flow, how often and how long it queued for its sender NIC.
        std::string nic_wait;
        uint32_t rtx_diagnosis_window_us = 100;
        uint32_t rtx_diagnosis_sample = 2000;
    } logging;

    struct SchedulingSettings {
        bool priority_dequeue = false;
        // Interventions for diagnosis. "random" gives each flow a fixed pseudo-random score that
        // ignores the DAG, "flow_start" serves the flow that started first, "file" reads the score of
        // every flow from priority_file, one "<flow ID> <score>" per line, a higher score first (one DAG
        // only); "strategy" uses routing.soft_claim.priority.
        // "static_graph" is a scheme, not a diagnosis: the flow with the longest work after it on the static
        // computation graph, of equal ones the flow that started first. No execution progress and no estimate;
        // one DAG only.
        std::string priority_source = "strategy";
        // The "work after a flow" of "static_graph" and of nic_order "tail". "path": the longest path. "nic": the graph
        // listed backwards with one flow at a time per sender and receiver, so a NIC with many flows counts as busy
        // for all of them; flows that the graph leaves equal tie. Needs static_graph.
        std::string static_work = "path";
        // Execution progress in the "static_graph" order of the switches: a kind of communication counts for as long as it
        // was measured to take, relative to the fastest one. Updated when that has changed by more than this part for some
        // kind (0.4 = 40%). 0: the static graph alone. The GRA knows the progress; the sender NICs (nic_order "tail") keep the static order.
        // Needs static_work "nic". See MeasuredWork.
        double speed_evidence = 0;
        std::string priority_file;
        // What a unit's score freezes. "slack": its relative slack at the decision, which does not
        // shrink while its packets wait. "remaining_path": the predicted longest path from the decision
        // through this unit to the end of the DAG. At any one moment the units of a DAG differ in slack
        // only by this length, so the frozen values stay comparable however long packets have waited,
        // but only while the predictions do not move. "latest_finish": the latest time at which the unit
        // can finish without delaying the predicted end of the DAG. A shift common to all predictions
        // cancels, and the unit's own predicted FCT, which is mostly past queueing, does not enter.
        // Both keys support a single DAG.
        std::string priority_key = "slack";
        bool slackKey() const { return priority_key == "slack"; }
        // Congestion control sees the delay the packet would have had with FIFO queues.
        bool fifo_delay_feedback = false;
        bool strategyPriority() const { return priority_source == "strategy"; }
        // Which waiting flow a sender NIC serves next. "round_robin": one packet per flow in turn.
        // "oldest_flow": the flow that started first among those allowed to send; flows that started together
        // still take turns. "oldest_serial": the same, one after the other. "tail": the one with the
        // longest work after it on the static computation graph, then as "oldest_serial"; a host knows that graph
        // but no execution progress. "deadline": the score of priority_source "strategy" instead, which needs the
        // progress known to the GRA, so a bound and not a scheme. "tail" also works with "static_graph"; with other
        // sources both treat all flows as equal. More controls: "random", a fixed random rank per flow, and
        // "oldest_random", the oldest flow, of those that started together a random one.
        // A packet in transmission is not interrupted; control packets keep their share.
        std::string nic_order = "round_robin";
        // How a sender NIC serves flows that tie in nic_order, that is, equal ones that started together.
        // "default": as nic_order says. "destination": those to different hosts take turns, those to one host go
        // one after the other; needs no graph. For nic_order "oldest_flow" and "tail".
        std::string nic_ties = "default";
        // Which data packet a full switch queue trims, with priority_dequeue. "newest": the arriving or the
        // newest waiting one, whatever their scores. "least_urgent": the one that would be served last,
        // the arriving packet included. "random": any of them, a control that also frees slots but
        // ignores the scores.
        std::string trim_victim = "newest";
    } scheduling;

    struct EstimationSettings {
        // "incremental" (default) maintains global_slack_online estimates from
        // progress/FCT changes; "full" recomputes changed weak components, as
        // the frozen Exp9 implementation did. Other priority strategies have
        // only their original implementation and ignore this setting.
        std::string implementation = "incremental";
        bool incremental() const { return implementation == "incremental"; }
        // Predicted FCT of a flow whose position in its collective has not completed before. "nominal": payload
        // over link rate, without queueing. "size_class": the recent FCTs of flows of the same size.
        std::string cold_start = "nominal";
        bool sizeClass() const { return cold_start == "size_class"; }
    } estimation;

    struct ComputeSettings {
        // Diagnosis only, no real system can do this. A merge is a calculation that waits for one receive and
        // nothing else, is all that this receive releases, and has the same rank and CPU. true: a merge starts
        // as soon as it is ready and does not occupy its CPU; its length and all other operations keep their rules.
        bool merge_off_lane = false;
    } compute;

    static MessageletConfig loadFromFile(const std::string& filename);
    static const char* granularityName(Granularity granularity);
    void validate() const;
};

#endif // MESSAGELET_CONFIG_H
