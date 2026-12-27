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
        std::string priority_source = "strategy";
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
        // "oldest_flow": the flow that started first among those allowed to send. A packet in
        // transmission is not interrupted; control packets keep their share.
        std::string nic_order = "round_robin";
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

    static MessageletConfig loadFromFile(const std::string& filename);
    static const char* granularityName(Granularity granularity);
    void validate() const;
};

#endif // MESSAGELET_CONFIG_H
