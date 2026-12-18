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
    } logging;

    struct SchedulingSettings {
        bool priority_dequeue = false;
    } scheduling;

    struct EstimationSettings {
        // "incremental" (default) maintains global_slack_online estimates from
        // progress/FCT changes; "full" recomputes changed weak components, as
        // the frozen Exp9 implementation did. Other priority strategies have
        // only their original implementation and ignore this setting.
        std::string implementation = "incremental";
        bool incremental() const { return implementation == "incremental"; }
    } estimation;

    static MessageletConfig loadFromFile(const std::string& filename);
    static const char* granularityName(Granularity granularity);
    void validate() const;
};

#endif // MESSAGELET_CONFIG_H
