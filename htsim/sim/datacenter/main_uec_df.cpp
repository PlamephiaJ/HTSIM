// -*- c-basic-offset: 4; indent-tabs-mode: nil -*-
// #include "config.h"
#include <math.h>
#include <string.h>
#include <unistd.h>
#include <list>
#include <sstream>
#include <memory>
#include <charconv>
#include <filesystem>

#include "clock.h"
#include "compositequeue.h"
#include "connection_matrix.h"
#include "data_collector.h"
#include "eventlist.h"
#include "logfile.h"
#include "main.h"
#include "network.h"
#include "oversubscribed_cc.h"
#include "pciemodel.h"
#include "pipe.h"
#include "topology.h"
#include "uec.h"
#include "uec_logger.h"
#include "uec_mp.h"

#include "atlahs_dragonfly_api.h"
#include "messagelet_runtime.h"
#include "logsim-interface.h"
#include "dragonfly_switch.h"
#include "dragonfly_topology.h"

EventList& eventlist = EventList::getTheEventList();

int main(int argc, char** argv) {
    Clock c(timeFromSec(5 / 100.), eventlist);

    uint32_t seed = 13;
    uint32_t routing_seed = 33;

    enum LoadBalancing_Algo { BITMAP, REPS, REPS_LEGACY, OBLIVIOUS, MIXED, ECMP };

    // Commandline Arguments
    DragonflySwitch::RoutingStrategy routing_strategy = DragonflySwitch::MINIMAL;
    LoadBalancing_Algo load_balancing_algo = MIXED;
    UecMpSource::Strategy source_lb_strategy = UecMpSource::Strategy::RANDOM;
    UecMpSource::SpritzConfig spritz_config;
    std::string source_lb_name = "RANDOM";
    std::string topo_base_path, tm_file, goal_filename;
    std::string host_table_base_path;
    std::string messagelet_config_file;
    std::string routing_config_file;
    std::string flow_metadata_file;
    std::string rank_placement_file;
    uint32_t end_time = 1000000; // us; 0 = run until the event list empties
    std::string goal_rank_mapping = "auto";
    mem_b cwnd_b = 0;
    mem_b queuesize = 88;  // Dragonfly default (1x BDP)

    bool receiver_driven_cc = false;
    bool sender_driven_cc = true;

    uint32_t path_entropy_size = 64;

    int i = 1;
    while (i < argc) {
        if (!strcmp(argv[i], "-seed") || !strcmp(argv[i], "-routing_seed")) {
            if (i + 1 >= argc)
                throw std::invalid_argument("Missing value for seed option");
            const bool routing = !strcmp(argv[i], "-routing_seed");
            const char* value = argv[++i];
            uint32_t parsed = 0;
            const auto result = std::from_chars(value, value + strlen(value), parsed);
            if (result.ec != std::errc{} || result.ptr != value + strlen(value))
                throw std::invalid_argument("Seed must be an unsigned 32-bit integer");
            (routing ? routing_seed : seed) = parsed;
        } else if (!strcmp(argv[i], "-goal_G")) {
            throw std::invalid_argument(
                "-goal_G has been removed: UEC NIC and links model send bandwidth");
        } else if (!strcmp(argv[i], "-basepath")) {
            topo_base_path = argv[i + 1];
            i++;
        } else if (!strcmp(argv[i], "-topo")) {
            topo_base_path = argv[i + 1];
            i++;
        } else if (!strcmp(argv[i], "-routing")) {
            if (!strcmp(argv[i + 1], "MINIMAL")) {
                routing_strategy = DragonflySwitch::MINIMAL;
            } else if (!strcmp(argv[i + 1], "VALIANT")) {
                routing_strategy = DragonflySwitch::VALIANT;
            } else if (!strcmp(argv[i + 1], "UGAL_L")) {
                routing_strategy = DragonflySwitch::UGAL_L;
            } else if (!strcmp(argv[i + 1], "UGAL_G")) {
                routing_strategy = DragonflySwitch::UGAL_G;
            } else if (!strcmp(argv[i + 1], "SOURCE")) {
                routing_strategy = DragonflySwitch::SOURCE;
            } else if (!strcmp(argv[i + 1], "ENTRY_SWITCH")) {
                routing_strategy = DragonflySwitch::ENTRY_SWITCH;
            } else {
                throw std::logic_error("Routing strategy not recognized");
            }
            i++;
        } else if (!strcmp(argv[i], "-host_table_basepath")) {
            host_table_base_path = argv[i + 1];
            i++;
        } else if (!strcmp(argv[i], "-messagelet_config")) {
            messagelet_config_file = argv[i + 1];
            i++;
        } else if (!strcmp(argv[i], "-routing_config")) {
            routing_config_file = argv[i + 1];
            i++;
        } else if (!strcmp(argv[i], "-flow_metadata")) {
            flow_metadata_file = argv[i + 1];
            i++;
        } else if (!strcmp(argv[i], "-end_time_us")) {
            const auto value = std::stoull(argv[i + 1]);
            if (value > UINT32_MAX) throw std::invalid_argument("-end_time_us exceeds 32 bits");
            end_time = static_cast<uint32_t>(value);
            i++;
        } else if (!strcmp(argv[i], "-goal_rank_mapping")) {
            goal_rank_mapping = argv[i + 1];
            if (goal_rank_mapping != "auto" && goal_rank_mapping != "unique-nic" &&
                goal_rank_mapping != "gpu-rank")
                throw std::invalid_argument("-goal_rank_mapping must be auto, unique-nic or gpu-rank");
            i++;
        } else if (!strcmp(argv[i], "-rank_placement")) {
            rank_placement_file = argv[i + 1];
            i++;
        } else if (!strcmp(argv[i], "-sender_cc_only")) {
            UecSrc::_sender_based_cc = true;
            UecSrc::_receiver_based_cc = false;
            UecSink::_oversubscribed_cc = false;
            sender_driven_cc = true;
            receiver_driven_cc = false;
        } else if (!strcmp(argv[i], "-receiver_cc_only")) {
            UecSrc::_sender_based_cc = false;
            UecSrc::_receiver_based_cc = true;
            UecSink::_oversubscribed_cc = false;
            sender_driven_cc = false;
            receiver_driven_cc = true;
        } else if (!strcmp(argv[i], "-sender_cc")) {
            UecSrc::_sender_based_cc = true;
            sender_driven_cc = true;
        } else if (!strcmp(argv[i], "-receiver_cc")) {
            UecSrc::_receiver_based_cc = true;
            receiver_driven_cc = true;
        } else if (!strcmp(argv[i], "-sender_cc_algo")) {
            UecSrc::_sender_based_cc = true;
            sender_driven_cc = true;
            if (!strcmp(argv[i + 1], "dctcp"))
                UecSrc::_sender_cc_algo = UecSrc::DCTCP;
            else if (!strcmp(argv[i + 1], "nscc"))
                UecSrc::_sender_cc_algo = UecSrc::NSCC;
            else if (!strcmp(argv[i + 1], "constant"))
                UecSrc::_sender_cc_algo = UecSrc::CONSTANT;
            else
                throw std::logic_error("CC not recognized");
            i++;
        } else if (!strcmp(argv[i], "-CC")) {
            UecSrc::_sender_based_cc = true;
            sender_driven_cc = true;
            if (!strcmp(argv[i + 1], "NONE")) {
                UecSrc::_sender_cc_algo = UecSrc::CONSTANT;
            } else if (!strcmp(argv[i + 1], "DCTCP")) {
                UecSrc::_sender_cc_algo = UecSrc::DCTCP;
            } else if (!strcmp(argv[i + 1], "NSCC") || !strcmp(argv[i + 1], "SMARTT") ||
                       !strcmp(argv[i + 1], "SMARTT_ECN") ||
                       !strcmp(argv[i + 1], "SMARTT_ECN_SIMPLE")) {
                UecSrc::_sender_cc_algo = UecSrc::NSCC;
            } else if (!strcmp(argv[i + 1], "EQDS") || !strcmp(argv[i + 1], "EQDS_OS")) {
                UecSrc::_sender_based_cc = false;
                UecSrc::_receiver_based_cc = true;
                UecSink::_oversubscribed_cc = !strcmp(argv[i + 1], "EQDS_OS");
                sender_driven_cc = false;
                receiver_driven_cc = true;
                UecSrc::_sender_cc_algo = UecSrc::CONSTANT;
            } else {
                throw std::logic_error("CC not recognized");
            }
            i++;
        } else if (!strcmp(argv[i], "-LB")) {
            if (!strcmp(argv[i + 1], "ECMP")) {
                source_lb_strategy = UecMpSource::Strategy::ECMP;
            } else if (!strcmp(argv[i + 1], "OPS")) {
                source_lb_strategy = UecMpSource::Strategy::OPS;
            } else if (!strcmp(argv[i + 1], "FLICR")) {
                source_lb_strategy = UecMpSource::Strategy::FLICR;
            } else if (!strcmp(argv[i + 1], "FLOW_V1") || !strcmp(argv[i + 1], "SCOUT") ||
                       !strcmp(argv[i + 1], "SPRITZ_SCOUT")) {
                source_lb_strategy = UecMpSource::Strategy::FLOW_V1;
            } else if (!strcmp(argv[i + 1], "FLOW_V2") || !strcmp(argv[i + 1], "SPRAY") ||
                       !strcmp(argv[i + 1], "SPRITZ_SPRAY")) {
                source_lb_strategy = UecMpSource::Strategy::FLOW_V2;
            } else {
                throw std::logic_error("LB not recognized");
            }
            source_lb_name = argv[i + 1];
            i++;
        } else if (!strcmp(argv[i], "-load_balancing_algo")) {
            if (!strcmp(argv[i + 1], "bitmap"))
                load_balancing_algo = BITMAP;
            else if (!strcmp(argv[i + 1], "reps"))
                load_balancing_algo = REPS;
            else if (!strcmp(argv[i + 1], "reps_legacy"))
                load_balancing_algo = REPS_LEGACY;
            else if (!strcmp(argv[i + 1], "oblivious"))
                load_balancing_algo = OBLIVIOUS;
            else if (!strcmp(argv[i + 1], "mixed"))
                load_balancing_algo = MIXED;
            else if (!strcmp(argv[i + 1], "ecmp"))
                load_balancing_algo = ECMP;
            else
                throw std::logic_error("LB not recognized");
            i++;
        } else if (!strcmp(argv[i], "-paths")) {
            path_entropy_size = std::stoi(argv[i + 1]);
            i++;
        } else if (!strcmp(argv[i], "-tm")) {
            tm_file = argv[i + 1];
            i++;
        } else if (!strcmp(argv[i], "-goal")) {
            goal_filename = argv[i + 1];
            i++;
        } else if (!strcmp(argv[i], "-cwnd")) {
            cwnd_b = (mem_b)std::stoi(argv[i + 1]);
            i++;
        } else if (!strcmp(argv[i], "-min_rto_us")) {
            const auto value = std::stoul(argv[i + 1]);
            if (!value || value > 1000000) throw std::invalid_argument("-min_rto_us must be in [1, 1000000]");
            UecSrc::setMinRTO(static_cast<uint32_t>(value));
            i++;
        } else if (!strcmp(argv[i], "-q")) {
            queuesize = (mem_b)std::stoi(argv[i + 1]);
            i++;
        } else if (!strcmp(argv[i], "-p")) {
            // Accepted for compatibility with the Spritz artifact scripts. The topology file
            // remains the source of truth for hosts-per-switch in this port.
            i++;
        } else if (!strcmp(argv[i], "-fail-percentage")) {
            DragonflyTopology::_fail_percentage = std::stod(argv[i + 1]);
            i++;
        } else if (!strcmp(argv[i], "-fail-rate")) {
            DragonflyTopology::_fail_packet_rate = std::stoi(argv[i + 1]);
            i++;
        } else if (!strcmp(argv[i], "-flow-explore-threshold")) {
            spritz_config.explore_threshold = std::stoi(argv[i + 1]);
            i++;
        } else if (!strcmp(argv[i], "-flow-ecn-threshold")) {
            spritz_config.ecn_threshold = std::stoi(argv[i + 1]);
            i++;
        } else if (!strcmp(argv[i], "-flow-weight-scaling")) {
            spritz_config.weight_scaling = std::stoi(argv[i + 1]);
            i++;
        } else if (!strcmp(argv[i], "-flow-sort-insert")) {
            spritz_config.sort_buffer_insert = std::stoi(argv[i + 1]) != 0;
            i++;
        } else if (!strcmp(argv[i], "-flow-small-flows-bias")) {
            spritz_config.small_flows_bias = std::stoi(argv[i + 1]) != 0;
            i++;
        } else if (!strcmp(argv[i], "-flow-small-flows-threshold")) {
            spritz_config.small_flows_threshold = std::stoll(argv[i + 1]);
            i++;
        } else if (!strcmp(argv[i], "-flow-small-flows-weight")) {
            spritz_config.small_flows_weight = std::stod(argv[i + 1]);
            i++;
        } else {
            throw std::logic_error("Argument not recognized");
        }
        i++;
    }

    srand(seed);
    srandom(seed);
    DragonflySwitch::set_routing_seed(routing_seed);

    // Fixed Parameters
    queue_type qt = COMPOSITE;

    int packet_size = 4160;
    uint32_t ports = 1;

    bool trim_disable = false;
    uint16_t trim_size = 64;

    bool ecn = true;
    mem_b ecn_low = 0.2 * queuesize;
    mem_b ecn_high = 0.8 * queuesize;

    assert(trim_size >= 64 && trim_size <= (uint32_t)packet_size);

    Packet::set_packet_size(packet_size);
    queuesize = memFromPkt(queuesize);

    if (ecn) {
        ecn_low = memFromPkt(ecn_low);
        ecn_high = memFromPkt(ecn_high);
        DragonflyTopology::set_ecn(ecn, ecn_low, ecn_high);
    }

    eventlist.setEndtime(timeFromUs(end_time));

    // Logging
    bool log_sink = false;
    bool log_nic = false;
    bool log_flow_events = false;
    bool log_traffic = false;
    bool log_queue_usage = false;

    simtime_picosec logtime = timeFromMs(0.25);

    Logfile logfile("logout.dat", eventlist);
    logfile.setStartTime(timeFromSec(0));

    UecSinkLoggerSampling* sink_logger = NULL;
    if (log_sink) {
        sink_logger = new UecSinkLoggerSampling(logtime, eventlist);
        logfile.addLogger(*sink_logger);
    }
    NicLoggerSampling* nic_logger = NULL;
    if (log_nic) {
        nic_logger = new NicLoggerSampling(logtime, eventlist);
        logfile.addLogger(*nic_logger);
    }
    TrafficLoggerSimple* traffic_logger = NULL;
    if (log_traffic) {
        traffic_logger = new TrafficLoggerSimple();
        logfile.addLogger(*traffic_logger);
    }
    FlowEventLoggerSimple* event_logger = NULL;
    if (log_flow_events) {
        event_logger = new FlowEventLoggerSimple();
        logfile.addLogger(*event_logger);
    }

    QueueLoggerFactory* qlf = 0;
    if (log_queue_usage) {
        qlf = new QueueLoggerFactory(&logfile, QueueLoggerFactory::LOGGER_EMPTY, eventlist);
        qlf->set_sample_period(timeFromUs(10.0));
    }

    if (!routing_config_file.empty() &&
        (routing_strategy != DragonflySwitch::SOURCE || goal_filename.empty())) {
        throw std::logic_error("-routing_config requires -routing SOURCE and -goal");
    }
    if (routing_strategy == DragonflySwitch::ENTRY_SWITCH &&
        (goal_filename.empty() || messagelet_config_file.empty()))
        throw std::logic_error("-routing ENTRY_SWITCH requires -goal and -messagelet_config");
    if (!messagelet_config_file.empty()) {
        const auto config = MessageletConfig::loadFromFile(messagelet_config_file);
        const bool entry = config.runtime.routing_mode == MessageletConfig::RoutingMode::ENTRY_SWITCH;
        if (entry != (routing_strategy == DragonflySwitch::ENTRY_SWITCH))
            throw std::logic_error("runtime.routing_mode and -routing must agree on ENTRY_SWITCH");
        if (config.runtime.mode == MessageletConfig::Mode::Transparent &&
            (routing_strategy == DragonflySwitch::SOURCE || entry || goal_filename.empty())) {
            throw std::logic_error("Transparent runtime requires -goal and switch routing MINIMAL, VALIANT, UGAL_L or UGAL_G");
        }
        if (!config.logging.priority_history.empty())
            GroupRoutingAgent::openPriorityHistory(config.logging.priority_history);
        if (!config.logging.queue_service.empty())
            CompositeQueue::enableServiceAudit(config.logging.queue_service);
        if (!config.logging.retransmissions.empty())
            UecSrc::enableRetransmissionLog(config.logging.retransmissions);
        if (!config.logging.nic_wait.empty())
            UecSrc::enableNicWaitLog(config.logging.nic_wait);
        if (!config.scheduling.priority_file.empty())
            DragonflySwitch::loadFlowScores(config.scheduling.priority_file);
        UecNIC::_oldest_flow_first = config.scheduling.nic_order != "round_robin";
        if (config.scheduling.nic_order == "random") UecNIC::_score = UecNIC::Score::RANDOM;
        if (config.scheduling.nic_order == "oldest_random") UecNIC::_score = UecNIC::Score::OLDEST_RANDOM;
        UecNIC::_ties_by_destination = config.scheduling.nic_ties == "destination";
        if ((config.scheduling.nic_order == "tail" && config.scheduling.priority_source == "static_graph") ||
            ((config.scheduling.nic_order == "tail" || config.scheduling.nic_order == "deadline") &&
             config.scheduling.strategyPriority()))
            UecNIC::_score = UecNIC::Score::GRAPH;
        UecNIC::_serial_ties = config.scheduling.nic_order == "oldest_serial" || config.scheduling.nic_order == "tail" ||
            config.scheduling.nic_order == "deadline";
        LogSimInterface::merge_off_lane = config.compute.merge_off_lane;
        if (config.scheduling.trim_victim == "least_urgent")
            CompositeQueue::setTrimVictim(CompositeQueue::TrimVictim::LEAST_URGENT);
        else if (config.scheduling.trim_victim == "random")
            CompositeQueue::setTrimVictim(CompositeQueue::TrimVictim::RANDOM);
        if (!config.logging.rtx_diagnosis.empty())
            RtxDiagnosis::enable(config.logging.rtx_diagnosis, config.logging.rtx_diagnosis_window_us,
                                 config.logging.rtx_diagnosis_sample);
        if (config.scheduling.fifo_delay_feedback) UecSrc::_fifo_delay_feedback = true;
        if (RtxDiagnosis::get() || UecSrc::_fifo_delay_feedback) CompositeQueue::enableWaitTracking();
        if (config.routing.network_decision != "none" &&
            ((routing_strategy != DragonflySwitch::SOURCE && !entry) || goal_filename.empty())) {
            throw std::logic_error("Messagelet network decision requires -routing SOURCE and -goal, or -routing ENTRY_SWITCH with runtime.routing_mode ENTRY_SWITCH");
        }
    }

    // Topology
    DragonflySwitch::set_config(routing_strategy, trim_disable, trim_size);
    DragonflyTopology* topo = new DragonflyTopology(qt, queuesize, qlf, &eventlist);
    topo->load_topology(topo_base_path);

    if ((routing_strategy == DragonflySwitch::SOURCE || routing_strategy == DragonflySwitch::ENTRY_SWITCH) &&
        topo->get_a() * uint64_t{topo->get_no_groups()} > 32768) {
        throw std::logic_error("SOURCE routing supports at most 32768 switches");
    }

    if (routing_strategy == DragonflySwitch::SOURCE && goal_filename.empty()) {
        if (host_table_base_path.empty())
            host_table_base_path = topo_base_path;
        UecSink::setHostTablePath(host_table_base_path);
        UecSink::setHostTableP(topo->get_p());
    }

    htsim::DataCollector& data_collector = htsim::DataCollector::get_instance();
    auto* seed_metric = data_collector.RegisterCsvMetric("randomSeeds", {"simulationSeed", "routingSeed"});
    seed_metric->LogData({std::to_string(seed), std::to_string(routing_seed)});
    htsim::CsvMetric* global_metric = data_collector.RegisterCsvMetric(
        "globalInfo", {"linkSpeedGbps", "linkDelayNs", "packetSizeBytes", "sackThresholdBytes",
                       "queueSizeBytes", "kMinBytes", "kMaxBytes", "routing", "sourceLB"});

    uint32_t no_hosts = topo->get_no_hosts();
    UecSrc::_global_node_count = no_hosts;

    simtime_picosec max_rtt = topo->get_max_rtt(routing_strategy, Packet::data_packet_size(),
                                                UecBasePacket::get_ack_size());
    linkspeed_bps linkspeed = topo->get_linkspeed();
    std::string link_latencies = topo->get_link_latencies();

    global_metric->LogData({std::to_string(speedAsGbps(linkspeed)), link_latencies,
                            std::to_string(Packet::data_packet_size()),
                            std::to_string(UecSink::_bytes_unacked_threshold),
                            std::to_string(queuesize), std::to_string(ecn_low),
                            std::to_string(ecn_high), std::to_string(routing_strategy),
                            source_lb_name});

    if (sender_driven_cc)
        UecSrc::initNsccParams(max_rtt, linkspeed, timeFromUs((uint32_t)0), -1, !trim_disable);

    if (!goal_filename.empty()) {
        AtlahsDragonflyApi* api = new AtlahsDragonflyApi();
        api->setRankPlacementTopology(topo->get_p(), topo->get_a(), topo->get_no_groups());
        if (goal_rank_mapping == "unique-nic")
            api->forceGoalRankMapping(AtlahsHtsimApi::GoalRankMapping::UniqueNic);
        else if (goal_rank_mapping == "gpu-rank")
            api->forceGoalRankMapping(AtlahsHtsimApi::GoalRankMapping::GpuRank);
        if (!rank_placement_file.empty()) {
            api->loadRankPlacement(rank_placement_file);
        }
        if (!messagelet_config_file.empty()) {
            api->getMessageletRuntime().loadConfig(messagelet_config_file);
        }
        if (flow_metadata_file.empty()) {
            auto candidate = std::filesystem::path(goal_filename).replace_extension(".meta.json");
            if (std::filesystem::is_regular_file(candidate)) flow_metadata_file = candidate.string();
        }
        if (!flow_metadata_file.empty()) api->getMessageletRuntime().loadFlowMetadata(flow_metadata_file);
        if (!routing_config_file.empty()) {
            api->getMessageletRuntime().loadRoutingConfig(routing_config_file);
        }
        api->setDragonflyTopology(topo);
        api->setMaxRtt(max_rtt);
        api->cwnd_b = cwnd_b;
        api->setEventList(&eventlist);
        api->setComputeEvent(new ComputeEvent(eventlist));
        api->setNullEvent(new NullEvent(eventlist));

        LogSimInterface* lgs =
            new LogSimInterface(nullptr, traffic_logger, eventlist, nullptr, nullptr);
        lgs->htsim_api = api;
        api->setLogSimInterface(lgs);
        lgs->set_protocol(UEC_PROTOCOL);

        api->linkspeed = linkspeed;
        api->total_nodes = no_hosts;
        api->print_stats_flows = LogSimInterface::print_stats_flows;

        switch (load_balancing_algo) {
            case BITMAP:
                api->setMultipathFactory([path_entropy_size]() {
                    return std::make_unique<UecMpBitmap>(path_entropy_size, UecSrc::_debug);
                });
                break;
            case REPS:
                api->setMultipathFactory([path_entropy_size, trim_disable]() {
                    return std::make_unique<UecMpReps>(
                        path_entropy_size, UecSrc::_debug, !trim_disable);
                });
                break;
            case REPS_LEGACY:
                api->setMultipathFactory([path_entropy_size]() {
                    return std::make_unique<UecMpRepsLegacy>(
                        path_entropy_size, UecSrc::_debug);
                });
                break;
            case OBLIVIOUS:
                api->setMultipathFactory([path_entropy_size]() {
                    return std::make_unique<UecMpOblivious>(
                        path_entropy_size, UecSrc::_debug);
                });
                break;
            case MIXED:
                api->setMultipathFactory([path_entropy_size]() {
                    return std::make_unique<UecMpMixed>(path_entropy_size, UecSrc::_debug);
                });
                break;
            case ECMP:
                api->setMultipathFactory([path_entropy_size]() {
                    return std::make_unique<UecMpEcmp>(path_entropy_size, UecSrc::_debug);
                });
                break;
        }

        double link_speed_bytes_per_sec = (linkspeed / 1000000000 * 1e9) / 8.0;
        api->htsim_G = 1e9 / link_speed_bytes_per_sec;

        api->Setup();
        start_lgs(goal_filename, *lgs);
        api->getMessageletRuntime().validateRoutingComplete();
        return 0;
    }

    ConnectionMatrix* conns = new ConnectionMatrix(no_hosts);

    if (!conns->load(tm_file.c_str()))
        throw std::logic_error("Could not load connection matrix file");

    if (conns->N != no_hosts)
        throw std::logic_error("Number of nodes mismatch");

    std::vector<std::unique_ptr<UecPullPacer>> pacers;
    std::vector<std::unique_ptr<UecNIC>> nics;
    std::vector<OversubscribedCC*> oversubscribed_ccs;

    for (size_t ix = 0; ix < no_hosts; ix++) {
        pacers.emplace_back(std::make_unique<UecPullPacer>(linkspeed, 0.99,
                                                           UecBasePacket::unquantize(UecSink::_credit_per_pull),
                                                           eventlist, ports));
        if (UecSink::_oversubscribed_cc)
            oversubscribed_ccs.push_back(new OversubscribedCC(eventlist, pacers[ix].get()));
        nics.emplace_back(std::make_unique<UecNIC>(ix, eventlist, linkspeed, ports));
        if (log_nic)
            nic_logger->monitorNic(nics[ix].get());
    }

    std::vector<UecSrc*> uec_srcs;
    std::map<flowid_t, std::pair<UecSrc*, UecSink*>> flowmap;

    std::vector<connection*>* all_conns = conns->getAllConnections();

    for (size_t c = 0; c < all_conns->size(); c++) {
        connection* crt = all_conns->at(c);

        int src = crt->src;
        int dest = crt->dst;

        std::unique_ptr<UecMultipath> mp = nullptr;
        if (routing_strategy == DragonflySwitch::SOURCE) {
            mp = std::make_unique<UecMpSource>(host_table_base_path, src, dest, topo->get_p(),
                                               source_lb_strategy, spritz_config, max_rtt,
                                               crt->size, UecSrc::_debug);
        } else if (load_balancing_algo == BITMAP) {
            mp = std::make_unique<UecMpBitmap>(path_entropy_size, UecSrc::_debug);
        } else if (load_balancing_algo == REPS) {
            mp = std::make_unique<UecMpReps>(path_entropy_size, UecSrc::_debug, !trim_disable);
        } else if (load_balancing_algo == REPS_LEGACY) {
            mp = std::make_unique<UecMpRepsLegacy>(path_entropy_size, UecSrc::_debug);
        } else if (load_balancing_algo == OBLIVIOUS) {
            mp = std::make_unique<UecMpOblivious>(path_entropy_size, UecSrc::_debug);
        } else if (load_balancing_algo == MIXED) {
            mp = std::make_unique<UecMpMixed>(path_entropy_size, UecSrc::_debug);
        } else if (load_balancing_algo == ECMP) {
            mp = std::make_unique<UecMpEcmp>(path_entropy_size, UecSrc::_debug);
        }

        UecSrc* uec_src = new UecSrc(traffic_logger, eventlist, std::move(mp), *nics.at(src), ports);

        if (receiver_driven_cc)
            uec_src->initRccc(cwnd_b, max_rtt);
        else
            uec_src->initNscc(cwnd_b, max_rtt);

        uec_srcs.push_back(uec_src);

        if (crt->size > 0)
            uec_src->setFlowSize(crt->size);

        uec_src->setSrc(src);
        uec_src->setDst(dest);
        uec_src->setName("Uec_" + ntoa(src) + "_" + ntoa(dest));

        if (log_flow_events)
            uec_src->logFlowEvents(*event_logger);

        logfile.writeName(*uec_src);

        UecSink* uec_snk;
        if (receiver_driven_cc)
            uec_snk = new UecSink(NULL, pacers[dest].get(), *nics.at(dest), ports);
        else
            uec_snk = new UecSink(NULL, linkspeed, 1.1,
                                  UecBasePacket::unquantize(UecSink::_credit_per_pull), eventlist,
                                  *nics.at(dest), ports);

        uec_snk->setSrc(src);
        uec_snk->setDst(dest);

        if (UecSink::_oversubscribed_cc)
            uec_snk->setOversubscribedCC(oversubscribed_ccs[dest]);

        ((DataReceiver*)uec_snk)->setName("Uec_sink_" + ntoa(src) + "_" + ntoa(dest));
        logfile.writeName(*(DataReceiver*)uec_snk);

        if (crt->flowid) {
            uec_src->setFlowId(crt->flowid);
            uec_snk->setFlowId(crt->flowid);
            assert(flowmap.find(crt->flowid) == flowmap.end());
            flowmap[crt->flowid] = {uec_src, uec_snk};
        }

        if (crt->trigger) {
            Trigger* trig = conns->getTrigger(crt->trigger, eventlist);
            trig->add_target(*uec_src);
        }

        if (crt->send_done_trigger) {
            Trigger* trig = conns->getTrigger(crt->send_done_trigger, eventlist);
            uec_src->setEndTrigger(*trig);
        }

        if (crt->recv_done_trigger) {
            Trigger* trig = conns->getTrigger(crt->recv_done_trigger, eventlist);
            uec_snk->setEndTrigger(*trig);
        }

        Route* srctotor = new Route();
        uint32_t src_switch = topo->get_host_switch(src);
        srctotor->push_back(topo->queues_host_switch[src][src_switch]);
        srctotor->push_back(topo->pipes_host_switch[src][src_switch]);
        srctotor->push_back(topo->queues_host_switch[src][src_switch]->getRemoteEndpoint());

        Route* dsttotor = new Route();
        uint32_t dst_switch = topo->get_host_switch(dest);
        dsttotor->push_back(topo->queues_host_switch[dest][dst_switch]);
        dsttotor->push_back(topo->pipes_host_switch[dest][dst_switch]);
        dsttotor->push_back(topo->queues_host_switch[dest][dst_switch]->getRemoteEndpoint());

        uint32_t p = 0;

        uec_src->connectPort(p, *srctotor, *dsttotor, *uec_snk, crt->start);

        topo->switches[src_switch]->addHostPort(src, uec_snk->flowId(), uec_src->getPort(p));
        topo->switches[dst_switch]->addHostPort(dest, uec_src->flowId(), uec_snk->getPort(p));

        if (log_sink)
            sink_logger->monitorSink(uec_snk);
    }

    Logged::dump_idmap();

    // Record the setup
    int pktsize = Packet::data_packet_size();
    logfile.write("# pktsize=" + ntoa(pktsize) + " bytes");
    logfile.write("# hostnicrate = " + ntoa(linkspeed / 1000000) + " Mbps");

    // Simulate
    cout << "Starting simulation" << endl;
    while (eventlist.doNextEvent()) {
        // Simulate
    }

    cout << "Done" << endl;
    int new_pkts = 0, rtx_pkts = 0, rts_pkts = 0, bounce_pkts = 0, ack_pkts = 0, nack_pkts = 0, pull_pkts = 0, sleek_pkts = 0;
    for (size_t ix = 0; ix < uec_srcs.size(); ix++) {
        const struct UecSrc::Stats& s = uec_srcs[ix]->stats();
        new_pkts += s.new_pkts_sent;
        rtx_pkts += s.rtx_pkts_sent;
        rts_pkts += s.rts_pkts_sent;
        bounce_pkts += s.bounces_received;
        ack_pkts += s.acks_received;
        nack_pkts += s.nacks_received;
        pull_pkts += s.pulls_received;
        sleek_pkts += s._sleek_counter;
    }
    cout << "New: " << new_pkts << " Rtx: " << rtx_pkts << " RTS: " << rts_pkts
         << " Bounced: " << bounce_pkts << " ACKs: " << ack_pkts << " NACKs: " << nack_pkts
         << " Pulls: " << pull_pkts << " sleek_pkts: " << sleek_pkts << endl;

    htsim::CsvMetric* packet_metric = data_collector.RegisterCsvMetric(
        "packetInfo", {"newPkts", "rtxPkts", "rtsPkts", "bouncePkts", "ackPkts", "nackPkts",
                       "pullPkts", "sleekPkts"});
    packet_metric->LogData({std::to_string(new_pkts), std::to_string(rtx_pkts),
                            std::to_string(rts_pkts), std::to_string(bounce_pkts),
                            std::to_string(ack_pkts), std::to_string(nack_pkts),
                            std::to_string(pull_pkts), std::to_string(sleek_pkts)});
}
