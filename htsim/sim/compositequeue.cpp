// -*- c-basic-offset: 4; indent-tabs-mode: nil -*-        
#include "compositequeue.h"
#include <cstdlib>
#include <iomanip>
#include <limits>
#include <math.h>
#include <iostream>
#include <sstream>
#include <iterator>
#include <stdexcept>
#include "uecpacket.h"
#include "data_collector.h"
#include "ecn.h"

static int global_queue_id=0;
#define DEBUG_QUEUE_ID -1 // set to queue ID to enable debugging

CompositeQueue::CompositeQueue(linkspeed_bps bitrate, mem_b maxsize, EventList& eventlist, 
                               QueueLogger* logger, uint16_t trim_size, bool disable_trim)
    : Queue(bitrate, maxsize, eventlist, logger)
{
    _disable_trim = disable_trim;
    _trim_size = trim_size;
    _ratio_high = 100000;
    _ratio_low = 1;
    _crt = 0;
    _num_headers = 0;
    _num_packets = 0;
    _num_acks = 0;
    _num_nacks = 0;
    _num_pulls = 0;
    _num_drops = 0;
    _num_stripped = 0;
    _num_bounced = 0;
    _ecn_minthresh = maxsize*2; // don't set ECN by default
    _ecn_maxthresh = maxsize*2; // don't set ECN by default
    _is_failing = false;
    _fail_rate = 0;
    _packet_count = 0;

    _return_to_sender = false;

    _queuesize_high = _queuesize_low = 0;
    _queuesize_high_watermark = 0;
    _serv = QUEUE_INVALID;
    stringstream ss;
    ss << "compqueue(" << bitrate/1000000 << "Mb/s," << maxsize << "bytes)";
    _nodename = ss.str();
    _queue_id = global_queue_id++;
    if (_queue_id == DEBUG_QUEUE_ID)
        cout << "queueid " << _queue_id << " bitrate " << bitrate/1000000 << "Mb/s," << endl;
}

void CompositeQueue::enablePriorityDequeue() {
    if (_serv != QUEUE_INVALID || !_enqueued_low.empty() || !_enqueued_high.empty())
        throw std::logic_error("Priority dequeue must be enabled before queue service starts");
    if (!_priority_data) _priority_data = std::make_unique<PriorityDataQueue>();
}

bool CompositeQueue::hasWaitingData() {
    return _priority_data ? !_priority_data->waiting.empty() : !_enqueued_low.empty();
}

std::optional<long double> CompositeQueue::servicePriority(const Packet& packet) {
    return packet.type() == UECDATA ? static_cast<const UecDataPacket&>(packet).service_priority() : std::nullopt;
}

void CompositeQueue::enqueueData(Packet* packet) {
    if (!_priority_data) {
        _enqueued_low.push(packet);
        return;
    }

    const auto priority = servicePriority(*packet);
    auto& data = *_priority_data;
    const auto arrival = data.next_arrival++;
    const auto inserted = data.waiting.emplace(PriorityDataQueue::Key{priority, arrival}, packet);
    data.arrivals.emplace(arrival, inserted.first);
}

bool CompositeQueue::_track_waits = false;

RtxDiagnosis::QueueState* CompositeQueue::diagnosis(const Packet& packet) {
    auto* log = RtxDiagnosis::get();
    if (!log || packet.type() != UECDATA) return nullptr;
    if (!_diagnosis) _diagnosis = &log->queue(_name, _ecn_minthresh);
    return _diagnosis;
}

void CompositeQueue::trackArrival(Packet& packet) {
    if (!_track_waits || packet.type() != UECDATA) return;
    // Everything queued now would be served first, less what the current service already sent.
    // High-priority headers are ignored; under FIFO service this estimate can be checked directly.
    int64_t wait = _queuesize_low * _ps_per_byte;
    if (_serv == QUEUE_LOW) wait -= eventlist().now() - _data_service_start;
    static_cast<UecDataPacket&>(packet).mark_enqueued(eventlist().now(), std::max<int64_t>(wait, 0));
}

void CompositeQueue::trackDeparture(Packet& packet) {
    if (!_track_waits || packet.type() != UECDATA) return;
    auto& data = static_cast<UecDataPacket&>(packet);
    const auto now = eventlist().now();
    const int64_t wait = int64_t(now - data.enqueued_at()) - int64_t(drainTime(&packet));
    if (_priority_data) data.add_fifo_delay_correction(data.fifo_wait() - wait);
    if (auto* queue = diagnosis(packet)) {
        auto* log = RtxDiagnosis::get();
        log->served(*queue, data, wait, data.fifo_wait(), now);
        log->occupancy(*queue, _queuesize_low, now);
        data.set_previous_queue(queue->id + 1);
    }
}

void CompositeQueue::beginDataService() {
    _serv = QUEUE_LOW;
    _data_service_start = eventlist().now();
    Packet* packet;
    if (_priority_data) {
        auto& data = *_priority_data;
        const auto next = data.waiting.begin();
        packet = next->second;
        traceCrossDagService(*packet);
        data.in_service = packet;
        data.arrivals.erase(next->first.arrival);
        data.waiting.erase(next);
    } else {
        packet = _enqueued_low.back();
        traceCrossDagService(*packet);
    }
    eventlist().sourceIsPendingRel(*this, drainTime(packet));
}

namespace {
struct ServiceAudit {
    struct Stats { uint64_t packets = 0, bytes = 0, multi = 0, mixed = 0, bypass = 0, trimmed = 0, dropped = 0, rtx_packets = 0, rtx_bytes = 0; };
    std::string path;
    std::map<std::string, Stats> queues;
    ~ServiceAudit() {
        if (path.empty()) return;
        std::FILE* out = std::fopen(path.c_str(), "w");
        if (!out) return;
        std::fprintf(out, "queue,packets,bytes,multi_comm,mixed_priority,bypass,trimmed,dropped,rtx_packets,rtx_bytes\n");
        for (const auto& [name, s] : queues)
            std::fprintf(out, "%s,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu\n", name.c_str(),
                         (unsigned long long)s.packets, (unsigned long long)s.bytes, (unsigned long long)s.multi,
                         (unsigned long long)s.mixed, (unsigned long long)s.bypass,
                         (unsigned long long)s.trimmed, (unsigned long long)s.dropped,
                         (unsigned long long)s.rtx_packets, (unsigned long long)s.rtx_bytes);
        std::fclose(out);
    }
};
ServiceAudit service_audit;
}

void CompositeQueue::enableServiceAudit(const std::string& path) {
    if (path.empty()) throw std::invalid_argument("Empty queue service audit path");
    service_audit.path = path;
}

void CompositeQueue::auditLoss(const Packet& packet, bool dropped) {
    if (service_audit.path.empty() || packet.type() != UECDATA) return;
    auto& row = service_audit.queues[_name];
    ++(dropped ? row.dropped : row.trimmed);
}

void CompositeQueue::auditService(const Packet& selected) {
    if (service_audit.path.empty() || selected.type() != UECDATA) return;
    auto& row = service_audit.queues[_name];
    ++row.packets;
    row.bytes += selected.size();
    const auto& winner = static_cast<const UecDataPacket&>(selected);
    if (winner.retransmitted()) {
        ++row.rtx_packets;
        row.rtx_bytes += selected.size();
    }
    bool other = false, mixed = false;
    const auto inspect = [&](const Packet* packet) {
        if (packet->type() != UECDATA || packet->flow_id() == selected.flow_id()) return;
        other = true;
        const auto& candidate = static_cast<const UecDataPacket&>(*packet);
        mixed |= winner.service_priority() && candidate.service_priority() &&
                 *winner.service_priority() != *candidate.service_priority();
    };
    if (_priority_data) {
        row.bypass += _priority_data->arrivals.begin()->second->second != &selected;
        for (const auto& entry : _priority_data->arrivals) {
            inspect(entry.second->second);
            if (mixed) break;
        }
    } else {
        for (int i = 1; i < _enqueued_low.size() && !other; ++i) inspect(_enqueued_low.atArrival(i));
    }
    row.multi += other;
    row.mixed += mixed;
}

void CompositeQueue::traceCrossDagService(const Packet& selected) {
    auditService(selected);
    static const bool enabled = [] {
        const char* setting = std::getenv("HTSIM_TRACE_CROSS_DAG_SERVICE");
        return setting && std::string(setting) == "1";
    }();
    if (!enabled) return;
    const auto labelled = [](const Packet* packet) -> const UecDataPacket* {
        if (packet->type() != UECDATA) return nullptr;
        const auto* data = static_cast<const UecDataPacket*>(packet);
        return data->messagelet() ? data : nullptr;
    };
    const auto* winner = labelled(&selected);
    if (!winner) return;
    const auto dag = winner->messagelet()->key.dag_id;
    const Packet* oldest = nullptr;
    const UecDataPacket* other = nullptr;
    const auto inspect = [&](const Packet* packet) {
        if (!oldest) oldest = packet;
        const auto* candidate = labelled(packet);
        if (candidate && candidate->messagelet()->key.dag_id != dag) other = candidate;
        return other != nullptr;
    };
    if (_priority_data) {
        for (const auto& arrival : _priority_data->arrivals)
            if (inspect(arrival.second->second)) break;
    } else {
        for (int i = 0; i < _enqueued_low.size(); ++i)
            if (inspect(_enqueued_low.atArrival(i))) break;
    }
    if (!other) return;
    const auto* fifo = labelled(oldest);
    const auto score = [](const UecDataPacket& packet) -> std::string {
        if (!packet.service_priority()) return "";
        std::ostringstream out;
        out << std::setprecision(std::numeric_limits<long double>::max_digits10) << *packet.service_priority();
        return out.str();
    };
    auto* trace = htsim::DataCollector::get_instance().RegisterCsvMetric("cross_dag_service",
        {"time_ps", "queue", "selected_dag", "selected_transport_flow_id", "selected_seq", "selected_priority",
         "oldest_dag", "oldest_transport_flow_id", "oldest_seq", "other_dag", "other_transport_flow_id", "other_seq",
         "other_priority"});
    trace->LogData({std::to_string(EventList::now()), _name, std::to_string(dag),
        std::to_string(winner->flow_id()), std::to_string(winner->id()), score(*winner),
        fifo ? std::to_string(fifo->messagelet()->key.dag_id) : "",
        std::to_string(oldest->flow_id()), std::to_string(oldest->id()),
        std::to_string(other->messagelet()->key.dag_id), std::to_string(other->flow_id()),
        std::to_string(other->id()), score(*other)});
}

bool CompositeQueue::canReplaceNewestData(mem_b size) const {
    if (!_priority_data) return true;
    const auto& arrivals = _priority_data->arrivals;
    return !arrivals.empty() && _queuesize_low - arrivals.rbegin()->second->second->size() + size <= _maxsize;
}

CompositeQueue::TrimVictim CompositeQueue::_trim_victim = CompositeQueue::TrimVictim::NEWEST;

bool CompositeQueue::canReplaceWaitingData(const Packet& arriving) {
    if (!_priority_data || _trim_victim == TrimVictim::NEWEST)
        return drand() < 0.5 && canReplaceNewestData(arriving.size());

    auto& data = *_priority_data;
    if (data.waiting.empty()) return false;
    auto victim = std::prev(data.waiting.end());
    if (_trim_victim == TrimVictim::RANDOM) {
        const size_t pick = random() % (data.waiting.size() + 1);
        if (pick == data.waiting.size()) return false;
        victim = std::next(data.waiting.begin(), pick);
    } else if (!(servicePriority(arriving) > victim->first.priority)) {
        return false; // among equal scores the newest packet, the arriving one, is served last
    }
    if (_queuesize_low - victim->second->size() + arriving.size() > _maxsize) return false;
    data.victim = victim->first.arrival;
    return true;
}

Packet* CompositeQueue::evictWaitingData() {
    if (!_priority_data) return _enqueued_low.pop_front();

    auto& data = *_priority_data;
    const auto last = data.victim ? data.arrivals.find(*data.victim) : std::prev(data.arrivals.end());
    data.victim.reset();
    Packet* packet = last->second->second;
    data.waiting.erase(last->second);
    data.arrivals.erase(last);
    return packet;
}

void CompositeQueue::beginService(){
    if (!_enqueued_high.empty() && hasWaitingData()) {
        _crt++;

        if (_crt >= (_ratio_high+_ratio_low))
            _crt = 0;

        if (_crt< _ratio_high) {
            _serv = QUEUE_HIGH;
            eventlist().sourceIsPendingRel(*this, drainTime(_enqueued_high.back()));
        } else {
            assert(_crt < _ratio_high+_ratio_low);
            beginDataService();
        }
        return;
    }

    if (!_enqueued_high.empty()) {
        _serv = QUEUE_HIGH;
        eventlist().sourceIsPendingRel(*this, drainTime(_enqueued_high.back()));
    } else if (hasWaitingData()) {
        beginDataService();
    } else {
        assert(0);
        _serv = QUEUE_INVALID;
    }
}

bool CompositeQueue::decide_ECN() {
    //ECN mark on deque
    if (_queuesize_low > _ecn_maxthresh) {
        return true;
    } else if (_queuesize_low > _ecn_minthresh) {
        uint64_t p = (0x7FFFFFFF * (_queuesize_low - _ecn_minthresh))/(_ecn_maxthresh - _ecn_minthresh);
        if ((uint64_t)random() < p) {
            return true;
        }
    }
    return false;
}

void CompositeQueue::completeService(){
    Packet* pkt;
    if (_serv==QUEUE_LOW){
        if (_priority_data) {
            pkt = _priority_data->in_service;
            _priority_data->in_service = nullptr;
        } else {
            pkt = _enqueued_low.pop();
        }
        _queuesize_low -= pkt->size();
        trackDeparture(*pkt);

        bool ecn = decide_ECN();
        //ECN mark on deque
        if (ecn) {
            pkt->set_flags(pkt->flags() | ECN_CE);
        }
        if (_queue_id == DEBUG_QUEUE_ID) {
            cout << timeAsUs(eventlist().now()) <<" name " <<_nodename <<" _queuesize_low " 
                << _queuesize_low*8/((_bitrate/1000000.0)) <<" _queueid " << _queue_id << " switch " << _switch->getID() 
                << " ecn " << ecn 
                << " _queuesize_high " << _queuesize_high*8/((_bitrate/1000000.0))
                << endl;    

        }
        if (_logger) _logger->logQueue(*this, QueueLogger::PKT_SERVICE, *pkt);
        _num_packets++;
    } else if (_serv==QUEUE_HIGH) {
        assert(!_enqueued_high.empty());
        pkt = _enqueued_high.pop();
        if (_queuesize_high > _queuesize_high_watermark) {
            _queuesize_high_watermark = _queuesize_high;
        }
        _queuesize_high -= pkt->size();
        if (_logger) _logger->logQueue(*this, QueueLogger::PKT_SERVICE, *pkt);
        if (pkt->type() == NDPACK)
            _num_acks++;
        else if (pkt->type() == NDPNACK)
            _num_nacks++;
        else if (pkt->type() == NDPPULL)
            _num_pulls++;
        else {
            //cout << "Hdr: type=" << pkt->type() << endl;
            _num_headers++;
            //ECN mark on deque of a header, if low priority queue is still over threshold
//            if (decide_ECN()) {
//                pkt->set_flags(pkt->flags() | ECN_CE);
//            }
        }
    } else {
        assert(0);
    }
    
    pkt->flow().logTraffic(*pkt,*this,TrafficLogger::PKT_DEPART);
    pkt->sendOn();

    //_virtual_time += drainTime(pkt);
  
    _serv = QUEUE_INVALID;
  
    if (!_enqueued_high.empty() || hasWaitingData())
        beginService();
}

void CompositeQueue::doNextEvent() {
    completeService();
}

void CompositeQueue::receivePacket(Packet& pkt)
{
    _packet_count++;
    if (_is_failing && pkt.type() == UECDATA && _packet_count > _fail_rate) {
        _packet_count = 0;
        pkt.free();
        return;
    }

    static const char* trace_flow_env = std::getenv("HTSIM_TRACE_FLOW");
    static int trace_flow_id = trace_flow_env ? atoi(trace_flow_env) : -1;

    if (trace_flow_id >= 0 && pkt.size() > 64 &&
        static_cast<int>(pkt.flow_id()) == trace_flow_id) {
        cout << "I am at Queue " << _nodename << " receiving packet seqno " << pkt.id()
             << " size " << pkt.size() << " flowid " << pkt.flow_id() << " at time "
             << timeAsUs(eventlist().now()) << endl;
    }

    if (_queue_id == DEBUG_QUEUE_ID)
    {
        cout << timeAsUs(eventlist().now()) << " name " << _nodename << " arrive "
             << _queuesize_low * 8 / ((_bitrate / 1000000.0)) << " _queueid " << _queue_id << " switch " << _switch->getID() 
             <<" flowid " << pkt.flow_id() << " ev " << pkt.pathid()<< endl;
    }
    pkt.flow().logTraffic(pkt,*this,TrafficLogger::PKT_ARRIVE);
    if (_logger) _logger->logQueue(*this, QueueLogger::PKT_ARRIVE, pkt);

    if (!pkt.header_only()){
        if (auto* queue = diagnosis(pkt))
            RtxDiagnosis::get()->arrival(*queue, static_cast<UecDataPacket&>(pkt), eventlist().now());
        if (_queuesize_low+pkt.size() <= _maxsize || canReplaceWaitingData(pkt)) {
            //regular packet; don't drop the arriving packet

            // we are here because either the queue isn't full or,
            // it might be full and we randomly chose an
            // enqueued packet to trim
            
            if (_queuesize_low+pkt.size()>_maxsize){
                // we're going to drop an existing packet from the queue
                if (!hasWaitingData()) {
                    //cout << "QUeuesize " << _queuesize_low << " packetsize " << pkt.size() << " maxsize " << _maxsize << endl;
                    assert(0);
                }
                //take last packet from low prio queue, make it a header and place it in the high prio queue
                Packet* booted_pkt = evictWaitingData();
                _queuesize_low -= booted_pkt->size();
                if (_logger) _logger->logQueue(*this, QueueLogger::PKT_UNQUEUE, *booted_pkt);

                if (_disable_trim) {
                    auditLoss(*booted_pkt, true);
                    booted_pkt->free();
                    _num_drops++;
                    cout << "A [ " << _enqueued_low.size() << " " << _enqueued_high.size() << " ] DROP "
                         << " flowid " << booted_pkt->flow_id()<< endl;
                } else {
                    // cout << "A [ " << _enqueued_low.size() << " " << _enqueued_high.size() << " ] STRIP" << endl;
                    // cout << "booted_pkt->size(): " << booted_pkt->size();
                    auditLoss(*booted_pkt, false);
                    if (auto* queue = diagnosis(*booted_pkt))
                        RtxDiagnosis::get()->trimmed(*queue, static_cast<const UecDataPacket&>(*booted_pkt), true, eventlist().now());
                    booted_pkt->strip_payload(_trim_size);
                    // cout << "CQ trim at " << _nodename << endl;
                    _num_stripped++;
                    booted_pkt->flow().logTraffic(*booted_pkt, *this, TrafficLogger::PKT_TRIM);
                    if (_logger)
                        _logger->logQueue(*this, QueueLogger::PKT_TRIM, pkt);

                    if (_queuesize_high + booted_pkt->size() > 2 * _maxsize) {
                        if (_return_to_sender && booted_pkt->reverse_route() && booted_pkt->bounced() == false) {
                            // return the packet to the sender
                            if (_logger)
                                _logger->logQueue(*this, QueueLogger::PKT_BOUNCE, *booted_pkt);
                            booted_pkt->flow().logTraffic(pkt, *this, TrafficLogger::PKT_BOUNCE);
                            // XXX what to do with it now?
#if 0
                            printf("Bounce2 at %s\n", _nodename.c_str());
                            printf("Fwd route:\n");
                            print_route(*(booted_pkt->route()));
                            printf("nexthop: %d\n", booted_pkt->nexthop());
#endif
                            booted_pkt->bounce();
#if 0
                            printf("\nRev route:\n");
                            print_route(*(booted_pkt->reverse_route()));
                            printf("nexthop: %d\n", booted_pkt->nexthop());
#endif
                            _num_bounced++;
                            booted_pkt->sendOn();
                        } else {
                            booted_pkt->flow().logTraffic(*booted_pkt, *this, TrafficLogger::PKT_DROP);
                            booted_pkt->free();
                            if (_logger)
                                _logger->logQueue(*this, QueueLogger::PKT_DROP, pkt);
                        }
                    } else {
                        _enqueued_high.push(booted_pkt);
                        _queuesize_high += booted_pkt->size();
                        if (_logger)
                            _logger->logQueue(*this, QueueLogger::PKT_ENQUEUE, *booted_pkt);
                    }
                }
            }

            //assert(_queuesize_low+pkt.size()<= _maxsize);
            trackArrival(pkt);
            enqueueData(&pkt);
            _queuesize_low += pkt.size();
            if (auto* queue = diagnosis(pkt))
                RtxDiagnosis::get()->occupancy(*queue, _queuesize_low, eventlist().now());
            notifyAdmission(pkt);
            if (_logger) _logger->logQueue(*this, QueueLogger::PKT_ENQUEUE, pkt);
            
            if (_serv==QUEUE_INVALID) {
                beginService();
            }
            
            //cout << "BL[ " << _enqueued_low.size() << " " << _enqueued_high.size() << " ]" << endl;
            
            return;
        } else {
            if (_disable_trim) {
                if (_queue_id == DEBUG_QUEUE_ID) {
                    cout <<timeAsUs(eventlist().now()) << "B[ " << _enqueued_low.size() << " "
                         << _enqueued_high.size() << " ] DROP " << pkt.flow().flow_id() << " queue "
                         << str() << " pathid " <<pkt.pathid()<< " queueid " << _queue_id
                         << " size " << pkt.size() << endl;
                }
                auditLoss(pkt, true);
                pkt.free();
                _num_drops++;
                return;
            }
            //strip packet the arriving packet - low priority queue is full
            //cout << "B [ " << _enqueued_low.size() << " " << _enqueued_high.size() << " ] STRIP" << endl;
            auditLoss(pkt, false);
            if (auto* queue = diagnosis(pkt))
                RtxDiagnosis::get()->trimmed(*queue, static_cast<const UecDataPacket&>(pkt), false, eventlist().now());
            pkt.strip_payload(_trim_size);
            //cout << "CQ trim at " << _nodename << endl;
            _num_stripped++;
            pkt.flow().logTraffic(pkt,*this,TrafficLogger::PKT_TRIM);
            if (_logger) _logger->logQueue(*this, QueueLogger::PKT_TRIM, pkt);
        }
    }
    assert(pkt.header_only());
    
    if (_queuesize_high+pkt.size() > 2*_maxsize) {
        //drop header
        //cout << "drop!\n";
        if (_return_to_sender && pkt.reverse_route()  && pkt.bounced() == false) {
            //return the packet to the sender
            if (_logger) _logger->logQueue(*this, QueueLogger::PKT_BOUNCE, pkt);
            pkt.flow().logTraffic(pkt,*this,TrafficLogger::PKT_BOUNCE);
            //XXX what to do with it now?
#if 0
            printf("Bounce1 at %s\n", _nodename.c_str());
            printf("Fwd route:\n");
            print_route(*(pkt.route()));
            printf("nexthop: %d\n", pkt.nexthop());
#endif
            pkt.bounce();
#if 0
            printf("\nRev route:\n");
            print_route(*(pkt.reverse_route()));
            printf("nexthop: %d\n", pkt.nexthop());
#endif
            _num_bounced++;
            pkt.sendOn();
            return;
        } else {
            if (_logger) _logger->logQueue(*this, QueueLogger::PKT_DROP, pkt);
            pkt.flow().logTraffic(pkt,*this,TrafficLogger::PKT_DROP);
            cout << "B[ " << _enqueued_low.size() << " " << _enqueued_high.size() << " ] DROP " 
                 << pkt.flow().flow_id() << endl;
            pkt.free();
            _num_drops++;
            return;
        }
    }
    
    
    //if (pkt.type()==NDP)
    //  cout << "H " << pkt.flow().str() << endl;
    Packet* pkt_p = &pkt;
    _enqueued_high.push(pkt_p);
    _queuesize_high += pkt.size();
    if (_logger) _logger->logQueue(*this, QueueLogger::PKT_ENQUEUE, pkt);
    
    //cout << "BH[ " << _enqueued_low.size() << " " << _enqueued_high.size() << " ]" << endl;
    
    if (_serv==QUEUE_INVALID) {
        beginService();
    }
}

mem_b CompositeQueue::queuesizeFor(const Packet& arriving) const {
    if (!_priority_data || _queuesize_low + arriving.size() > _maxsize) return queuesize();
    const auto priority = servicePriority(arriving);
    mem_b ahead = _queuesize_high + (_priority_data->in_service ? _priority_data->in_service->size() : 0);
    for (const auto& [key, packet] : _priority_data->waiting) { // most urgent first
        if (key.priority < priority) break;
        ahead += packet->size();
    }
    return ahead;
}

mem_b CompositeQueue::queuesize() const {
    return _queuesize_low + _queuesize_high;
}
