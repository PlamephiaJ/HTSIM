// -*- c-basic-offset: 4; indent-tabs-mode: nil -*-        
#ifndef COMPOSITE_QUEUE_H
#define COMPOSITE_QUEUE_H

/*
 * A composite queue that transforms packets into headers when there is no space and services headers with priority. 
 */

#define QUEUE_INVALID 0
#define QUEUE_LOW 1
#define QUEUE_HIGH 2


#include <list>
#include <map>
#include <memory>
#include <optional>
#include "queue.h"
#include "config.h"
#include "eventlist.h"
#include "network.h"
#include "loggertypes.h"
#include "rtx_diagnosis.h"

class CompositeQueue : public Queue {
 public:
    CompositeQueue(linkspeed_bps bitrate, mem_b maxsize, 
                   EventList &eventlist, QueueLogger* logger, 
                   uint16_t trim_size, bool disable_trim=false);
    void enablePriorityDequeue();
    // Measure every data packet's wait against the wait it would have had in first-come-
    // first-served order, for scheduling.fifo_delay_feedback and logging.rtx_diagnosis.
    static void enableWaitTracking() { _track_waits = true; }
    // Which data packet a full queue with priority dequeue trims (scheduling.trim_victim). NEWEST: the
    // arriving or the newest waiting packet, at even odds and whatever their scores, as FIFO queues do.
    // LEAST_URGENT: the one served last among the arriving and all waiting packets. RANDOM: any of them.
    enum class TrimVictim { NEWEST, LEAST_URGENT, RANDOM };
    static void setTrimVictim(TrimVictim victim) { _trim_victim = victim; }
    virtual void receivePacket(Packet& pkt);
    virtual void doNextEvent();
    // should really be private, but loggers want to see
    mem_b _queuesize_low,_queuesize_high;
    int num_headers() const { return _num_headers;}
    int num_packets() const { return _num_packets;}
    int num_stripped() const { return _num_stripped;}
    int num_bounced() const { return _num_bounced;}
    int num_acks() const { return _num_acks;}
    int num_nacks() const { return _num_nacks;}
    int num_pulls() const { return _num_pulls;}
    mem_b queuesize_high_watermark() const { return _queuesize_high_watermark;}
    virtual mem_b queuesize() const;
    // With priority dequeue: headers and the data served before `arriving`, equal scores included. When
    // it does not fit, every queued byte: whom a full queue trims may have nothing to do with scores.
    virtual mem_b queuesizeFor(const Packet& arriving) const;
    virtual void setName(const string& name) {
        Logged::setName(name); 
        _nodename += name;
    }

    void setRTS(bool return_to_sender){ _return_to_sender = return_to_sender;}

    virtual const string& nodename() { return _nodename; }
    void set_ecn_threshold(mem_b ecn_thresh) {
        _ecn_minthresh = ecn_thresh;
        _ecn_maxthresh = ecn_thresh;
    }
    void set_ecn_thresholds(mem_b min_thresh, mem_b max_thresh) {
        _ecn_minthresh = min_thresh;
        _ecn_maxthresh = max_thresh;
        if (_queue_id == 2)
            cout << "queue_id " << _queue_id << " ecn_low " << _ecn_minthresh << " ecn_high " << _ecn_maxthresh << endl;
    }

    void set_fail_rate(int fail_rate) {
        _is_failing = true;
        _fail_rate = fail_rate;
    }

    int _num_packets;
    int _num_headers; // only includes data packets stripped to headers, not acks or nacks
    int _num_acks;
    int _num_nacks;
    int _num_pulls;
    int _num_stripped; // count of packets we stripped
    int _num_bounced;  // count of packets we bounced
    mem_b _queuesize_high_watermark; // max occupancy of high priority queue

 protected:
    // Mechanism
    void beginService(); // start serving the item at the head of the queue
    void completeService(); // wrap up serving the item at the head of the queue
    bool decide_ECN();

    bool _disable_trim;

    int _serv;
    int _ratio_high, _ratio_low, _crt;
    // below minthresh, 0% marking, between minthresh and maxthresh
    // increasing random mark propbability, abve maxthresh, 100%
    // marking.
    mem_b _ecn_minthresh; 
    mem_b _ecn_maxthresh;

    uint16_t _trim_size;

    bool _return_to_sender;

    int _queue_id;
    CircularBuffer<Packet*> _enqueued_low;
    CircularBuffer<Packet*> _enqueued_high;

    bool _is_failing;
    int _fail_rate;
    int _packet_count;

private:
    struct PriorityDataQueue {
        struct Key {
            std::optional<long double> priority;
            uint64_t arrival;
            bool operator<(const Key& other) const {
                if (priority != other.priority) return priority > other.priority;
                return arrival < other.arrival;
            }
        };

        std::map<Key, Packet*> waiting;
        // By default overflow trims the newest waiting arrival, regardless of score.
        std::map<uint64_t, decltype(waiting)::iterator> arrivals;
        uint64_t next_arrival = 0;
        Packet* in_service = nullptr;
        std::optional<uint64_t> victim; // arrival chosen by canReplaceWaitingData
    };

    std::unique_ptr<PriorityDataQueue> _priority_data;
    bool hasWaitingData();
    void enqueueData(Packet* packet);
    void beginDataService();
    void traceCrossDagService(const Packet& selected);
    void auditService(const Packet& selected);
    void auditLoss(const Packet& packet, bool dropped);
public:
    // Count data-packet services per queue and write them to path at exit:
    // packets, bytes, services with another COMM waiting, with a different
    // service priority waiting, services that bypassed the oldest packet, data
    // packets trimmed or dropped on overflow, and services of retransmissions.
    static void enableServiceAudit(const std::string& path);
private:
    static std::optional<long double> servicePriority(const Packet& packet);
    // The queue is full: whether to trim a waiting packet, chosen here, instead of the arriving one.
    bool canReplaceWaitingData(const Packet& arriving);
    bool canReplaceNewestData(mem_b size) const;
    static TrimVictim _trim_victim;
    static bool _track_waits;
    simtime_picosec _data_service_start = 0;
    RtxDiagnosis::QueueState* _diagnosis = nullptr;
    // The diagnosis record of this queue, or null when off or for non-UEC packets.
    RtxDiagnosis::QueueState* diagnosis(const Packet& packet);
    void trackArrival(Packet& packet);
    void trackDeparture(Packet& packet);
    Packet* evictWaitingData();
};

#endif
