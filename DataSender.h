#pragma once

#include <memory>
#include <string>
#include <thread>

#include <grpcpp/grpcpp.h>
#include "leader.grpc.pb.h"
#include "MessageQueue.h"

using grpc::Channel;
using grpc::ClientContext;
using grpc::Status;

using leader::Confirmation;
using leader::Stats;

class DataSender
{
    std::shared_ptr<Channel> channel;
    std::unique_ptr<leader::MeasurementTransport::Stub> stub;
    std::shared_ptr<MessageQueue<Stats>> queue;
    int nodeId = 0;
    uint16_t timeout = 1;
    uint16_t dynamicTimeout;
    bool running;

    std::thread worker;
    std::mutex targetMutex;
    std::string targetAddress;

    /*
    Tries to send the measurement to the elected Collector.
    */
    bool send(const Stats &stats, leader::MeasurementTransport::Stub *localStub);

    /*
    Continously reads from the queue and sends measurements.
    If sending fails, exponentially prolongs timeouts between another message is sent.
    */
    void loop();

    /*
    Replaces the channel and stub if target adress is changed.
    */
    void changeStub();

public:
    DataSender(std::shared_ptr<MessageQueue<Stats>> q);
    ~DataSender();
    /*
    Creates a worker thread for sending measurements.
    */
    void start();

    /*
    Stops the worker thread.
    */
    void stop();

    /*
     Changes the target address upon newly elecetd leader.
     */
    void setTarget(const std::string &newTarget, int newId);
};
