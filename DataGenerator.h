#pragma once
#include <memory>
#include "MessageQueue.h"
#include "leader.grpc.pb.h"

using leader::Stats;

// Class for generating the measurements.
class DataGenerator{
    std::shared_ptr<MessageQueue<Stats>> queue;
    std::thread worker;
    bool stopped = false;

    /*
    Generates measurement per delay until receiving stop command.
    */
    void generate(uint16_t delay);
    public:

    /*
    Creates a new instance that saves measurements into the messagequeue.
    */
    DataGenerator(std::shared_ptr<MessageQueue<Stats>> p);

    /*
    Stops the further measurements.
    */
    void stop();

    void start(uint16_t delay);
};