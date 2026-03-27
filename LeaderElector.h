#pragma once
#include "DataCollector.h"
#include "DataSender.h"
#include "NodeConfig.cpp"
#include "leader.grpc.pb.h"

using leader::requestLE;

enum NodeSate
{
    CANDIDATE,
    DEFEATED,
    LEADER
};
// Class that evaluates received LE messages and acts according to the LE as far as possible alg.
class LeaderElector
{
    int nodeId;
    int lowestSeen;
    NodeSate state = CANDIDATE;
    bool sent = false;

    DataCollector *collector = nullptr;
    std::string dataColAddr;
    std::string dataStoreAddr;
    DataSender *sender = nullptr;

public:
    LeaderElector(std::shared_ptr<MessageQueue<Stats>> q, const NodeConfig &cfg);
    ~LeaderElector();

    // Generates the first message as an initiator.
    requestLE initialize(int id);

    // Acts upon received message.
    std::vector<requestLE> evaluate(const requestLE *incoming);
};