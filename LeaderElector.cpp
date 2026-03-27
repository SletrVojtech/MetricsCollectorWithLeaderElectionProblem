#include "LeaderElector.h"

LeaderElector::LeaderElector(std::shared_ptr<MessageQueue<Stats>> q, const NodeConfig &cfg) : nodeId(cfg.id), lowestSeen(cfg.id), dataColAddr(cfg.collectorAddr), dataStoreAddr(cfg.dataStoreAddr)
{
    sender = new DataSender(q);
    sender->start();
}
LeaderElector::~LeaderElector()
{
    delete sender;
    delete collector;
}

requestLE LeaderElector::initialize(int id)
{
    requestLE req;
    nodeId = id;
    lowestSeen = id;
    sent = true;
    req.set_senderid(nodeId);
    req.set_content(std::to_string(nodeId));
    req.set_broadcast(false);
    req.set_sendleft(false);
    req.set_hops(1);
    return req;
}

std::vector<requestLE> LeaderElector::evaluate(const requestLE *incoming)
{
    // Other node send their leader broadcast
    if (incoming->broadcast())
    {
        // Change collector address.
        sender->setTarget(incoming->content(), nodeId);
        lowestSeen = nodeId;
        sent = false;
        // Stop own collector if exists.
        delete collector;
        collector = nullptr;
        // Resends the broadcast
        if (incoming->hops() == 1)
            return std::vector<requestLE>();
        requestLE req = *incoming;
        req.set_hops(incoming->hops() - 1);
        return std::vector<requestLE>{req};
    }
    // Message completed full circe == Node has been elected
    if (incoming->senderid() == nodeId)
    {
        lowestSeen = nodeId;
        sent = false;
        // Launches new collector instance
        if (collector == nullptr)
        {
            collector = new DataCollector(nodeId, dataColAddr, dataStoreAddr);
            collector->startSkeleton();
            collector->startStub();
        }
        sender->setTarget(dataColAddr, nodeId);
        // Sends out broadcast.
        requestLE req;
        req.set_broadcast(true);
        req.set_senderid(nodeId);
        req.set_content(dataColAddr);
        req.set_sendleft(true);
        req.set_hops((incoming->hops() + 1) / 2);
        std::vector<requestLE> tmp{req, req};
        tmp[1].set_sendleft(false);
        return tmp;
    }
    // Node becomes defeated and resends previous message.
    if (incoming->senderid() < lowestSeen)
    {
        sent = true;
        lowestSeen = incoming->senderid();
        requestLE req = *incoming;
        req.set_hops(incoming->hops() + 1);
        return std::vector<requestLE>{req};
    }
    if (sent)
        return std::vector<requestLE>();
    // Node is still a candidate and sends his ID
    requestLE req;
    req.set_senderid(nodeId);
    req.set_content(std::to_string(nodeId));
    req.set_broadcast(false);
    req.set_sendleft(false);
    req.set_hops(1);
    return std::vector<requestLE>{req};
}