#pragma once
#include <grpcpp/grpcpp.h>
#include <time.h>

#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "LeaderElector.h"

using grpc::Channel;
using grpc::ClientContext;
using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::Status;

using leader::Confirmation;
using leader::LEService;
using leader::LogType;
using leader::requestLE;
using leader::responseLE;

// Structure containing everything needed, to send message to 1 side.

struct communicator
{
    std::string neighborAddress = "";
    std::unique_ptr<LEService::Stub> stub;
    std::shared_ptr<Channel> channel;
    std::atomic<bool> ready{false};
};

// Node representing Server and 2 clients at once, to form a bidirectional
// circle.
class RingCommunicator : public LEService::Service
{
private:
    std::atomic<int> nodeId;
    // Stubs for sending messages to both neighbours.
    communicator right;
    communicator left;
    std::thread sender;
    MessageQueue<requestLE> queue;
    std::atomic<bool> running{true};

    // Logger
    std::string logAddress = "";
    std::unique_ptr<leader::LogTransport::Stub> logStub;
    std::shared_ptr<Channel> logChannel;
    // skeleton
    std::string skeletonAddress = "";
    std::thread *tSkeleton = NULL;
    std::unique_ptr<Server> skeleton;
    // means the skeleton state
    bool ready;
    // Falbback mutex to write to std::out
    std::mutex m;

    LeaderElector *le;

    // Timer when to replace id of current leader
    std::thread leaderTimer;
    std::atomic<bool> leaderTimerRunning{false};

    // Send a log via grpc Stub to LogStore
    void sendLog(LogType type, int senderId, const std::string &message);

    // Prepares logging stub
    void startLog();

    // Prepares neighbour stubs
    void startStub();

    // Creates skeleton for the circular communication
    void createSkeleton();
    // creating a single thread serving as skeleton
    void startSkeleton();

    // Waits for neigbour channel to come online
    bool waitOnChannel(std::shared_ptr<grpc::Channel> channel, const std::string &name,
                       std::chrono::milliseconds perTryTimeout, std::chrono::milliseconds totalTimeout);

    // calls waitOnChannel on both sides.
    void waitOnNeighbours();

    // starts countdown for ID change and new LE initiation.
    void onBecameLeader(int hops);

    void sendLoop();

public:
    RingCommunicator(std::shared_ptr<MessageQueue<Stats>> q, const NodeConfig &cfg);
    ~RingCommunicator();

    // Sends requestLE to neighbour
    void sendMessage(const requestLE &message);

    // Receives message from neighbor stub
    Status sendMessage(ServerContext *context, const requestLE *request,
                       responseLE *reply) override;

    void start();
};