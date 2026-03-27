#include "RingCommunicator.h"

void RingCommunicator::sendLog(LogType type, int senderId, const std::string &message)
{
    if (!logStub)
        return;
    // Prepare message
    leader::LogMessage log;
    log.set_type(type);
    log.set_senderid(senderId);
    log.set_message(message);
    log.set_timestamp(time(NULL));

    ClientContext ctx;
    Confirmation reply;
    auto status = logStub->sendLogs(&ctx, log, &reply);
    // Handles start of first initiation of LE
    if (!reply.success() && type == LogType::NODE_READY)
        sendMessage(le->initialize(nodeId.load()));
    if (!status.ok())
    {
        // fallback: local logging only
        std::cerr << "LOG ERROR " + status.error_message() << std::endl;
        std::lock_guard<std::mutex> lock(m);
        std::cerr << "sender=" << senderId
                  << " type=" << type
                  << " timestamp= " << log.timestamp()
                  << " message=\"" << message << "\"" << std::endl;
    }
}

void RingCommunicator::startLog()
{
    // Instantiates the logger client
    logChannel = grpc::CreateChannel(logAddress,
                                     grpc::InsecureChannelCredentials());
    logStub = leader::LogTransport::NewStub(logChannel);
}

void RingCommunicator::startStub()
{
    // Instantiates the client
    right.channel = grpc::CreateChannel(right.neighborAddress,
                                        grpc::InsecureChannelCredentials());
    right.stub = LEService::NewStub(right.channel);

    // Instantiates the client
    left.channel = grpc::CreateChannel(left.neighborAddress,
                                       grpc::InsecureChannelCredentials());
    left.stub = LEService::NewStub(left.channel);

    sender = std::thread(&RingCommunicator::sendLoop, this);
}

void RingCommunicator::createSkeleton()
{
    std::string server_address(skeletonAddress);
    ServerBuilder builder;
    // Listen on the given address without any authentication mechanism
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    // Register "service" as the instance through which
    // communication with client takes place
    builder.RegisterService(this);
    // Assembling the skeleton interface
    skeleton = builder.BuildAndStart();
    // server started;
    ready = true;
    skeleton->Wait();
}
// creating a single thread serving as skeleton
void RingCommunicator::startSkeleton()
{
    tSkeleton = new std::thread(&RingCommunicator::createSkeleton, this);
    // wait until the thread is ready
    while (ready != true)
    {
    }
}

bool RingCommunicator::waitOnChannel(std::shared_ptr<grpc::Channel> channel, const std::string &name,
                                     std::chrono::milliseconds perTryTimeout, std::chrono::milliseconds totalTimeout)
{
    auto deadline = std::chrono::steady_clock::now() + totalTimeout;
    // Tries multiple times to connect to the neighbour
    while (std::chrono::steady_clock::now() < deadline)
    {
        if (channel->WaitForConnected(std::chrono::system_clock::now() + perTryTimeout))
        {
            // sendLog(LogType::NODE_READY, nodeId.load(), name + " neighbour connected");
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    sendLog(LogType::ERROR, nodeId.load(), name + " neighbour NOT reachable");
    return false;
}

void RingCommunicator::waitOnNeighbours()
{
    constexpr auto PER_TRY = std::chrono::milliseconds(300);
    constexpr auto TOTAL = std::chrono::seconds(5);

    left.ready = waitOnChannel(left.channel, "LEFT", PER_TRY, TOTAL);

    right.ready = waitOnChannel(right.channel, "RIGHT", PER_TRY, TOTAL);
}

void RingCommunicator::onBecameLeader(int hops)
{
    sendLog(LogType::LEADER_ANNOUNCMENT, nodeId.load(), std::to_string(hops) + " nodes");
    // Shouldn't happen - thread already running
    if (leaderTimerRunning.exchange(true))
        return;
    // Waits 5 seconds, changes ID and starts LE
    leaderTimer = std::thread([this](int hops)
                              {
            std::this_thread::sleep_for(std::chrono::seconds(5));

            int newId = nodeId.load() + hops;
            nodeId.store(newId);

            sendLog(LogType::LEADER_ANNOUNCMENT, nodeId.load(),"Leader ID changed to " + std::to_string(newId));

            if(running.load())sendMessage(le->initialize(newId));

            leaderTimerRunning = false; }, hops);
}

RingCommunicator::RingCommunicator(std::shared_ptr<MessageQueue<Stats>> q, const NodeConfig &cfg)
{
    this->nodeId = cfg.id;
    this->skeletonAddress = cfg.skeletonAddr;
    this->right.neighborAddress = cfg.rightAddr;
    this->left.neighborAddress = cfg.leftAddr;
    this->logAddress = cfg.logStoreAddr;
    this->le = new LeaderElector(q, cfg);
    ready = false;
}
RingCommunicator::~RingCommunicator()
{
    running = false;
    queue.stop();

    if (sender.joinable())
        sender.join();

    if (leaderTimer.joinable())
        leaderTimer.join();
    delete le;

    if (skeleton)
    {
        skeleton->Shutdown();
    }

    if (tSkeleton && tSkeleton->joinable())
        tSkeleton->join();
}

void RingCommunicator::sendMessage(const requestLE &message)
{
    // container for server response
    responseLE reply;
    // Context can be used to send meta data to server or modify RPC behaviour
    ClientContext context;
    // Actual Remote Procedure Call
    Status status;
    if (message.sendleft())
    {
        while (!left.ready.load() && running.load()){
             left.ready =  waitOnChannel(left.channel, "LEFT", std::chrono::milliseconds(300), std::chrono::milliseconds(500));
             std::this_thread::sleep_for(std::chrono::milliseconds(500));
        }
          
        status = left.stub->sendMessage(&context, message, &reply);
    }
    else
    {
        while (!right.ready.load() && running.load()){
           right.ready =  waitOnChannel(right.channel, "RIGHT", std::chrono::milliseconds(300), std::chrono::milliseconds(500));
           std::this_thread::sleep_for(std::chrono::milliseconds(500));
        }
        status = right.stub->sendMessage(&context, message, &reply);
    }
    sendLog(LogType::MESSAGE_SENT, nodeId.load(), message.content());
    // Returns results based on RPC status
    if (!status.ok())
        sendLog(LogType::ERROR, nodeId.load(), std::to_string(status.error_code()) + status.error_message());
}

// Receives message from neighbor stub
Status RingCommunicator::sendMessage(ServerContext *context, const requestLE *request,
                                     responseLE *reply)
{
    std::stringstream s;
    if (request->broadcast())
        sendLog(LogType::LEADER_BROADCAST, nodeId.load(), std::to_string(request->senderid()));
    else
        sendLog(LogType::MESSAGE_RECV, nodeId.load(), request->content());

    // Hands over the message to LE algorithm.
    std::vector<requestLE> messages = le->evaluate(request);

    // Sending out broadcast on both sides upon becoming Leader
    if (messages.size() == 2)
    {
        onBecameLeader(request->hops());
    }

    for (const requestLE &r : messages)
        queue.addMessage(r);

    reply->set_code(1);
    // message processed
    return Status::OK;
}

void RingCommunicator::start()
{
    startLog();
    startSkeleton();
    startStub();
    waitOnNeighbours();
    sendLog(LogType::NODE_READY, nodeId.load(), "Server listening and connected on : " + skeletonAddress);
}

void RingCommunicator::sendLoop()
{
    while (running.load())
    {
        sendMessage(queue.getMessage());
    }
}