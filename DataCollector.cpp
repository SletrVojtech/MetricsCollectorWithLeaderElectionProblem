

#include "DataCollector.h"

DataCollector::DataCollector(int nodeId, std::string skeletonAddress,
                             std::string neighborAddressRight)
{
    this->nodeId = nodeId;
    this->skeletonAddress = skeletonAddress;
    this->target.neighborAddress = neighborAddressRight;
}
DataCollector::~DataCollector()
{
    stopStub();
    if (skeleton)
        skeleton->Shutdown();
    if (tSkeleton && tSkeleton->joinable())
    {
        tSkeleton->join();
    }
}

Status DataCollector::sendMeasurement(ServerContext *context, const Stats *request, Confirmation *response)
{
    // Message arrived to receiver
    queue.addMessage(*request);
    // delivered
    response->set_success(true);
    return Status::OK;
}

void DataCollector::createSkeleton()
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
    std::cout << "Server listening on port: " + skeletonAddress << std::endl;
    // server started;
    ready = true;
    skeleton->Wait();
}

// creating a single thread serving as skeleton
void DataCollector::startSkeleton()
{
    tSkeleton = new std::thread(&DataCollector::createSkeleton, this);
    // wait until the thread is ready
    while (!ready.load())
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    std::cout << "Collector " << nodeId << " is ready." << std::endl;
}

void DataCollector::startStub()
{
    // Instantiates the client
    target.channel = grpc::CreateChannel(target.neighborAddress,
                                         grpc::InsecureChannelCredentials());
    target.stub = leader::MeasurementTransportPacked::NewStub(target.channel);
    target.stubRunning = true;
    target.tStub = std::thread(&DataCollector::sendLoop, this);
}

void DataCollector::stopStub()
{
    target.stubRunning = false;
    queue.stop();
    if (target.tStub.joinable())
        target.tStub.join();
}

void DataCollector::sendLoop()
{
    // Creates packs and sends them.
    std::vector<Stats> buffer;
    buffer.reserve(MAX_PACK_SIZE);

    auto lastFlush = std::chrono::steady_clock::now();

    while (target.stubRunning)
    {

        auto item = queue.getMessageAsync();
        if (item.has_value())
        {
            buffer.push_back(std::move(item.value()));
        }
        // Check if pack should be sent or if to wait.
        auto now = std::chrono::steady_clock::now();
        bool timeExpired =
            (now - lastFlush) >= flushInterval;

        if (!buffer.empty() &&
            (buffer.size() >= MAX_PACK_SIZE || timeExpired))
        {

            send(buffer);
            buffer.clear();
            lastFlush = now;
        }
        // Queue empty
        if (!item.has_value())
        {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(10));
        }
    }

    // flush remaining on shutdown
    if (!buffer.empty())
    {
        while (true)
        {
            auto item = queue.getMessageAsync();
            if (!item.has_value())
                break;
            buffer.push_back(std::move(item.value()));
        }
        send(buffer);
    }
}

void DataCollector::send(const std::vector<Stats> &buffer)
{
    if (!target.stub)
        return;

    StatsPack pack;
    for (const auto &s : buffer)
    {
        *pack.add_measurement() = s;
    }

    ClientContext context;
    Confirmation reply;
    auto status = target.stub->sendMeasurementPack(&context, pack, &reply);

    if (!status.ok() || !reply.success())
    {
        std::cout << "Error while sending to the DataSore" << std::endl;
    }
}