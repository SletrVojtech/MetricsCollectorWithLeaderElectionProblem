

#include "DataSender.h"

DataSender::DataSender(std::shared_ptr<MessageQueue<Stats>> q) : queue(q) {}
DataSender::~DataSender() {  stop(); }

void DataSender::changeStub()
{
    channel = grpc::CreateChannel(
        targetAddress,
        grpc::InsecureChannelCredentials());

    stub = leader::MeasurementTransport::NewStub(channel);
}

void DataSender::start()
{
    running = true;
    worker = std::thread(&DataSender::loop, this);
}
void DataSender::stop()
{
    running = false;
    if (worker.joinable())
        worker.join();
}

void DataSender::setTarget(const std::string &newTarget, int newId)
{
    // Changes target and updates ID.
    std::lock_guard<std::mutex> lock(targetMutex);
    nodeId = newId;
    if (newTarget == targetAddress)
        return;

    targetAddress = newTarget;
    changeStub();
}

void DataSender::loop()
{
    while (running)
    {
        // Loads message from queue and tries to send it.
        dynamicTimeout = timeout;
        Stats measurement = std::move(queue->getMessage());
        while (running)
        {
            // Each time obtains actual stub in case the collector has been moved.
            std::unique_lock<std::mutex> lock(targetMutex);
            if (!stub)
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(500));
                continue; // no target yet
            }
            measurement.set_senderid(nodeId);
            auto localStub = stub.get();
            lock.unlock();
            // If sending failed, try again later with exponential timeout.
            if (send(measurement, localStub))
                break;
            dynamicTimeout *= 2;
            std::this_thread::sleep_for(std::chrono::seconds(timeout));
        }
    }
}

bool DataSender::send(const Stats &stats, leader::MeasurementTransport::Stub *localStub)
{
    ClientContext context;
    Confirmation reply;
    Status status = localStub->sendMeasurement(
        &context, stats, &reply);
    if (!status.ok() || !reply.success())
    {
        std::cerr << "Send failed: "
                  << status.error_message()
                  << std::endl;
        return false;
    }
    return true;
}