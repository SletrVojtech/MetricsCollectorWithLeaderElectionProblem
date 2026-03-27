#pragma once
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <memory>

#include <grpcpp/grpcpp.h>

#include "leader.grpc.pb.h"
#include "MessageQueue.h"

using grpc::Channel;
using grpc::ClientContext;
using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::Status;

using leader::Confirmation;
using leader::Stats;
using leader::StatsPack;

// Collects measurements from the nodes and send into the storage.
class DataCollector : public leader::MeasurementTransport::Service
{

  struct communicator
  {
    std::string neighborAddress = "";
    std::unique_ptr<leader::MeasurementTransportPacked::Stub> stub;
    std::shared_ptr<Channel> channel;
    std::thread tStub;
    std::atomic<bool> stubRunning{false};
  };

  int nodeId;
  std::string skeletonAddress = "";
  std::thread *tSkeleton = NULL;
  std::unique_ptr<Server> skeleton;
  // means the skeleton state
  std::atomic<bool> ready{false};

  // pack policy
  const size_t MAX_PACK_SIZE = 100;
  const std::chrono::milliseconds flushInterval{1000};
  communicator target;

  MessageQueue<Stats> queue;

  // Try to send data to the DataStore.
  void send(const std::vector<Stats> &buffer);

  // Create packs of measurements and call send.
  void sendLoop();

  void stopStub();

public:
  DataCollector(int nodeId, std::string skeletonAddress,
                std::string neighborAddressRight);
  ~DataCollector();

  // Skeleton
  Status sendMeasurement(ServerContext *context, const Stats *request, Confirmation *response) override;

  void createSkeleton();

  // creating a single thread serving as skeleton
  void startSkeleton();

  // creating a thread servings as a stub.
  void startStub();
};