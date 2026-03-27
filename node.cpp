#include <grpcpp/grpcpp.h>
#include <time.h>

#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>
#include <unordered_map>
#include <stdexcept>

#include "DataGenerator.h"
#include "RingCommunicator.h"

using grpc::Channel;
using grpc::ClientContext;
using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::Status;

using namespace std;

std::atomic<bool> running{true};

void signalHandler(int)
{
  running = false;
}

int main(int argc, char *argv[])
{
  // Cancellation of the program.
  signal(SIGTERM, signalHandler);
  signal(SIGINT, signalHandler);
  try
  {
    // Parsing the cmd.
    NodeConfig cfg = parseArgs(argc, argv);
    std::cout << cfg.skeletonAddr << cfg.leftAddr << cfg.rightAddr << std::endl;

    auto metricsQueue = std::make_shared<MessageQueue<Stats>>();
    DataGenerator gen(metricsQueue);
    RingCommunicator *comm = new RingCommunicator(metricsQueue, cfg);
    // Starting the node.
    comm->start();
    std::this_thread::sleep_for(std::chrono::seconds(2));
    // Starting data collection.
    gen.start(2000);
    while (running)
      std::this_thread::sleep_for(std::chrono::seconds(1));
    gen.stop();
     std::cout << "generator stop"<< std::endl;
    delete comm;
  }
  catch (const std::exception &e)
  {
    std::cerr << "Error: " << e.what() << "\n";
    std::cerr << "Usage:\n"
              << "  --id <int>\n"

              << "  --skeleton <ip:port>\n"
              << "  --left <ip:port>\n"
              << "  --right <ip:port>\n"
              << "  --logstore <ip:port>\n"
              << "  --datastore <ip:port>\n"
              << "  --collector <ip:port>\n";
    return 1;
  }
}
