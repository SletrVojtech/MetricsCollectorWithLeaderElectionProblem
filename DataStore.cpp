#include <iostream>
#include <memory>
#include <string>
#include <fstream>
#include <sstream>

#include <grpcpp/grpcpp.h>
#include "leader.grpc.pb.h"

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::Status;

using leader::Confirmation;
using leader::Stats;
using leader::StatsPack;

// Implements data storage via gRPC
class DataStore : public leader::MeasurementTransportPacked::Service
{
    std::mutex m;
    std::ofstream logFile;

public:
    DataStore(const std::string &filename)
        : logFile(filename, std::ios::out | std::ios::app)
    {
        if (!logFile.is_open())
        {
            throw std::runtime_error("Cannot open log file: " + filename);
        }
    }

    ~DataStore()
    {
        logFile.flush();
        logFile.close();
    }
    Status sendMeasurementPack(ServerContext *context,
                               const StatsPack *request, Confirmation *response) override
    {
        std::ostringstream line;
        size_t count = request->measurement_size();
        // Save data
        std::cout << "DataStore received pack with "
                  << count << " measurements\n";

        for (const auto &stats : request->measurement())
        {
            line << "  sender=" << stats.senderid()
                 << " cpu=" << stats.usercpu()
                 << " usedPhys=" << stats.usedphys()
                 << "/" << stats.totalphys()
                 << "\n";
        }
        std::lock_guard<std::mutex> lock(m);
        // stdout
        //std::cout << line.str() << std::endl;

        // file
        logFile << line.str() << std::endl;
        logFile.flush();

        response->set_success(true);
        return Status::OK;
    }
};

int main(int argc, char *argv[])
{
    if (argc != 3)
        std::cout << "Datastore usage: [IP] [Filename]" << std::endl;
    std::string addr = argv[1];

    DataStore service(argv[2]);
    ServerBuilder builder;
    // Listen on the given address without any authentication mechanism
    builder.AddListeningPort(addr, grpc::InsecureServerCredentials());
    // Register "service" as the instance through which
    // communication with client takes place
    builder.RegisterService(&service);
    // Assembling the skeleton interface
    std::unique_ptr<Server> server(builder.BuildAndStart());
    std::cout << "Server listening on port: " << addr << std::endl;
    // server started;
    server->Wait();
}