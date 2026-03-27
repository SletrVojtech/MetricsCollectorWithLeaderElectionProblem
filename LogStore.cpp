#include <iostream>
#include <fstream>
#include <sstream>
#include <memory>
#include <string>

#include <grpcpp/grpcpp.h>
#include "leader.grpc.pb.h"

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::Status;

using leader::Confirmation;
using leader::LogMessage;
using leader::LogType;

class LogStore : public leader::LogTransport::Service
{
    std::mutex m;
    std::ofstream logFile;
    std::atomic<int> counter{0};

public:
    LogStore(const std::string &filename)
        : logFile(filename, std::ios::out | std::ios::app)
    {
        if (!logFile.is_open())
        {
            throw std::runtime_error("Cannot open log file: " + filename);
        }
    }

    ~LogStore()
    {
        logFile.flush();
        logFile.close();
    }
    Status sendLogs(ServerContext *context,
                    const LogMessage *request, Confirmation *response) override
    {
        {
            std::ostringstream line;

            switch (request->type())
            {
            case LogType::LEADER_ANNOUNCMENT:
                line << "LEADER_ANNOUNCEMENT " << request->senderid() << ":" << request->message();
                break;
            case LogType::LEADER_BROADCAST:
                line << "RECV BROADCAST " << " <" << request->senderid() << ", " << request->timestamp() << ", " << request->message() << ">";
                break;
            case LogType::MESSAGE_SENT:
                line << "SENT " << " <" << request->senderid() << ", " << request->timestamp() << ", " << request->message() << "," << request->message() << ">";
                break;
            case LogType::MESSAGE_RECV:
                line << "RECV " << " <" << request->senderid() << ", " << request->timestamp() << ", " << request->message() << "," << request->message() << ">";
                break;
            case LogType::NODE_READY:
                line << "NODE_READY " << request->senderid();
                break;
            case LogType::ERROR:
                line << "ERROR " << request->senderid() << " " << request->message();
                break;
            default:
                line << "UNKNOWN " << request->senderid();
                break;
            }

            std::lock_guard<std::mutex> lock(m);
            // stdout
            std::cout << line.str() << std::endl;

            // file
            logFile << line.str() << std::endl;
            logFile.flush();
        }

        response->set_success(true);
        if (request->type() == LogType::NODE_READY && counter++ == 1)
            response->set_success(false);
        return Status::OK;
    }
};

int main(int argc, char **argv)
{
    if (argc != 3)
        std::cout << "Datastore usage: [IP] [Filename]" << std::endl;
    std::string addr = argv[1];
    std::string filename = argv[2];

    LogStore service(filename);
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