#include <chrono>
#include <thread>
#include "stdlib.h"
#include "stdio.h"
#include "string.h"
#include "sys/types.h"
#include "sys/sysinfo.h"
#include "DataGenerator.h"

DataGenerator::DataGenerator(std::shared_ptr<MessageQueue<leader::Stats>> p) : queue(p) {}

void DataGenerator::start(uint16_t delay)
{
    stopped = false;
    worker = std::thread(&DataGenerator::generate, this, delay);
}
void DataGenerator::stop()
{
    stopped = true;
    if (worker.joinable())
        worker.join();
}

void DataGenerator::generate(uint16_t delay)
{
    while (!stopped)
    {
        // Source - https://stackoverflow.com/a/64166
        // Posted by Lanzelot, modified by community. See post 'Timeline' for change history
        // Retrieved 2025-12-30, License - CC BY-SA 4.0

        struct sysinfo memInfo;

        sysinfo(&memInfo);
        long long totalVirtualMem = memInfo.totalram;
        // Add other values in next statement to avoid int overflow on right hand side...
        totalVirtualMem += memInfo.totalswap;
        totalVirtualMem *= memInfo.mem_unit;

        long long virtualMemUsed = memInfo.totalram - memInfo.freeram;
        // Add other values in next statement to avoid int overflow on right hand side...
        virtualMemUsed += memInfo.totalswap - memInfo.freeswap;
        virtualMemUsed *= memInfo.mem_unit;

        long long totalPhysMem = memInfo.totalram;
        // Multiply in next statement to avoid int overflow on right hand side...
        totalPhysMem *= memInfo.mem_unit;

        long long physMemUsed = memInfo.totalram - memInfo.freeram;
        // Multiply in next statement to avoid int overflow on right hand side...
        physMemUsed *= memInfo.mem_unit;

        FILE *file;
        unsigned long long totalUser, totalUserLow, totalSys, totalIdle, total;

        file = fopen("/proc/stat", "r");
        fscanf(file, "cpu %llu %llu %llu %llu", &totalUser, &totalUserLow,
               &totalSys, &totalIdle);
        fclose(file);
        Stats obj;
        obj.set_totalphys(totalPhysMem);
        obj.set_totalvirt(totalVirtualMem);
        obj.set_usedphys(physMemUsed);
        obj.set_usedvirt(virtualMemUsed);
        obj.set_usercpu(totalUser);

        queue->addMessage(obj);
        //std::cout << totalVirtualMem << " " << virtualMemUsed << " " << totalPhysMem << " " << physMemUsed << totalUser << " "<< totalSys << std::endl;
        std::this_thread::sleep_for(std::chrono::milliseconds(delay));
    }
}