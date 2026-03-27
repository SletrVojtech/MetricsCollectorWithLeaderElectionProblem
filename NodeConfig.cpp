#include <string>
#include <unordered_map>
#include <stdexcept>

struct NodeConfig
{
  int id;

  std::string skeletonAddr;
  std::string leftAddr;
  std::string rightAddr;

  std::string logStoreAddr;
  std::string dataStoreAddr;
  std::string collectorAddr;
};

// Retrieves value from map
inline std::string get(std::unordered_map<std::string, std::string> &args, std::string name)
{

  if (!args.count(name))
    throw std::runtime_error("Missing required argument: " + name);
  return args[name];
}

// Parses the cmd arguments.
inline NodeConfig parseArgs(int argc, char *argv[])
{
  std::unordered_map<std::string, std::string> args;

  for (int i = 1; i < argc; ++i)
  {
    std::string key = argv[i];

    if (key.rfind("--", 0) != 0)
      throw std::runtime_error("Invalid argument: " + key);

    if (i + 1 >= argc)
      throw std::runtime_error("Missing value for " + key);

    args[key] = argv[++i];
  }

  NodeConfig cfg;
  cfg.id = std::stoi(get(args, "--id"));
  cfg.skeletonAddr = get(args, "--skeleton");
  cfg.leftAddr = get(args, "--left");
  cfg.rightAddr = get(args, "--right");
  cfg.logStoreAddr = get(args, "--logstore");
  cfg.dataStoreAddr = get(args, "--datastore");
  cfg.collectorAddr = get(args, "--collector");

  return cfg;
}