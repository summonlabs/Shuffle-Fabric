// Contract cases of the coordinator and node programs, run as processes on
// loopback.
//
// Copyright 2026 Summon Software Labs. SPDX-License-Identifier: Apache-2.0

#include "contract_shuffle.hpp"

#if defined(SHUFFLE_FABRIC_COORDINATOR_TOOL)

#include <chrono>
#include <filesystem>
#include <fstream>
#include <thread>

#include "contract_process.hpp"
#include "shuffle/fabric/durable_store.hpp"
#include "shuffle/fabric/service.hpp"
#include "temp_dir.hpp"

namespace {

using namespace shuffle::contract;
using shuffle::test::TempDir;

// How often a case looks for something a process is about to do. It bounds the
// failure only: a passing case goes on as soon as it sees the thing.
constexpr int kLooks = 400;

void pause_between_looks() { std::this_thread::sleep_for(std::chrono::milliseconds(50)); }

// The coordinator program on a free loopback port.
struct Coordinating {
  ChildProcess process;
  std::filesystem::path port_file;

  Coordinating(const TempDir& root, const std::string& name, std::vector<std::string> arguments)
      : process(SHUFFLE_FABRIC_COORDINATOR_TOOL, with_port_file(arguments, root.file(name + ".port")),
                root.file(name + ".out")),
        port_file(root.file(name + ".port")) {}

  [[nodiscard]] static std::vector<std::string> with_port_file(std::vector<std::string> arguments,
                                                               const std::filesystem::path& path) {
    arguments.insert(arguments.end(), {"--port", "0", "--print-port-file", path.string()});
    return arguments;
  }
  // The bound port, or 0 when the program ended instead.
  [[nodiscard]] std::uint16_t port() {
    for (int look = 0; look < kLooks; ++look) {
      std::ifstream file(port_file);
      unsigned value = 0;
      std::string rest;
      if (file >> value && std::getline(file, rest) && value != 0) {
        return static_cast<std::uint16_t>(value);
      }
      if (process.ended(50).has_value()) {
        return 0;
      }
    }
    return 0;
  }
};

void connect(CoordinatorClient& client, std::uint16_t port, ParticipantKind kind, std::uint64_t id,
             std::uint64_t incarnation) {
  ClientOptions options;
  options.port = port;
  options.identity = SessionIdentity{kind, id, IncarnationId{incarnation}, 1};
  options.connect_timeout_ms = 5000;
  REQUIRE_OK(client.connect(options));
}

class JournalSink final : public DurableSink {
 public:
  explicit JournalSink(DurableStore& store) : store_(&store) {}
  [[nodiscard]] Status persist(std::span<const std::byte> record) override { return store_->append(record).status(); }

 private:
  DurableStore* store_;
};

SHUFFLE_TEST(contract_tools, the_coordinator_compacts_its_journal_and_returns_from_it) {
  TempDir root{"contract-tools-compact"};
  const std::string state = root.file("state").string();
  {
    Coordinating first{root, "first", {"--state-dir", state, "--compact-every", "4"}};
    const std::uint16_t port = first.port();
    REQUIRE_NE(port, std::uint16_t{0});
    for (std::uint64_t id = 1; id <= 6; ++id) {
      CoordinatorClient client;
      connect(client, port, ParticipantKind::Consumer, id, 1);
      REQUIRE_OK(client.register_participant(ParticipantKind::Consumer, id, IncarnationId{1}, "127.0.0.1:1",
                                             PartitionSelection::all()));
    }
    const std::filesystem::path snapshot = root.file("state") / "state.snapshot";
    for (int look = 0; look < kLooks && !std::filesystem::exists(snapshot); ++look) {
      pause_between_looks();
    }
    REQUIRE(std::filesystem::exists(snapshot));
  }  // the process is ended here, without a chance to clean up
  Coordinating second{root, "second", {"--state-dir", state, "--compact-every", "4"}};
  const std::uint16_t port = second.port();
  REQUIRE_NE(port, std::uint16_t{0});
  CoordinatorClient client;
  connect(client, port, ParticipantKind::Consumer, 1, 2);
  const auto status = client.status();
  REQUIRE_OK(status);
  REQUIRE_EQ(status.value().epoch, std::uint64_t{2});
  REQUIRE_EQ(status.value().progress.edges_required, std::uint64_t{6 * 8});
}

SHUFFLE_TEST(contract_tools, the_coordinator_returns_from_the_previous_snapshot) {
  TempDir root{"contract-tools-previous"};
  {
    StoreConfig config;
    config.directory = root.file("state");
    DurableStore store{config};
    REQUIRE_OK(store.open());
    JournalSink sink{store};
    Coordinator coordinator{Limits{}, &sink};
    ShuffleOpenRequest request;
    request.shuffle = kShuffle;
    request.generation = kShuffleGeneration;
    request.partition_count = 3;
    request.policy = policy_for();
    REQUIRE_OK(coordinator.open_shuffle(request));
    for (int times = 0; times < 2; ++times) {
      const auto payload = coordinator.snapshot_payload();
      REQUIRE_OK(payload);
      REQUIRE_OK(store.compact(payload.value(), store.last_sequence()));
    }
  }
  std::filesystem::remove(root.file("state") / "state.snapshot");
  Coordinating again{root, "again", {"--state-dir", root.file("state").string()}};
  const std::uint16_t port = again.port();
  REQUIRE_NE(port, std::uint16_t{0});
  CoordinatorClient client;
  connect(client, port, ParticipantKind::Consumer, 1, 1);
  const auto status = client.status();
  REQUIRE_OK(status);
  REQUIRE_EQ(status.value().shuffle, kShuffle);
}

SHUFFLE_TEST(contract_tools, a_journal_damaged_from_its_first_record_is_reported) {
  TempDir root{"contract-tools-damaged"};
  std::filesystem::create_directories(root.file("state"));
  {
    std::ofstream file(root.file("state") / "state.journal", std::ios::binary);
    file << std::string(200, 'x');
  }
  Coordinating again{root, "again", {"--state-dir", root.file("state").string()}};
  const std::uint16_t port = again.port();
  REQUIRE_NE(port, std::uint16_t{0});
  CoordinatorClient client;
  connect(client, port, ParticipantKind::Consumer, 1, 1);
  const auto status = client.status();
  REQUIRE_OK(status);
  REQUIRE(status.value().history_incomplete);
}

SHUFFLE_TEST(contract_tools, the_coordinator_refuses_a_number_it_would_cut) {
  TempDir root{"contract-tools-number"};
  Coordinating wrong{root, "wrong", {"--volatile", "--partitions", "4294967297"}};
  REQUIRE_EQ(wrong.port(), std::uint16_t{0});
  const auto ended = wrong.process.ended(0);
  REQUIRE(ended.has_value());
  REQUIRE_EQ(*ended, 2);
}

SHUFFLE_TEST(contract_tools, a_producer_waits_for_a_consumer_that_thinks) {
  TempDir root{"contract-tools-idle"};
  World world{1};
  world.open();
  CoordinatorServer server{world.coordinator, ServerOptions{}};
  REQUIRE_OK(server.start());
  ChildProcess node{SHUFFLE_FABRIC_NODE_TOOL,
                    {"--coordinator", "127.0.0.1:" + std::to_string(server.port()), "--role", "producer", "--id", "1",
                     "--shuffle", kShuffle.to_string(), "--generation", kShuffleGeneration.to_string()},
                    root.file("node.out")};
  std::string endpoint;
  for (int look = 0; look < kLooks && endpoint.empty() && !node.ended(0).has_value(); ++look) {
    const std::string output = node.output();
    const std::size_t begin = output.find("endpoint=127.0.0.1:");
    const std::size_t end = begin == std::string::npos ? begin : output.find(' ', begin);
    if (end != std::string::npos) {
      endpoint = output.substr(begin + 19, end - begin - 19);
    } else {
      pause_between_looks();
    }
  }
  REQUIRE_FALSE(endpoint.empty());

  SocketRuntime runtime;
  auto connected =
      Socket::connect("127.0.0.1", static_cast<std::uint16_t>(std::stoul(endpoint)), 5000, runtime);
  REQUIRE_OK(connected);
  Socket socket = connected.take();
  // Longer than the producer waits for one read, shorter than it takes to look
  // whether the shuffle is over.
  std::this_thread::sleep_for(std::chrono::milliseconds(900));
  ByteWriter request;
  request.put_u64(kShuffle.value());
  request.put_u64(kShuffleGeneration.value());
  request.put_u64(0);  // partition
  request.put_u64(1);  // its generation
  request.put_u64(0);  // chunk
  FrameHeader header;
  header.type = MessageType::ChunkFetchRequest;
  header.sequence = 1;
  Bytes frame;
  REQUIRE_OK(encode_frame(header, request.data(), frame, Limits{}));
  const Status sent = socket.send_all(frame, 5000);
  FrameStream stream{Limits{}};
  Bytes buffer(4096);
  MessageType answered = MessageType::ErrorResponse;
  while (sent.ok()) {
    const auto received = socket.recv_some(buffer, 5000);
    if (!received.ok()) {
      break;
    }
    REQUIRE_OK(stream.feed(std::span<const std::byte>(buffer.data(), received.value())));
    const auto answer = stream.next();
    if (answer.ok()) {
      answered = answer.value().header.type;
      break;
    }
  }
  node.stop();
  REQUIRE_OK(server.stop());
  REQUIRE(answered == MessageType::ChunkFetchResponse);
}

}  // namespace

#else

SHUFFLE_TEST(contract_tools,
             the_programs_are_not_part_of_this_build) {}

#endif
