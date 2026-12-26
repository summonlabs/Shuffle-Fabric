// Contract cases of the coordinator service over loopback TCP.
//
// Copyright 2026 Summon Software Labs. SPDX-License-Identifier: Apache-2.0

#include <array>
#include <atomic>
#include <thread>

#include "contract_shuffle.hpp"
#include "shuffle/fabric/service.hpp"

namespace {

using namespace shuffle::contract;

struct Served {
  World world;
  CoordinatorServer server;

  Served(std::uint32_t partitions, const ServerOptions& options) : world{partitions}, server{world.coordinator, options} {}

  void connect(CoordinatorClient& client, ParticipantKind kind, std::uint64_t id, std::uint64_t incarnation = 1,
               std::uint32_t timeout_ms = 5000) {
    REQUIRE_OK(try_connect(client, kind, id, incarnation, timeout_ms));
  }
  [[nodiscard]] Status try_connect(CoordinatorClient& client, ParticipantKind kind, std::uint64_t id,
                                   std::uint64_t incarnation, std::uint32_t timeout_ms) {
    ClientOptions options;
    options.port = server.port();
    options.identity = SessionIdentity{kind, id, IncarnationId{incarnation}, 1};
    options.connect_timeout_ms = timeout_ms;
    return client.connect(options);
  }
};

// Two consumers and one producer are registered before the server starts.
void start_with_two_consumers(Served& served) {
  served.world.open();
  served.world.producer(1);
  served.world.consumer(1);
  served.world.consumer(2);
  served.world.produce();
  REQUIRE_OK(served.server.start());
}

SHUFFLE_TEST(contract_service, handing_an_attempt_back_uses_up_no_retry) {
  Served served{2, ServerOptions{}};
  start_with_two_consumers(served);
  CoordinatorClient first;
  served.connect(first, ParticipantKind::Consumer, 1);
  // Every wave carries the grants of consumer 2 as well. Consumer 1 cannot use
  // them and gives them back, more often than an edge may be tried.
  for (int round = 0; round < 5; ++round) {
    const auto plan = first.next_wave();
    REQUIRE_OK(plan);
    for (const DispatchGrant& grant : plan.value().grants) {
      if (grant.consumer == ConsumerId{2}) {
        REQUIRE_OK(first.report_failure(grant.attempt, ErrorCode::AmbiguousOutcome));
      }
    }
  }
  const auto progress = first.progress();
  REQUIRE_OK(progress);
  REQUIRE_EQ(progress.value().edges_failed, std::uint64_t{0});
}

SHUFFLE_TEST(contract_service, a_stranger_cannot_fail_an_edge) {
  Served served{1, ServerOptions{}};
  start_with_two_consumers(served);
  CoordinatorClient first;
  served.connect(first, ParticipantKind::Consumer, 1);
  const auto plan = first.next_wave();
  REQUIRE_OK(plan);
  std::uint32_t own = 0;
  for (const DispatchGrant& grant : plan.value().grants) {
    const auto outcome = first.report_failure(grant.attempt, ErrorCode::DigestMismatch);
    REQUIRE_OK(outcome);
    // Its own edge fails for good, that of consumer 2 does not.
    REQUIRE_EQ(outcome.value().permanent, grant.consumer == ConsumerId{1});
    own += grant.consumer == ConsumerId{1} ? 1u : 0u;
  }
  REQUIRE_EQ(own, 1u);
  const auto progress = first.progress();
  REQUIRE_OK(progress);
  REQUIRE_EQ(progress.value().edges_failed, std::uint64_t{1});
}

SHUFFLE_TEST(contract_service, a_wave_never_grants_more_than_its_answer_carries) {
  ServerOptions options;
  options.limits.max_frame_payload_bytes = 2048;
  Served served{16, options};
  served.world.open();
  served.world.producer(1);
  served.world.consumer(1);
  served.world.produce();
  REQUIRE_OK(served.server.start());
  CoordinatorClient client;
  served.connect(client, ParticipantKind::Consumer, 1);
  const auto plan = client.next_wave();
  REQUIRE_OK(plan);
  REQUIRE_FALSE(plan.value().grants.empty());
  const auto status = client.status();
  REQUIRE_OK(status);
  REQUIRE_EQ(static_cast<std::size_t>(status.value().in_flight), plan.value().grants.size());
}

SHUFFLE_TEST(contract_service, a_refused_peer_that_keeps_talking_does_not_hold_the_server) {
  ServerOptions options;
  options.max_sessions = 1;
  Served served{1, options};
  served.world.open();
  REQUIRE_OK(served.server.start());
  CoordinatorClient first;
  served.connect(first, ParticipantKind::Consumer, 1);

  SocketRuntime runtime;
  auto refused = Socket::connect("127.0.0.1", served.server.port(), 5000, runtime);
  REQUIRE_OK(refused);
  Socket peer = refused.take();
  std::atomic<bool> done{false};
  std::thread talker{[&peer, &done] {
    const std::array<std::byte, 64> noise{};
    while (!done.load() && peer.send_all(noise, 100).ok()) {
    }
  }};
  while (served.server.stats().refused_sessions == 0) {
    std::this_thread::yield();
  }
  static_cast<void>(first.close());
  while (served.server.stats().active_sessions != 0) {
    std::this_thread::yield();
  }
  CoordinatorClient next;
  const Status connected = served.try_connect(next, ParticipantKind::Consumer, 2, 1, 5000);
  done.store(true);
  talker.join();
  peer.close();
  REQUIRE_OK(connected);
}

}  // namespace
