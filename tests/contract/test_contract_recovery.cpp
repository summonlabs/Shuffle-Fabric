// Contract cases of the coordinator across restarts.
//
// Copyright 2026 Summon Software Labs. SPDX-License-Identifier: Apache-2.0

#include "contract_shuffle.hpp"

namespace {

using namespace shuffle::contract;

void complete_all(World& world) {
  for (std::vector<DispatchGrant> grants = world.wave(); !grants.empty(); grants = world.wave()) {
    for (const DispatchGrant& grant : grants) {
      world.complete(grant);
    }
  }
}

void start(World& world) {
  world.open();
  world.producer(1);
  world.consumer(1);
  world.produce();
}

SHUFFLE_TEST(contract_recovery, a_completed_shuffle_returns_from_its_snapshot) {
  World world;
  start(world);
  complete_all(world);
  REQUIRE_EQ(world.coordinator.state(), ShuffleState::Completed);
  World restarted;
  REQUIRE_OK(restarted.coordinator.recover(world.snapshot(), {}, false));
  REQUIRE_EQ(restarted.coordinator.state(), ShuffleState::Completed);
  REQUIRE_EQ(restarted.progress().edges_completed, std::uint64_t{4});
}

SHUFFLE_TEST(contract_recovery, a_cancelled_shuffle_returns_from_its_snapshot) {
  World world;
  start(world);
  REQUIRE_OK(world.coordinator.cancel_shuffle(ErrorCode::ShuttingDown));
  World restarted;
  REQUIRE_OK(restarted.coordinator.recover(world.snapshot(), {}, false));
  REQUIRE_EQ(restarted.coordinator.state(), ShuffleState::Cancelled);
  REQUIRE_EQ(restarted.status().reason, ErrorCode::ShuttingDown);
}

SHUFFLE_TEST(contract_recovery, a_ledger_larger_than_one_message_returns) {
  Limits limits;
  limits.max_allocation_bytes = 4096;
  World world{64, limits};
  start(world);
  for (int round = 0; round < 3; ++round) {
    for (const DispatchGrant& grant : world.wave()) {
      world.complete(grant);
    }
  }
  REQUIRE_EQ(world.coordinator.state(), ShuffleState::Open);
  const Bytes snapshot = world.snapshot();
  REQUIRE(snapshot.size() > 4 * 4096);
  World restarted{64, limits};
  REQUIRE_OK(restarted.coordinator.recover(snapshot, {}, false));
  REQUIRE_EQ(restarted.progress().edges_completed, std::uint64_t{48});
}

SHUFFLE_TEST(contract_recovery, more_records_than_one_collection_holds_return) {
  Limits limits;
  limits.max_collection_items = 16;
  World world{24, limits};
  start(world);
  World restarted{24, limits};
  REQUIRE_OK(restarted.coordinator.recover(world.snapshot(), {}, false));
  REQUIRE_EQ(restarted.coordinator.state(), ShuffleState::Open);
}

SHUFFLE_TEST(contract_recovery, an_attempt_from_before_the_restart_is_never_met_again) {
  World world;
  start(world);
  const std::vector<DispatchGrant> old = world.wave();
  REQUIRE_EQ(old.size(), std::size_t{4});
  World restarted;
  REQUIRE_OK(restarted.coordinator.recover({}, world.sink.records, false));
  restarted.producer(1, 2);
  restarted.consumer(1, 2);
  restarted.produce(2, 2);
  REQUIRE_EQ(restarted.wave().size(), std::size_t{4});
  for (const DispatchGrant& grant : old) {
    REQUIRE_ERROR(restarted.coordinator.report_failure(grant.attempt, ErrorCode::AuthorityDenied),
                  ErrorCode::StaleAttempt);
  }
  REQUIRE_EQ(restarted.progress().edges_failed, std::uint64_t{0});
}

SHUFFLE_TEST(contract_recovery, a_second_restart_asks_for_revalidation_again) {
  World world;
  start(world);
  World second;
  REQUIRE_OK(second.coordinator.recover(world.snapshot(), {}, false));
  REQUIRE_EQ(second.coordinator.pending_revalidation(), 2u);
  World third;
  REQUIRE_OK(third.coordinator.recover(second.snapshot(), {}, false));
  REQUIRE_EQ(third.coordinator.pending_revalidation(), 2u);
}

SHUFFLE_TEST(contract_recovery, a_completion_right_before_the_end_is_noticed) {
  World world;
  start(world);
  complete_all(world);
  std::vector<Bytes> journal = world.sink.records;
  journal.pop_back();  // the process ended before the shuffle was marked complete
  World restarted;
  REQUIRE_OK(restarted.coordinator.recover({}, journal, false));
  REQUIRE_EQ(restarted.coordinator.state(), ShuffleState::Completed);
}

SHUFFLE_TEST(contract_recovery, an_old_incarnation_gains_no_authority_by_a_new_endpoint) {
  World world;
  start(world);
  World restarted;
  REQUIRE_OK(restarted.coordinator.recover({}, world.sink.records, false));
  REQUIRE_FALSE(restarted.coordinator
                    .register_consumer(ConsumerId{1}, IncarnationId{1}, "127.0.0.1:9999", PartitionSelection::all())
                    .ok());
  REQUIRE_EQ(restarted.status().active_consumers, 0u);
  restarted.consumer(1, 2);
  REQUIRE_EQ(restarted.status().active_consumers, 1u);
}

SHUFFLE_TEST(contract_recovery, a_snapshot_with_the_ledger_of_another_shuffle_is_refused) {
  World world;
  start(world);
  World other{4, Limits{}, ShuffleId{4711}};
  start(other);
  // The records of one snapshot, followed by the ledger of the other.
  const auto split = [](const Bytes& snapshot) {
    ByteReader reader{snapshot, Limits{}, "snapshot"};
    static_cast<void>(reader.u32());
    const std::uint32_t count = reader.u32();
    std::size_t length = 8;
    for (std::uint32_t index = 0; index < count; ++index) {
      length += 4 + reader.bytes(1u << 20).size();
    }
    REQUIRE(reader.ok());
    return length;
  };
  const Bytes first = world.snapshot();
  const Bytes second = other.snapshot();
  Bytes mixed(first.begin(), first.begin() + static_cast<std::ptrdiff_t>(split(first)));
  mixed.insert(mixed.end(), second.begin() + static_cast<std::ptrdiff_t>(split(second)), second.end());
  World restarted;
  REQUIRE_ERROR(restarted.coordinator.recover(mixed, {}, false), ErrorCode::StateImpossible);
  REQUIRE_EQ(restarted.coordinator.state(), ShuffleState::Closed);
}

}  // namespace
