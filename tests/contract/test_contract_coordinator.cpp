// Contract cases of the coordinator.
//
// Copyright 2026 Summon Software Labs. SPDX-License-Identifier: Apache-2.0

#include "contract_shuffle.hpp"

namespace {

using namespace shuffle::contract;

SHUFFLE_TEST(contract_coordinator, a_failed_edge_waits_the_ticks_of_the_policy) {
  World world{1};
  world.policy.retry = RetryPolicy{3, 5};
  world.open();
  world.producer(1);
  world.consumer(1);
  world.produce();
  const DispatchGrant grant = world.wave().at(0);
  const auto failed = world.coordinator.report_failure(grant.attempt, ErrorCode::ConnectionFailure);
  REQUIRE_OK(failed);
  REQUIRE_EQ(failed.value().ready_at, TickId{5});
  REQUIRE_EQ(world.status().tick, TickId{0});
  REQUIRE(world.wave().empty());
  for (int tick = 0; tick < 5; ++tick) {
    REQUIRE_OK(world.coordinator.advance_tick());
  }
  REQUIRE_EQ(world.wave().size(), std::size_t{1});
}

SHUFFLE_TEST(contract_coordinator, a_new_consumer_incarnation_gets_the_edges_of_the_lost_one) {
  World world;
  world.open();
  world.producer(1);
  world.consumer(1, 1);
  world.produce();
  REQUIRE_EQ(world.wave().size(), std::size_t{4});
  world.consumer(1, 2);
  const std::vector<DispatchGrant> again = world.wave();
  REQUIRE_EQ(again.size(), std::size_t{4});
  for (const DispatchGrant& grant : again) {
    REQUIRE_EQ(grant.consumer_incarnation, IncarnationId{2});
    world.complete(grant);
  }
  REQUIRE_EQ(world.coordinator.state(), ShuffleState::Completed);
}

SHUFFLE_TEST(contract_coordinator, attempts_of_a_lost_producer_give_their_slots_back) {
  World world{2};
  world.policy.concurrency = ConcurrencyLimits{2, 2, 2};
  world.open();
  world.producer(1, 1);
  world.consumer(1);
  world.produce(1, 1);
  REQUIRE_EQ(world.wave().size(), std::size_t{2});
  world.producer(1, 2);
  world.produce(2, 2);
  REQUIRE_EQ(world.wave().size(), std::size_t{2});
}

SHUFFLE_TEST(contract_coordinator, attempts_of_a_superseded_generation_give_their_slots_back) {
  World world{1};
  world.policy.concurrency = ConcurrencyLimits{1, 1, 1};
  world.open();
  world.producer(1);
  world.consumer(1);
  world.produce(1, 1);
  const DispatchGrant old = world.wave().at(0);
  world.produce(1, 2);
  REQUIRE_EQ(world.wave().size(), std::size_t{1});
  REQUIRE_ERROR(world.coordinator.report_failure(old.attempt, ErrorCode::ConnectionFailure), ErrorCode::StaleGeneration);
}

SHUFFLE_TEST(contract_coordinator, a_lost_incarnation_cannot_fail_an_edge) {
  World world;
  world.open();
  world.producer(1);
  world.consumer(1, 1);
  world.produce();
  const DispatchGrant old = world.wave().at(0);
  world.consumer(1, 2);
  REQUIRE_ERROR(world.coordinator.report_failure(old.attempt, ErrorCode::AuthorityDenied), ErrorCode::StaleIncarnation);
  REQUIRE_EQ(world.progress().edges_failed, std::uint64_t{0});
}

SHUFFLE_TEST(contract_coordinator, the_withdrawal_of_the_last_open_consumer_completes_the_shuffle) {
  World world{2};
  world.open();
  world.producer(1);
  world.consumer(1);
  world.consumer(2);
  world.produce();
  for (const DispatchGrant& grant : world.wave()) {
    if (grant.consumer == ConsumerId{1}) {
      world.complete(grant);
    }
  }
  REQUIRE_EQ(world.coordinator.state(), ShuffleState::Open);
  world.withdraw_consumer(2);
  REQUIRE_EQ(world.coordinator.state(), ShuffleState::Completed);
}

// Consumer 1 completes everything and withdraws; consumer 2 has all its edges
// still open.
void leave_one_consumer(World& world) {
  world.open();
  world.producer(1);
  world.consumer(1);
  world.consumer(2);
  world.produce();
  for (const DispatchGrant& grant : world.wave()) {
    if (grant.consumer == ConsumerId{1}) {
      world.complete(grant);
    }
  }
  world.withdraw_consumer(1);
}

SHUFFLE_TEST(contract_coordinator, completions_of_a_withdrawn_consumer_hide_no_open_edge) {
  World world;
  leave_one_consumer(world);
  const ProgressSnapshot progress = world.progress();
  REQUIRE_EQ(progress.edges_required, std::uint64_t{4});
  REQUIRE_EQ(progress.edges_incomplete, std::uint64_t{4});
}

SHUFFLE_TEST(contract_coordinator, completions_of_a_withdrawn_consumer_complete_no_shuffle) {
  World world{4};
  world.policy.concurrency = ConcurrencyLimits{32, 32, 32};
  world.open();
  world.producer(1);
  world.consumer(1);
  world.consumer(2);
  world.produce();
  std::vector<DispatchGrant> others;
  for (const DispatchGrant& grant : world.wave()) {
    if (grant.consumer == ConsumerId{1}) {
      world.complete(grant);
    } else {
      others.push_back(grant);
    }
  }
  world.withdraw_consumer(1);
  REQUIRE_EQ(others.size(), std::size_t{4});
  for (std::size_t index = 0; index < others.size(); ++index) {
    REQUIRE_EQ(world.coordinator.state(), ShuffleState::Open);
    world.complete(others[index]);
  }
  REQUIRE_EQ(world.coordinator.state(), ShuffleState::Completed);
}

SHUFFLE_TEST(contract_coordinator, a_refused_completion_record_is_written_with_the_next_wave) {
  World world{1};
  world.open();
  world.producer(1);
  world.consumer(1);
  world.produce();
  const DispatchGrant grant = world.wave().at(0);
  world.sink.refuse_completed = true;
  world.complete(grant);
  REQUIRE_EQ(world.coordinator.state(), ShuffleState::Open);
  world.sink.refuse_completed = false;
  REQUIRE(world.wave().empty());
  REQUIRE_EQ(world.coordinator.state(), ShuffleState::Completed);
}

SHUFFLE_TEST(contract_coordinator, a_selection_no_restart_could_read_never_becomes_durable) {
  World world;
  world.open();
  const std::size_t before = world.sink.records.size();
  PartitionSelection unsorted;
  unsorted.kind = SelectionKind::List;
  unsorted.list = {PartitionId{3}, PartitionId{1}};
  REQUIRE_FALSE(
      world.coordinator.register_consumer(ConsumerId{1}, IncarnationId{1}, "127.0.0.1:9501", unsorted).ok());
  REQUIRE_EQ(world.sink.records.size(), before);
}

SHUFFLE_TEST(contract_coordinator, an_endpoint_no_restart_could_read_never_becomes_durable) {
  World world;
  world.open();
  const std::size_t before = world.sink.records.size();
  REQUIRE_FALSE(world.coordinator.register_producer(ProducerId{1}, IncarnationId{1}, "\xff\xfe").ok());
  REQUIRE_EQ(world.sink.records.size(), before);
}

SHUFFLE_TEST(contract_coordinator, a_cancellation_no_restart_could_read_is_refused) {
  World world;
  world.open();
  REQUIRE_FALSE(world.coordinator.cancel_shuffle(static_cast<ErrorCode>(5000)).ok());
  REQUIRE_EQ(world.coordinator.state(), ShuffleState::Open);
}

SHUFFLE_TEST(contract_coordinator, a_manifest_published_again_is_the_same_manifest) {
  World world;
  world.open();
  world.producer(1);
  const auto first = world.coordinator.publish_manifest(manifest_for(0, 1, 1));
  REQUIRE_OK(first);
  world.consumer(1);  // the topology moves on
  const auto second = world.coordinator.publish_manifest(manifest_for(0, 1, 1));
  REQUIRE_OK(second);
  REQUIRE_EQ(second.value().manifest_digest, first.value().manifest_digest);
}

SHUFFLE_TEST(contract_coordinator, a_manifest_without_a_generation_is_refused) {
  World world;
  world.open();
  world.producer(1);
  REQUIRE_ERROR(world.coordinator.publish_manifest(manifest_for(0, 1, 1, 0)), ErrorCode::InvalidArgument);
}

SHUFFLE_TEST(contract_coordinator, a_completion_names_the_generations_of_its_attempt) {
  World world{1};
  world.open();
  world.producer(1);
  world.consumer(1);
  world.produce();
  const DispatchGrant grant = world.wave().at(0);
  CommitRequest topology = world.completion(grant);
  topology.topology_generation = topology.topology_generation.next();
  REQUIRE_ERROR(world.coordinator.commit_transfer(topology), ErrorCode::StaleTopology);
  CommitRequest policy = world.completion(grant);
  policy.policy_generation = policy.policy_generation.next();
  REQUIRE_ERROR(world.coordinator.commit_transfer(policy), ErrorCode::StalePolicy);
  CommitRequest wave = world.completion(grant);
  wave.wave = wave.wave.next();
  REQUIRE_ERROR(world.coordinator.commit_transfer(wave), ErrorCode::AttemptSuperseded);
  world.complete(grant);
}

SHUFFLE_TEST(contract_coordinator, the_fan_out_ceiling_stops_the_shuffle) {
  World world{2};
  world.policy.fan = FanBounds{1, 64};
  world.open();
  world.producer(1);
  world.consumer(1);
  world.produce();
  REQUIRE_EQ(world.wave().size(), std::size_t{2});
  world.consumer(2);
  REQUIRE_ERROR(world.coordinator.next_wave(), ErrorCode::FanOutCeilingExceeded);
  world.withdraw_consumer(2);
  REQUIRE_OK(world.coordinator.next_wave());
}

SHUFFLE_TEST(contract_coordinator, the_fan_in_ceiling_stops_the_shuffle) {
  World world{4};
  world.policy.fan = FanBounds{64, 1};
  world.open();
  world.producer(1);
  world.producer(2);
  world.consumer(1);
  REQUIRE_ERROR(world.coordinator.next_wave(), ErrorCode::FanInCeilingExceeded);
}

SHUFFLE_TEST(contract_coordinator, an_incarnation_that_lost_its_authority_is_not_revived) {
  World world;
  world.open();
  world.producer(1, 1);
  REQUIRE_OK(world.coordinator.set_participant_state(ParticipantKind::Producer, 1, IncarnationId{1},
                                                     ParticipantState::Failed));
  REQUIRE_FALSE(world.coordinator
                    .set_participant_state(ParticipantKind::Producer, 1, IncarnationId{1}, ParticipantState::Active)
                    .ok());
  REQUIRE_FALSE(world.coordinator.register_producer(ProducerId{1}, IncarnationId{1}, "127.0.0.1:9001").ok());
  world.producer(1, 2);
  REQUIRE_EQ(world.status().active_producers, 1u);
}

SHUFFLE_TEST(contract_coordinator, a_withdrawn_consumer_requires_nothing_any_more) {
  World world;
  world.open();
  world.consumer(1);
  world.withdraw_consumer(1);
  REQUIRE_FALSE(world.coordinator
                    .set_participant_state(ParticipantKind::Consumer, 1, IncarnationId{1}, ParticipantState::Suspect)
                    .ok());
  REQUIRE_EQ(world.progress().edges_required, std::uint64_t{0});
}

SHUFFLE_TEST(contract_coordinator, a_consumer_keeps_its_terms_within_one_incarnation) {
  World world;
  world.open();
  world.consumer(1);
  world.consumer(1);  // the same words again are no change
  REQUIRE_ERROR(world.coordinator.register_consumer(ConsumerId{1}, IncarnationId{1}, "127.0.0.1:9501",
                                                    PartitionSelection::range(PartitionId{0}, PartitionId{1})),
                ErrorCode::IdentityMismatch);
  REQUIRE_EQ(world.progress().edges_required, std::uint64_t{4});
}

[[nodiscard]] CongestionIntent pressure(std::uint64_t consumer, std::uint32_t level, std::uint64_t observed_at) {
  CongestionIntent intent;
  intent.reporter_kind = ParticipantKind::Consumer;
  intent.reporter_id = 1;
  intent.reporter_incarnation = IncarnationId{1};
  intent.consumer = ConsumerId{consumer};
  intent.level = level;
  intent.policy_generation = PolicyGeneration{1};
  intent.observed_at = TickId{observed_at};
  return intent;
}

SHUFFLE_TEST(contract_coordinator, pressure_on_an_unknown_target_is_refused) {
  World world;
  world.open();
  world.consumer(1);
  REQUIRE_ERROR(world.coordinator.update_congestion(pressure(77, 90, 0)), ErrorCode::UnknownParticipant);
}

SHUFFLE_TEST(contract_coordinator, an_older_reading_does_not_replace_a_newer_one) {
  World world;
  world.open();
  world.producer(1);
  world.consumer(1);
  world.produce();
  REQUIRE_OK(world.coordinator.advance_tick());
  REQUIRE_OK(world.coordinator.advance_tick());
  REQUIRE_OK(world.coordinator.update_congestion(pressure(1, 95, 2)));
  static_cast<void>(world.coordinator.update_congestion(pressure(1, 0, 1)));
  REQUIRE(world.wave().empty());
}

}  // namespace
