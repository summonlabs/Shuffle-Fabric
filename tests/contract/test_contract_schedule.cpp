// Contract cases of the wave scheduler and of the policy envelope.
//
// Copyright 2026 Summon Software Labs. SPDX-License-Identifier: Apache-2.0

#include "contract_shuffle.hpp"
#include "fabric_fixture.hpp"
#include "shuffle/fabric/policy.hpp"

namespace {

using namespace shuffle::contract;
using shuffle::test::FabricFixture;

// Four partitions for one consumer, two grants per wave. The first wave is
// planned, its edges are settled by the case, and the cursor stands in the
// middle.
struct HalfWay {
  FabricFixture fixture{4};
  WaveScheduler scheduler{Limits{}};
  std::vector<DispatchGrant> first{};

  explicit HalfWay(TickId retry_at) {
    REQUIRE_OK(fixture.topology().register_producer(ProducerId{1}, IncarnationId{1}, "p"));
    REQUIRE_OK(fixture.topology().register_consumer(ConsumerId{1}, IncarnationId{1}, "c", PartitionSelection::all()));
    fixture.policy().waves = WaveLimits{2, 512};
    shuffle::test::produce_all(fixture);
    REQUIRE_OK(scheduler.configure(fixture.policy(), fixture.topology()));
    auto plan = scheduler.next_wave(fixture.environment(TickId{1}));
    REQUIRE_OK(plan);
    first = plan.take().grants;
    REQUIRE_EQ(first.size(), std::size_t{2});
    // The first edge failed and may be tried again at `retry_at`; the others
    // are complete.
    REQUIRE_OK(scheduler.resolve(first[0].attempt, EdgeOutcome::RetriableFailure, ErrorCode::ConnectionFailure));
    REQUIRE_OK(fixture.ledger().record_failure(EdgeKey{first[0].partition, first[0].partition_generation, ConsumerId{1}},
                                               ErrorCode::ConnectionFailure, false, 1, TickId{1}, retry_at));
    REQUIRE_OK(scheduler.resolve(first[1].attempt, EdgeOutcome::Completed, ErrorCode::Ok));
    for (std::uint32_t partition = 0; partition < 4; ++partition) {
      if (PartitionId{partition} != first[0].partition) {
        REQUIRE_OK(fixture.commit(PartitionId{partition}, PartitionGeneration{1}, ConsumerId{1}, TickId{1}));
      }
    }
  }
};

SHUFFLE_TEST(contract_schedule, a_wave_that_began_in_the_middle_does_not_report_the_end) {
  HalfWay state{TickId{50}};
  const auto plan = state.scheduler.next_wave(state.fixture.environment(TickId{2}));
  REQUIRE_OK(plan);
  REQUIRE(plan.value().grants.empty());
  REQUIRE_FALSE(plan.value().all_resolved);
}

SHUFFLE_TEST(contract_schedule, a_wave_finds_the_work_that_lies_before_its_start) {
  HalfWay state{TickId{1}};
  const auto plan = state.scheduler.next_wave(state.fixture.environment(TickId{2}));
  REQUIRE_OK(plan);
  REQUIRE_EQ(plan.value().grants.size(), std::size_t{1});
  REQUIRE_EQ(plan.value().grants[0].partition, state.first[0].partition);
}

SHUFFLE_TEST(contract_schedule, a_limit_that_does_not_fit_its_field_is_refused) {
  ByteWriter writer;
  REQUIRE_OK(encode_policy(policy_for(), writer));
  Bytes image = writer.take();
  // The envelope ends with twenty 64-bit limits; the fourth is max_string_bytes.
  const std::size_t field = image.size() - 20 * 8 + 3 * 8;
  image[field + 4] = std::byte{1};  // 4096 + 2^32
  ByteReader reader{image, Limits{}, "policy"};
  REQUIRE_ERROR(decode_policy(reader), ErrorCode::MalformedInput);
}

SHUFFLE_TEST(contract_schedule, a_withdrawn_consumer_breaks_no_ceiling) {
  Topology topology{kShuffle, kShuffleGeneration, 4, Limits{}};
  for (std::uint64_t id = 1; id <= 4; ++id) {
    REQUIRE_OK(topology.register_producer(ProducerId{id}, IncarnationId{1}, "p"));
  }
  REQUIRE_OK(topology.register_consumer(ConsumerId{1}, IncarnationId{1}, "c", PartitionSelection::all()));
  PolicyEnvelope policy = policy_for();
  policy.fan = FanBounds{1, 2};
  const auto before = evaluate_policy(topology, policy);
  REQUIRE_OK(before);
  REQUIRE_FALSE(before.value().acceptable());
  REQUIRE_OK(topology.withdraw_consumer(ConsumerId{1}, IncarnationId{1}));
  const auto after = evaluate_policy(topology, policy);
  REQUIRE_OK(after);
  REQUIRE(after.value().acceptable());
}

}  // namespace
