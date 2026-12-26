// Contract cases of the completion ledger.
//
// Copyright 2026 Summon Software Labs. SPDX-License-Identifier: Apache-2.0

#include <functional>

#include "contract_shuffle.hpp"
#include "shuffle/fabric/ledger.hpp"

namespace {

using namespace shuffle::contract;

[[nodiscard]] CommitRequest completion_of(std::uint64_t partition, std::uint64_t generation, std::uint64_t consumer) {
  CommitRequest request;
  request.edge = EdgeKey{PartitionId{partition}, PartitionGeneration{generation}, ConsumerId{consumer}};
  request.shuffle_generation = kShuffleGeneration;
  request.producer = ProducerId{1};
  request.producer_incarnation = IncarnationId{1};
  request.consumer = ConsumerId{consumer};
  request.consumer_incarnation = IncarnationId{1};
  request.manifest_digest = sha256("p" + std::to_string(partition) + "g" + std::to_string(generation));
  request.bytes = 10;
  request.integrity_verified = true;
  return request;
}

[[nodiscard]] CompletionLedger ledger_with(const Limits& limits) {
  CompletionLedger ledger{limits};
  ledger.bind(kShuffle, kShuffleGeneration, 4);
  return ledger;
}

// The durable form of a ledger with one completion, field by field as
// docs/persistence.md lists them.
struct Image {
  std::uint64_t record_shuffle{kShuffle.value()};
  std::uint64_t record_generation{1};
  std::uint64_t sequence{1};
  std::vector<std::pair<std::uint64_t, std::uint64_t>> latest{{0, 1}};

  [[nodiscard]] Status decode() const {
    ByteWriter writer;
    writer.put_u64(kShuffle.value());
    writer.put_u64(kShuffleGeneration.value());
    writer.put_u32(4);
    writer.put_u64(2);  // next sequence
    for (int counter = 0; counter < 6; ++counter) {
      writer.put_u64(0);
    }
    writer.put_u32(1);
    writer.put_u64(0);
    writer.put_u64(record_generation);
    writer.put_u64(record_shuffle);
    writer.put_u64(kShuffleGeneration.value());
    writer.put_u64(1);
    writer.put_u64(1);
    writer.put_digest(sha256("manifest"));
    writer.put_u64(10);
    writer.put_u64(1);
    writer.put_u64(sequence);
    writer.put_u64(0);
    writer.put_u32(0);
    writer.put_u32(1);
    writer.put_u64(7);
    writer.put_u32(0);  // no failures
    writer.put_u32(static_cast<std::uint32_t>(latest.size()));
    for (const auto& entry : latest) {
      writer.put_u64(entry.first);
      writer.put_u64(entry.second);
    }
    const Bytes image = writer.take();
    ByteReader reader{image, Limits{}, "ledger"};
    CompletionLedger ledger{Limits{}};
    return ledger.decode(reader, Limits{});
  }
};

SHUFFLE_TEST(contract_ledger, a_large_generation_does_not_meet_another_partition) {
  CompletionLedger ledger = ledger_with(Limits{});
  REQUIRE_OK(ledger.commit(completion_of(1, 1, 7), TickId{1}));
  // Partition 0 was produced 65537 times. That is not partition 1.
  REQUIRE_EQ(ledger.edge_status(EdgeKey{PartitionId{0}, PartitionGeneration{65537}, ConsumerId{7}}).phase,
             EdgePhase::Pending);
  REQUIRE_OK(ledger.commit(completion_of(0, 65537, 7), TickId{1}));
  REQUIRE_EQ(ledger.progress(2, TickId{1}).partitions_committed, std::uint64_t{2});
}

SHUFFLE_TEST(contract_ledger, purging_history_leaves_the_current_completions) {
  Limits limits;
  limits.max_retained_generations = 2;
  CompletionLedger ledger = ledger_with(limits);
  for (std::uint64_t generation = 1; generation <= 5; ++generation) {
    REQUIRE_OK(ledger.commit(completion_of(0, generation, 7), TickId{generation}));
    const ProgressSnapshot progress = ledger.progress(1, TickId{generation});
    REQUIRE_EQ(progress.edges_completed, std::uint64_t{1});
    REQUIRE_EQ(progress.partitions_committed, std::uint64_t{1});
    REQUIRE(progress.accounting_closes());
  }
}

SHUFFLE_TEST(contract_ledger, history_stays_bounded_after_a_restart) {
  Limits limits;
  limits.max_retained_generations = 2;
  CompletionLedger ledger = ledger_with(limits);
  REQUIRE_OK(ledger.commit(completion_of(0, 1, 7), TickId{1}));
  REQUIRE_OK(ledger.commit(completion_of(0, 2, 7), TickId{2}));
  ByteWriter writer;
  REQUIRE_OK(ledger.encode(writer));
  const Bytes image = writer.take();
  CompletionLedger restarted{limits};
  ByteReader reader{image, limits, "ledger"};
  REQUIRE_OK(restarted.decode(reader, limits));
  REQUIRE_OK(restarted.commit(completion_of(0, 3, 7), TickId{3}));
  REQUIRE_OK(restarted.commit(completion_of(0, 4, 7), TickId{4}));
  REQUIRE_EQ(restarted.tracked_partitions(), std::uint64_t{2});
}

SHUFFLE_TEST(contract_ledger, failures_of_superseded_generations_do_not_use_up_the_bound) {
  Limits limits;
  limits.max_retained_generations = 1;
  limits.max_tracked_edges = 4;
  limits.max_wave_grants = 4;
  CompletionLedger ledger = ledger_with(limits);
  for (std::uint64_t generation = 1; generation <= 8; ++generation) {
    REQUIRE_OK(ledger.record_failure(EdgeKey{PartitionId{0}, PartitionGeneration{generation}, ConsumerId{7}},
                                     ErrorCode::ConnectionFailure, false, 1, TickId{1}, TickId{1}));
    REQUIRE_OK(ledger.retire_generation(PartitionId{0}, PartitionGeneration{generation + 1}));
  }
  REQUIRE_OK(ledger.commit(completion_of(0, 9, 7), TickId{2}));
}

SHUFFLE_TEST(contract_ledger, a_failure_code_nobody_can_read_back_is_refused) {
  const CompletionLedger ledger = ledger_with(Limits{});
  const EdgeKey edge{PartitionId{0}, PartitionGeneration{1}, ConsumerId{7}};
  REQUIRE_OK(ledger.validate_failure(edge, ErrorCode::TooManyTrackedEdges));
  REQUIRE_ERROR(ledger.validate_failure(edge, static_cast<ErrorCode>(4000)), ErrorCode::InvalidArgument);
}

SHUFFLE_TEST(contract_ledger, a_completion_newer_than_the_latest_generation_is_refused) {
  REQUIRE_OK(Image{}.decode());
  Image image;
  image.record_generation = 2;
  REQUIRE_ERROR(image.decode(), ErrorCode::StateImpossible);
}

SHUFFLE_TEST(contract_ledger, a_generation_named_twice_is_refused) {
  Image image;
  image.latest = {{0, 5}, {0, 1}};
  REQUIRE_ERROR(image.decode(), ErrorCode::StateCorrupt);
}

SHUFFLE_TEST(contract_ledger, a_generation_of_an_unknown_partition_is_refused) {
  Image image;
  image.latest = {{0, 1}, {9, 1}};
  REQUIRE_ERROR(image.decode(), ErrorCode::StateImpossible);
}

SHUFFLE_TEST(contract_ledger, a_completion_of_another_shuffle_is_refused) {
  Image image;
  image.record_shuffle = 1;
  REQUIRE_ERROR(image.decode(), ErrorCode::StateImpossible);
}

SHUFFLE_TEST(contract_ledger, a_completion_with_a_sequence_still_to_come_is_refused) {
  Image image;
  image.sequence = 2;
  REQUIRE_ERROR(image.decode(), ErrorCode::StateImpossible);
}

}  // namespace
