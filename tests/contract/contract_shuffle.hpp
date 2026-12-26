// A small shuffle for the contract cases.
//
// Copyright 2026 Summon Software Labs. SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "shuffle/fabric/coordinator.hpp"
#include "shuffle/fabric/hash.hpp"
#include "test_support.hpp"

namespace shuffle::contract {

using namespace shuffle::fabric;
using Bytes = std::vector<std::byte>;

inline constexpr ShuffleId kShuffle{159};
inline constexpr ShuffleGeneration kShuffleGeneration{2};

[[nodiscard]] inline PolicyEnvelope policy_for(ShuffleId shuffle = kShuffle) {
  PolicyEnvelope policy;
  policy.shuffle = shuffle;
  policy.shuffle_generation = kShuffleGeneration;
  policy.generation = PolicyGeneration{1};
  policy.concurrency = ConcurrencyLimits{32, 32, 32};
  policy.waves = WaveLimits{16, 512};
  policy.retry = RetryPolicy{3, 0};
  return policy;
}

[[nodiscard]] inline PartitionManifest manifest_for(std::uint64_t partition, std::uint64_t producer,
                                                    std::uint64_t incarnation, std::uint64_t generation = 1,
                                                    ShuffleId shuffle = kShuffle) {
  const Bytes content =
      synthetic_partition_payload(shuffle, kShuffleGeneration, PartitionId{partition}, PartitionGeneration{generation}, 96);
  auto built = build_manifest(shuffle, kShuffleGeneration, PartitionId{partition}, PartitionGeneration{generation},
                              ProducerId{producer}, IncarnationId{incarnation}, TopologyGeneration{}, content, 64, Limits{});
  REQUIRE_OK(built);
  return built.take();
}

// Keeps every record and refuses the ones the case picks.
class KeepingSink final : public DurableSink {
 public:
  std::vector<Bytes> records{};
  bool refuse_completed{false};

  [[nodiscard]] Status persist(std::span<const std::byte> record) override {
    if (refuse_completed) {
      ByteReader reader{record, Limits{}, "record"};
      const auto kind = peek_record_kind(reader);
      if (kind.ok() && kind.value() == RecordKind::ShuffleState) {
        const auto state = ShuffleStateRecord::decode(reader);
        if (state.ok() && state.value().state == ShuffleState::Completed) {
          return Status{make_error(ErrorCode::PersistenceFailure, "refused by the case")};
        }
      }
    }
    records.emplace_back(record.begin(), record.end());
    return Status{};
  }
};

struct World {
  explicit World(std::uint32_t partition_count = 4, const Limits& limits = {}, ShuffleId identity = kShuffle)
      : partitions(partition_count), shuffle(identity), policy(policy_for(identity)), coordinator(limits, &sink) {}

  std::uint32_t partitions;
  ShuffleId shuffle;
  PolicyEnvelope policy;
  KeepingSink sink{};
  Coordinator coordinator;

  void open() {
    ShuffleOpenRequest request;
    request.shuffle = shuffle;
    request.generation = kShuffleGeneration;
    request.partition_count = partitions;
    request.policy = policy;
    REQUIRE_OK(coordinator.open_shuffle(request));
  }
  void producer(std::uint64_t id, std::uint64_t incarnation = 1) {
    REQUIRE_OK(coordinator.register_producer(ProducerId{id}, IncarnationId{incarnation}, "127.0.0.1:9001"));
  }
  void consumer(std::uint64_t id, std::uint64_t incarnation = 1,
                const PartitionSelection& selection = PartitionSelection::all()) {
    REQUIRE_OK(coordinator.register_consumer(ConsumerId{id}, IncarnationId{incarnation}, "127.0.0.1:9501", selection));
  }
  // One producer makes every partition.
  void produce(std::uint64_t incarnation = 1, std::uint64_t generation = 1) {
    for (std::uint32_t partition = 0; partition < partitions; ++partition) {
      REQUIRE_OK(coordinator.publish_manifest(manifest_for(partition, 1, incarnation, generation, shuffle)));
    }
  }
  [[nodiscard]] std::vector<DispatchGrant> wave() {
    auto plan = coordinator.next_wave();
    REQUIRE_OK(plan);
    return plan.take().grants;
  }
  [[nodiscard]] CommitRequest completion(const DispatchGrant& grant) const {
    const auto accepted = coordinator.manifest_of(grant.partition);
    REQUIRE_OK(accepted);
    const PartitionManifest manifest = accepted.value();
    CommitRequest request;
    request.edge = EdgeKey{grant.partition, grant.partition_generation, grant.consumer};
    request.attempt = grant.attempt;
    request.wave = grant.wave;
    request.shuffle_generation = grant.shuffle_generation;
    request.topology_generation = grant.topology_generation;
    request.policy_generation = grant.policy_generation;
    request.producer = grant.producer;
    request.producer_incarnation = grant.producer_incarnation;
    request.consumer = grant.consumer;
    request.consumer_incarnation = grant.consumer_incarnation;
    request.manifest_digest = grant.manifest_digest;
    request.observed_partition_digest = compute_partition_digest(manifest);
    for (const ChunkDescriptor& chunk : manifest.chunks) {
      request.observed_chunk_digests.push_back(chunk.digest);
    }
    request.bytes = grant.total_bytes;
    request.integrity_verified = true;
    return request;
  }
  void complete(const DispatchGrant& grant) { REQUIRE_OK(coordinator.commit_transfer(completion(grant))); }
  void withdraw_consumer(std::uint64_t id, std::uint64_t incarnation = 1) {
    REQUIRE_OK(coordinator.set_participant_state(ParticipantKind::Consumer, id, IncarnationId{incarnation},
                                                 ParticipantState::Withdrawn));
  }
  [[nodiscard]] ProgressSnapshot progress() const {
    const auto snapshot = coordinator.progress();
    REQUIRE_OK(snapshot);
    return snapshot.value();
  }
  [[nodiscard]] CoordinatorStatus status() const {
    const auto current = coordinator.status();
    REQUIRE_OK(current);
    return current.value();
  }
  [[nodiscard]] Bytes snapshot() const {
    auto payload = coordinator.snapshot_payload();
    REQUIRE_OK(payload);
    return payload.take();
  }
};

}  // namespace shuffle::contract
