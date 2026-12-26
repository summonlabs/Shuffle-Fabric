// Contract cases of the durable store.
//
// Copyright 2026 Summon Software Labs. SPDX-License-Identifier: Apache-2.0

#include <filesystem>
#include <fstream>

#include "contract_shuffle.hpp"
#include "shuffle/fabric/durable_store.hpp"
#include "temp_dir.hpp"

#if defined(_WIN32)
#include <windows.h>
#endif

namespace {

using namespace shuffle::contract;
using shuffle::test::TempDir;

[[nodiscard]] StoreConfig config_for(const TempDir& root, const Limits& limits = {}) {
  StoreConfig config;
  config.directory = root.path();
  config.limits = limits;
  return config;
}

[[nodiscard]] Bytes text(std::string_view value) {
  const auto bytes = as_bytes(value);
  return Bytes(bytes.begin(), bytes.end());
}

void damage_last_byte(const std::filesystem::path& path) {
  std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
  file.seekg(-1, std::ios::end);
  const char last = static_cast<char>(file.get());
  file.seekp(-1, std::ios::end);
  file.put(static_cast<char>(last ^ 0x55));
  file.close();
  REQUIRE(!file.fail());
}

// One journal record as docs/persistence.md describes it.
void append_record(const std::filesystem::path& path, std::uint64_t sequence, std::string_view value) {
  ByteWriter header;
  header.put_u32(0x4E524A31u);
  header.put_u32(static_cast<std::uint32_t>(value.size()));
  header.put_u64(sequence);
  header.put_u32(crc32c(header.data()));
  header.put_u32(crc32c(as_bytes(value)));
  header.put_raw(as_bytes(value));
  const Bytes image = header.take();
  std::ofstream file(path, std::ios::binary | std::ios::app);
  file.write(reinterpret_cast<const char*>(image.data()), static_cast<std::streamsize>(image.size()));
  file.close();
  REQUIRE(!file.fail());
}

// Records 1 and 2 are folded into two snapshots, record 3 is in the journal.
void two_snapshots_and_a_record(const TempDir& root) {
  DurableStore store{config_for(root)};
  REQUIRE_OK(store.open());
  REQUIRE_OK(store.append(text("one")));
  REQUIRE_OK(store.compact(text("state one"), 1));
  REQUIRE_OK(store.append(text("two")));
  REQUIRE_OK(store.compact(text("state two"), 2));
  REQUIRE_OK(store.append(text("three")));
}

SHUFFLE_TEST(contract_store, an_append_never_outgrows_what_an_open_accepts) {
  TempDir root{"contract-store-full"};
  Limits limits;
  limits.max_state_bytes = 1024;
  limits.max_journal_record_bytes = 512;
  std::uint64_t kept = 0;
  {
    DurableStore store{config_for(root, limits)};
    REQUIRE_OK(store.open());
    const Bytes record(500, std::byte{7});
    while (kept < 20 && store.append(record).ok()) {
      ++kept;
    }
    // A compaction makes room again.
    REQUIRE_EQ(store.last_sequence(), kept);
  }
  DurableStore again{config_for(root, limits)};
  REQUIRE_OK(again.open());
  REQUIRE_EQ(again.recovery().records_replayed, kept);
  REQUIRE_OK(again.compact(text("state"), kept));
  REQUIRE_OK(again.append(text("more")));
}

SHUFFLE_TEST(contract_store, a_missing_record_ends_the_replay) {
  TempDir root{"contract-store-gap"};
  const std::filesystem::path journal = root.file("state.journal");
  append_record(journal, 1, "one");
  append_record(journal, 2, "two");
  append_record(journal, 4, "four");
  DurableStore store{config_for(root)};
  REQUIRE_OK(store.open());
  REQUIRE_EQ(store.recovery().records_replayed, std::uint64_t{2});
  REQUIRE(store.recovery().tail == JournalTailStatus::Corrupt);
  REQUIRE_EQ(store.last_sequence(), std::uint64_t{2});
}

SHUFFLE_TEST(contract_store, records_behind_a_damaged_snapshot_are_not_applied_to_an_older_one) {
  TempDir root{"contract-store-fallback"};
  two_snapshots_and_a_record(root);
  damage_last_byte(root.file("state.snapshot"));
  DurableStore store{config_for(root)};
  REQUIRE_OK(store.open());
  REQUIRE(store.recovery().snapshot_from_previous);
  REQUIRE_EQ(store.recovery().snapshot_sequence, std::uint64_t{1});
  // Record 2 is gone with the snapshot, so record 3 does not follow.
  REQUIRE(store.records().empty());
  REQUIRE(store.recovery().tail == JournalTailStatus::Corrupt);
}

SHUFFLE_TEST(contract_store, records_behind_a_lost_snapshot_are_no_beginning) {
  TempDir root{"contract-store-lost"};
  two_snapshots_and_a_record(root);
  std::filesystem::remove(root.file("state.snapshot"));
  std::filesystem::remove(root.file("state.snapshot.prev"));
  DurableStore store{config_for(root)};
  REQUIRE_OK(store.open());
  REQUIRE(store.records().empty());
  REQUIRE(store.recovery().bytes_discarded > 0);
}

SHUFFLE_TEST(contract_store, records_after_a_compaction_that_dropped_some_are_kept) {
  // The one gap that is meant: compact() with a lower sequence discards the
  // records above it.
  TempDir root{"contract-store-meant"};
  {
    DurableStore store{config_for(root)};
    REQUIRE_OK(store.open());
    REQUIRE_OK(store.append(text("one")));
    REQUIRE_OK(store.append(text("two")));
    REQUIRE_OK(store.compact(text("state one"), 1));
    REQUIRE_OK(store.append(text("three")));
  }
  DurableStore store{config_for(root)};
  REQUIRE_OK(store.open());
  REQUIRE_EQ(store.records().size(), std::size_t{1});
}

SHUFFLE_TEST(contract_store, the_damage_of_the_only_snapshot_is_named) {
  TempDir root{"contract-store-named"};
  two_snapshots_and_a_record(root);
  std::filesystem::remove(root.file("state.snapshot"));
  damage_last_byte(root.file("state.snapshot.prev"));
  DurableStore store{config_for(root)};
  REQUIRE_ERROR(store.open(), ErrorCode::ChecksumMismatch);
}

#if defined(_WIN32)
SHUFFLE_TEST(contract_store, a_journal_that_could_not_be_emptied_takes_no_record) {
  TempDir root{"contract-store-mapped"};
  DurableStore store{config_for(root)};
  REQUIRE_OK(store.open());
  REQUIRE_OK(store.append(text("one")));
  // Windows does not cut a file while a view of it is mapped.
  const HANDLE file =
      ::CreateFileW(root.file("state.journal").c_str(), GENERIC_READ,
                    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING, 0, nullptr);
  REQUIRE(file != INVALID_HANDLE_VALUE);
  const HANDLE mapping = ::CreateFileMappingW(file, nullptr, PAGE_READONLY, 0, 0, nullptr);
  REQUIRE(mapping != nullptr);
  void* const view = ::MapViewOfFile(mapping, FILE_MAP_READ, 0, 0, 0);
  REQUIRE(view != nullptr);
  const Status compacted = store.compact(text("state one"), 1);
  const auto appended = store.append(text("two"));
  ::UnmapViewOfFile(view);
  ::CloseHandle(mapping);
  ::CloseHandle(file);
  REQUIRE_ERROR(compacted, ErrorCode::PersistenceFailure);
  REQUIRE_ERROR(appended, ErrorCode::PersistenceFailure);
}
#endif

}  // namespace
