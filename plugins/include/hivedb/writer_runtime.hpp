// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#if !defined(HIVEDB_READER_ONLY) && !defined(_WIN32)
#include <chrono>
#include <hivedb/mirrored_writer.hpp>
#include <hivedb/write_plugin.h>

namespace hivedb::plugins {
struct MirrorFiles {
  std::filesystem::path replica, journal;
};
// Opt-in for one segment. The caller supplies a private, durable parent
// and an unused directory name. MirrorFiles::journal is a native working
// image, which can be on scratch storage. Never recover from that image.
struct CompactJournal {
  std::filesystem::path directory;
  bool async_prepare = true;
};

// Retain independently before the first submission and after every reply.
// The chain covers every published frame including superseded slot bytes.
struct CompactPin {
  MirrorHead head{};
  std::uint64_t ordinal{};
  Digest chain{};
  bool operator==(const CompactPin &) const = default;
};
// Optional wall times for a successful publication. The copy phase includes
// dispatch, file syncs and receipt comparison. A single target has no journal.
struct GroupTiming {
  std::chrono::nanoseconds journal{}, copies{};
};
struct WriteProvider {
  std::string capability, name;
  std::uint64_t generation;
  bool builtin;
};

// One owner thread and process. Hold an external exclusive assignment for
// these paths across startup, recovery and use. Save each acknowledged head.
class WriterRuntime {
public:
  WriterRuntime(const std::filesystem::path &primary, const MirrorHead &acknowledged,
                std::optional<MirrorFiles> mirror = {});
  WriterRuntime(const std::filesystem::path &primary, const MirrorHead &acknowledged,
                const MirrorFiles &mirror, const CompactJournal &compact);
  ~WriterRuntime();
  [[nodiscard]] CompactPin compact_pin() const;

  // Offline. Materialize into an unused, durable path under exclusive
  // assignment. For a lost reply supply the original pending group. Then
  // call recover_group using the restored journal before restarting.
  static void restore_compact(const std::filesystem::path &directory, const CompactPin &pin,
                              const std::filesystem::path &target,
                              std::span<const AppendRequest> pending = {});
  WriterRuntime(const WriterRuntime &) = delete;
  WriterRuntime &operator=(const WriterRuntime &) = delete;
  [[nodiscard]] MirrorHead head() const;
  [[nodiscard]] WriteProvider provider(std::string_view capability) const;
  std::uint64_t activate(std::string_view capability, const std::filesystem::path &module,
                         std::uint64_t expected_generation);
  std::uint64_t reset(std::string_view capability, std::uint64_t expected_generation);
  [[nodiscard]] Receipt append(const Digest &parent, std::uint64_t request_id,
                               std::span<const Row> rows);

  // One native publication per target. Retain every input through the call.
  // Only the final receipt advances the externally acknowledged head.
  [[nodiscard]] std::vector<Receipt> append_group(const Digest &parent,
                                                  std::span<const AppendRequest> requests);

  [[nodiscard]] std::vector<Receipt>
  append_group(const Digest &parent, std::span<const AppendRequest> requests, GroupTiming &timing);

  // Destroy the old writer first. Reconcile the one exact outstanding batch
  // from the externally retained parent and input. Absence never publishes.
  [[nodiscard]] static std::optional<Receipt> recover(const std::filesystem::path &primary,
                                                      const MirrorHead &acknowledged,
                                                      std::uint64_t request_id,
                                                      std::span<const Row> rows,
                                                      std::optional<MirrorFiles> mirror = {});

  // Supply the entire original group in order, never just its final request.
  [[nodiscard]] static std::optional<std::vector<Receipt>>
  recover_group(const std::filesystem::path &primary, const MirrorHead &acknowledged,
                std::span<const AppendRequest> requests, std::optional<MirrorFiles> mirror = {});

  // Offline replacement of one lost target. Supply its new, unused path
  // alongside two closed survivors. Fence the old device and keep exclusive
  // ownership of the assignment through reconciliation. Never overwrite.
  static void rebuild(const std::filesystem::path &primary, const MirrorHead &acknowledged,
                      const MirrorFiles &files);
  // Use this overload whenever a request is outstanding. A lost journal
  // requires an exact successor on at least one data file. If publication
  // was interrupted and all paths now exist, resume with recover().
  [[nodiscard]] static std::optional<Receipt>
  rebuild(const std::filesystem::path &primary, const MirrorHead &acknowledged,
          const MirrorFiles &files, std::uint64_t request_id, std::span<const Row> rows);

  [[nodiscard]] static std::optional<std::vector<Receipt>>
  rebuild_group(const std::filesystem::path &primary, const MirrorHead &acknowledged,
                const MirrorFiles &files, std::span<const AppendRequest> requests);

private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
} // namespace hivedb::plugins
#endif
