// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include "durable_file.hpp"
#include <hivedb/journal_delta.hpp>
#include <hivedb/writer_runtime.hpp>

namespace hivedb::plugins::writer_detail {
class CompactLog {
  using Path = std::filesystem::path;
  const Path shadow_, directory_;
  durable::Handle source_, dir_;
  std::size_t end_;
  std::vector<std::uint8_t> tail_;
  void store(std::span<const std::uint8_t> frame, const struct stat &before, CompactPin &next);

public:
  const bool async_prepare;
  CompactPin acknowledged{};
  CompactLog(const Path &shadow, const MirrorHead &head, const CompactJournal &config);
  [[nodiscard]] CompactPin persist(const Receipt &last, const journal_detail::PreparedPages *pages);
};

// Verify the exact chain up to the trusted pin. Only the caller can admit a
// single additional publication by verifying its complete external input.
void restore_log(const std::filesystem::path &directory, const CompactPin &pin,
                 const std::filesystem::path &target, bool pending,
                 const std::function<void(std::span<const std::uint8_t>)> &validate);
} // namespace hivedb::plugins::writer_detail
