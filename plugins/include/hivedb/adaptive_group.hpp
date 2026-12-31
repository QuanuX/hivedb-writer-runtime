// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#if !defined(HIVEDB_READER_ONLY) && !defined(_WIN32)
#include <hivedb/reader.hpp>

#include <algorithm>
#include <chrono>

namespace hivedb::plugins {
struct AdaptiveGroupConfig {
  std::size_t normal = 4, burst = 16;
  std::size_t enter = 16, release = 4;
  std::chrono::nanoseconds max_wait = std::chrono::milliseconds(1);
};

// One owner per ordered queue. The caller owns the requests and the timer.
// Choose the prefix once and retain that exact group through reconciliation.
class AdaptiveGroup {
public:
  explicit AdaptiveGroup(AdaptiveGroupConfig config = {}) : config_(config) {
    if (!config.normal || config.normal > config.burst || config.burst > 16 ||
        config.burst > max_group_requests || config.enter < config.burst ||
        config.release >= config.enter || config.max_wait < std::chrono::nanoseconds::zero())
      throw Error(Errc::invalid_input, "invalid adaptive group settings");
  }

  [[nodiscard]] bool high() const noexcept { return high_; }
  [[nodiscard]] std::chrono::nanoseconds max_wait() const noexcept { return config_.max_wait; }

  // Count complete requests, including any that belong to the following
  // segment. Measure age from the oldest request's original enqueue time.
  [[nodiscard]] std::size_t select(std::size_t ready, std::size_t segment_room,
                                   std::chrono::nanoseconds oldest_age, bool flush = false) {
    if (oldest_age < std::chrono::nanoseconds::zero())
      throw Error(Errc::invalid_input, "negative queued request age");
    if (ready >= config_.enter)
      high_ = true;
    else if (ready <= config_.release)
      high_ = false;

    const auto target = std::min(segment_room, high_ ? config_.burst : config_.normal);
    if (ready >= target)
      return target;
    return flush || oldest_age >= config_.max_wait ? ready : 0;
  }

private:
  AdaptiveGroupConfig config_;
  bool high_{};
};
} // namespace hivedb::plugins
#endif
