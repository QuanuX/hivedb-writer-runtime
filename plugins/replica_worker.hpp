// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include <hivedb/journal_delta.hpp>
#include <hivedb/writer.hpp>

#include <condition_variable>
#include <exception>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <unistd.h>
#include <utility>
#include <variant>

namespace hivedb::plugins::writer_detail {
// One secondary session owned entirely by its worker. The producer keeps the
// rows alive and unchanged until the future completes, including on errors.
class ReplicaWorker {
  struct Single {
    Digest parent;
    std::uint64_t id;
    std::span<const Row> rows;
    std::promise<Receipt> result;
    auto append(AppendSession &session) const { return session.append(parent, id, rows); }
  };
  struct Group {
    Digest parent;
    std::span<const AppendRequest> requests;
    std::promise<std::vector<Receipt>> result;
    auto append(AppendSession &session) const { return session.append_group(parent, requests); }
  };
  // The replica is idle until the journal is durable. Use that interval
  // for pure column preparation, never for speculative data-file I/O.
  struct Prepare {
    std::span<const AppendRequest> requests;
    std::promise<journal_detail::PreparedPages> result;
    auto append(AppendSession &) const { return prepack_journal_rows(requests); }
  };
  using Job = std::variant<Single, Group, Prepare>;

  struct State {
    std::mutex mutex;
    std::condition_variable ready;
    std::optional<Job> active;
    bool stopping{};
    std::thread thread;

    void run(const std::filesystem::path &path, std::uint64_t file_id, std::promise<void> started) {
      std::optional<AppendSession> session;
      try {
        session.emplace(path, file_id);
      } catch (...) {
        started.set_exception(std::current_exception());
        return;
      }
      started.set_value();
      std::unique_lock lock(mutex);
      for (;;) {
        ready.wait(lock, [&] { return stopping || active.has_value(); });
        if (!active)
          return;
        // Keep the slot occupied throughout the append. A second submit
        // observes busy immediately instead of queuing behind a disk sync.
        lock.unlock();
        std::visit(
            [&](auto &job) {
              try {
                auto receipt = job.append(*session);
                lock.lock();
                job.result.set_value(std::move(receipt));
              } catch (...) {
                if (!lock.owns_lock())
                  lock.lock();
                job.result.set_exception(std::current_exception());
              }
            },
            *active);
        active.reset();
      }
    }
  };

  const pid_t owner_ = ::getpid();
  std::unique_ptr<State> state_ = std::make_unique<State>();

public:
  ReplicaWorker(const std::filesystem::path &path, std::uint64_t file_id) {
    std::promise<void> started;
    auto ready = started.get_future();
    state_->thread = std::thread(&State::run, state_.get(), path, file_id, std::move(started));
    try {
      ready.get();
    } catch (...) {
      state_->thread.join();
      throw;
    }
  }
  ReplicaWorker(const ReplicaWorker &) = delete;
  ReplicaWorker &operator=(const ReplicaWorker &) = delete;

  ~ReplicaWorker() {
    if (owner_ != ::getpid()) {
      // The owning thread no longer exists in the child. Never touch its
      // inherited synchronization objects. Forked children must exec or exit.
      (void)state_.release();
      return;
    }
    {
      std::lock_guard lock(state_->mutex);
      state_->stopping = true;
    }
    state_->ready.notify_one();
    state_->thread.join();
  }

  [[nodiscard]] auto prepare(std::span<const AppendRequest> requests) {
    return enqueue(Prepare{requests, {}});
  }

  [[nodiscard]] std::future<Receipt> submit(const Digest &parent, std::uint64_t id,
                                            std::span<const Row> rows) {
    return enqueue(Single{parent, id, rows, {}});
  }
  [[nodiscard]] std::future<std::vector<Receipt>> submit(const Digest &parent,
                                                         std::span<const AppendRequest> requests) {
    return enqueue(Group{parent, requests, {}});
  }

private:
  template <class T> auto enqueue(T job) -> decltype(job.result.get_future()) {
    if (owner_ != ::getpid())
      throw Error(Errc::io, "inherited replica worker");
    std::unique_lock lock(state_->mutex);
    if (state_->active || state_->stopping)
      throw Error(Errc::busy, "replica worker unavailable");
    auto future = job.result.get_future();
    state_->active.emplace(std::move(job));
    lock.unlock();
    state_->ready.notify_one();
    return future;
  }
};
} // namespace hivedb::plugins::writer_detail
