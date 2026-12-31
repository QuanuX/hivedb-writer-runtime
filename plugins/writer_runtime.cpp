// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include "compact_journal.hpp"
#include "durable_file.hpp"
#include "module.hpp"
#include "replica_worker.hpp"
#include <algorithm>
#include <array>
#include <hivedb/writer_runtime.hpp>
#include <thread>
#include <type_traits>
#include <unistd.h>

namespace hivedb::plugins {
namespace {
using U = std::uint64_t;
using Path = std::filesystem::path;
using Requests = std::span<const AppendRequest>;
using Receipts = std::vector<Receipt>;
using Rows = std::span<const Row>;
using Tick = hivedb_plugin_tick_v1;
using Batch = hivedb_write_batch_v1;
using Descriptor = hivedb_write_descriptor_v1;
constexpr std::string_view admission = HIVEDB_ADMISSION_V1;
constexpr std::string_view dispatch = HIVEDB_DISPATCH_V1;

void check(bool ok, Errc code, const char *message) {
  if (!ok)
    throw Error(code, message);
}

void distinct(const Path &primary, const std::optional<MirrorFiles> &files) {
  if (!files)
    return;
  auto different = [](const Path &a, const Path &b) {
    std::error_code ec;
    bool alias = std::filesystem::equivalent(a, b, ec);
    check(!ec, Errc::io, "cannot inspect mirror files");
    check(!alias, Errc::conflict, "mirror files must be distinct");
  };
  different(primary, files->replica);
  different(primary, files->journal);
  different(files->replica, files->journal);
}

void validate_requests(Requests requests) {
  check(!requests.empty(), Errc::invalid_input, "empty group");
  check(requests.size() <= max_group_requests, Errc::capacity, "group exceeds native limit");
  for (std::size_t i = 0; i < requests.size(); ++i) {
    const auto &r = requests[i];
    check(r.request_id && !r.rows.empty() && r.rows.size() <= max_batch_rows, Errc::invalid_input,
          "invalid tick batch");
    for (const auto &prev : requests.first(i))
      check(prev.request_id != r.request_id, Errc::conflict, "duplicate request in group");
  }
}

void validate_next(MirrorHead h, Requests requests) {
  for (const auto &r : requests) {
    check(h.last_seq <= Limits{}.max_rows && h.generation < Limits{}.max_generations &&
              r.rows.size() <= Limits{}.max_rows - h.last_seq,
          Errc::capacity, "group exceeds native limits");
    for (const auto &row : r.rows)
      check(row.arrival_seq == ++h.last_seq, Errc::invalid_input, "noncontiguous arrival");
    ++h.generation;
  }
}

// Accept the external floor or one complete native publication above it.
void verify_head(const Snapshot &snap, const MirrorHead &h, std::size_t width = 0) {
  check(snap.version() == 2 && !snap.degraded(), Errc::corrupt, "a healthy D02 file is required");
  check(snap.file_id() == h.file_id && snap.stream() == h.stream && snap.epoch() == h.epoch &&
            (snap.generation() == h.generation ||
             (snap.generation() > h.generation && snap.generation() - h.generation == width)),
        Errc::stale_head, "unexpected writer identity or generation");
  auto receipts = snap.receipts();
  check(receipts.size() == snap.generation(), Errc::corrupt, "receipt count mismatch");
  auto prior = h.generation ? receipts[h.generation - 1] : Receipt{};
  check(prior.root == h.root && prior.last_seq == h.last_seq, Errc::stale_head,
        "acknowledged parent is absent");
}

Snapshot inspect(const Path &path, const MirrorHead &h) {
  auto snap = open_snapshot(path);
  verify_head(snap, h);
  return snap;
}

void verify_receipts(MirrorHead h, Requests requests, std::span<const Receipt> receipts,
                     Errc failure) {
  check(receipts.size() == requests.size(), failure, "unexpected receipt count");
  for (std::size_t i = 0; i < requests.size(); ++i) {
    const auto &r = receipts[i];
    check(r.generation == h.generation + 1 && r.request_id == requests[i].request_id &&
              r.first_seq == h.last_seq + 1 && r.last_seq == requests[i].rows.back().arrival_seq,
          failure, "unexpected durable receipt");
    ++h.generation;
    h.last_seq = r.last_seq;
  }
}

std::optional<Receipts> verify_image(std::span<const std::uint8_t> image, const MirrorHead &h,
                                     Requests requests, bool exact) {
  const auto snap = exact ? decode_exact(image) : decode(image);
  verify_head(snap, h, requests.size());
  if (snap.generation() == h.generation) {
    for (const auto &r : requests)
      check(!snap.resolve(r.request_id), Errc::conflict, "pending request already acknowledged");
    return {};
  }
  // D02 decode verified both slot hashes and their publication delta. The
  // receipt chain alone cannot distinguish adjacent commits from one group.
  auto generation = [&](std::size_t slot) {
    U value = 0;
    for (std::size_t i = 0; i < 8; ++i)
      value |= U(image[slot + 16 + i]) << (8 * i);
    return value;
  };
  check(std::min(generation(0), generation(4096)) == h.generation, Errc::conflict,
        "pending group does not start at the last publication boundary");
  const auto receipts = snap.receipts().last(requests.size());
  verify_receipts(h, requests, receipts, Errc::conflict);
  check(receipts.back().root == snap.root(), Errc::conflict, "wrong pending head");
  for (std::size_t i = 0; i < requests.size(); ++i) {
    const auto &r = requests[i];
    check(std::ranges::equal(r.rows, snap.rows().subspan(receipts[i].first_seq - 1, r.rows.size())),
          Errc::conflict, "pending input differs from the committed successor");
  }
  return Receipts(receipts.begin(), receipts.end());
}

Batch batch_view(const MirrorHead &h, U id, std::span<const Tick> ticks, bool mirrored) {
  Batch b{sizeof(Batch), mirrored ? 2u : 1u, h.stream, h.epoch,      h.file_id,
          h.generation,  h.last_seq,         id,       ticks.size(), {},
          ticks.data()};
  std::copy(h.root.begin(), h.root.end(), b.parent_root);
  return b;
}

struct Policy {
  WriteProvider info;
  std::unique_ptr<runtime_detail::Module> module;
  Descriptor api{};

  explicit Policy(std::string_view capability, U generation = 1)
      : info{std::string(capability), "native", generation, true} {}

  int decide(const Batch &batch) const {
    const bool filter = info.capability == admission;
    if (!module)
      return filter ? HIVEDB_ACCEPT_BATCH : HIVEDB_SERIAL_COPIES;
    int result;
    try {
      result = api.decide(&batch);
    } catch (...) {
      throw Error(Errc::invalid_input, "write policy threw");
    }
    check(filter ? (result == HIVEDB_ACCEPT_BATCH || result == HIVEDB_REJECT_BATCH)
                 : (result == HIVEDB_SERIAL_COPIES || result == HIVEDB_PARALLEL_COPIES),
          Errc::invalid_input, "invalid write policy decision");
    return result;
  }

  void load(const Path &path, bool mirrored) {
    module = std::make_unique<runtime_detail::Module>(path);
    auto query = module->symbol<hivedb_write_entry_v1>(path, "hivedb_write_query_v1");
    const Descriptor *d;
    try {
      d = query();
    } catch (...) {
      throw Error(Errc::invalid_input, "write module query threw");
    }
    check(d && d->size == sizeof(Descriptor) && d->abi == HIVEDB_WRITE_ABI_V1 &&
              d->core == HIVEDB_PLUGIN_CORE_V010 && d->format == HIVEDB_PLUGIN_D02 &&
              d->batch_size == sizeof(Batch) && d->tick_size == sizeof(Tick) && !d->reserved[0] &&
              !d->reserved[1] && d->decide &&
              runtime_detail::label(d->capability) == info.capability &&
              runtime_detail::label(d->provider) != "native",
          Errc::unsupported_feature, "incompatible write policy");
    api = *d;
    info.name = runtime_detail::label(api.provider);
    info.builtin = false;
    std::array<Tick, 2> sample{{{1, 12, 8, 50}, {2, 11, 6, 51}}};
    (void)decide(batch_view({1, 1, 1, 0, 0, {}}, 1, sample, mirrored));
  }
};
} // namespace

struct WriterRuntime::Impl {
  const pid_t process = ::getpid();
  const std::thread::id owner = std::this_thread::get_id();
  MirrorHead acknowledged;
  bool fenced = false, active = false;
  Policy filter{admission}, delivery{dispatch};
  std::unique_ptr<AppendSession> primary, journal;
  std::unique_ptr<writer_detail::ReplicaWorker> secondary;
  std::unique_ptr<writer_detail::CompactLog> compact;
  std::vector<Tick> scratch;
  std::vector<U> known;

  Impl(const Path &path, const MirrorHead &h, const std::optional<MirrorFiles> &files,
       const CompactJournal *log = nullptr)
      : acknowledged(h) {
    distinct(path, files);
    auto snap = inspect(path, h);
    known.reserve(Limits{}.max_generations);
    for (const auto &receipt : snap.receipts())
      known.push_back(receipt.request_id);
    if (files) {
      (void)inspect(files->journal, h);
      (void)inspect(files->replica, h);
      journal = std::make_unique<AppendSession>(files->journal, h.file_id);
      secondary = std::make_unique<writer_detail::ReplicaWorker>(files->replica, h.file_id);
    }
    primary = std::make_unique<AppendSession>(path, h.file_id);
    if (log)
      compact = std::make_unique<writer_detail::CompactLog>(files->journal, h, *log);
  }

  void owner_check() const {
    check(process == ::getpid() && owner == std::this_thread::get_id(), Errc::busy,
          "writer belongs to one thread and process");
  }
  struct Operation {
    Impl &writer;
    explicit Operation(Impl &w) : writer(w) {
      w.owner_check();
      check(!w.active, Errc::busy, "reentrant writer operation");
      check(!w.fenced, Errc::outcome_unknown, "close and reconcile the pending write");
      w.active = true;
    }
    ~Operation() { writer.active = false; }
  };

  Policy &policy(std::string_view capability) {
    if (capability == admission)
      return filter;
    check(capability == dispatch && secondary, Errc::unsupported_feature,
          "unknown or unavailable writer capability");
    return delivery;
  }

  U replace(std::string_view capability, const Path *module, U expected) {
    Operation operation(*this);
    auto &slot = policy(capability);
    check(expected == slot.info.generation, Errc::conflict, "write provider generation changed");
    check(expected != UINT64_MAX, Errc::capacity, "provider generation exhausted");
    Policy next(capability, expected + 1);
    if (module)
      next.load(*module, bool(secondary));
    slot = std::move(next);
    return expected + 1;
  }

  bool plan(U id, Rows rows) {
    if (!filter.module && !delivery.module)
      return false;
    scratch.clear();
    scratch.reserve(rows.size());
    for (auto &r : rows)
      scratch.push_back({r.arrival_seq, r.ingress_ns, r.exchange_ns, r.value});
    auto consult = [&](const Policy &p) {
      auto decision = p.decide(batch_view(acknowledged, id, scratch, bool(secondary)));
      // Policy modules can inspect a disposable copy. The caller's input
      // and the native commit buffers are never exposed to a provider.
      check(std::ranges::equal(rows, scratch,
                               [](auto &r, auto &t) {
                                 return r ==
                                        Row{t.arrival_seq, t.ingress_ns, t.exchange_ns, t.value};
                               }),
            Errc::conflict, "write policy changed the batch");
      return decision;
    };
    if (filter.module)
      check(consult(filter) == HIVEDB_ACCEPT_BATCH, Errc::invalid_input,
            "batch rejected by policy");
    return delivery.module && consult(delivery) == HIVEDB_PARALLEL_COPIES;
  }

  template <class Result, bool Profile = false>
  Result publish(const Digest &parent, Requests requests, GroupTiming *timing = nullptr) {
    using Clock = std::chrono::steady_clock;
    using Ns = std::chrono::nanoseconds;
    Operation operation(*this);
    validate_requests(requests);
    const auto seen = [&](const AppendRequest &r) {
      return std::find(known.begin(), known.end(), r.request_id) != known.end();
    };
    const bool retry = seen(requests.front());
    for (const auto &r : requests.subspan(1))
      check(seen(r) == retry, Errc::conflict, "mixed retry and new requests");
    bool parallel = false;
    if (!retry) {
      check(parent == acknowledged.root, Errc::stale_head, "unexpected append parent");
      validate_next(acknowledged, requests);
      // Every member sees the same published parent. A single veto stops
      // publication, and parallel dispatch requires unanimous approval.
      parallel = true;
      for (const auto &r : requests)
        parallel &= plan(r.request_id, r.rows);
    }
    const auto &first = requests.front();
    auto write = [&](AppendSession &session) {
      if constexpr (std::is_same_v<Result, Receipt>)
        return session.append(parent, first.request_id, first.rows);
      else
        return session.append_group(parent, requests);
    };
    auto dispatch_copy = [&] {
      if constexpr (std::is_same_v<Result, Receipt>)
        return secondary->submit(parent, first.request_id, first.rows);
      else
        return secondary->submit(parent, requests);
    };
    // Native retries still verify the original rows and parent on all targets.
    bool intent = false;
    try {
      Clock::time_point start{}, copies{};
      if constexpr (Profile)
        start = Clock::now();
      std::future<journal_detail::PreparedPages> prepared;
      if (compact && !retry && compact->async_prepare)
        prepared = secondary->prepare(requests);
      Result result;
      try {
        result = write(secondary ? *journal : *primary);
      } catch (...) {
        if (prepared.valid())
          prepared.wait();
        throw;
      }
      std::optional<CompactPin> next;
      if (compact && !retry) {
        intent = true;
        std::optional<journal_detail::PreparedPages> pages;
        if (prepared.valid())
          pages.emplace(prepared.get());
        const auto persist = [&](std::span<const Receipt> receipts) {
          verify_receipts(acknowledged, requests, receipts, Errc::outcome_unknown);
          next = compact->persist(receipts.back(), pages ? &*pages : nullptr);
        };
        if constexpr (std::is_same_v<Result, Receipt>)
          persist({&result, 1});
        else
          persist(result);
      }
      if constexpr (Profile)
        copies = secondary ? Clock::now() : start;
      if (secondary) {
        intent = true;
        std::future<Result> pending;
        if (parallel)
          pending = dispatch_copy();
        Result left;
        try {
          left = write(*primary);
        } catch (...) {
          // Never return while another thread can still read the caller's spans.
          if (pending.valid())
            pending.wait();
          throw;
        }
        if (!parallel)
          pending = dispatch_copy();
        auto right = pending.get();
        check(left == result && right == result, Errc::outcome_unknown, "mirror receipts diverged");
      }
      Clock::time_point end{};
      if constexpr (Profile)
        end = Clock::now();
      if (!retry) {
        auto advance = [&](std::span<const Receipt> receipts) {
          verify_receipts(acknowledged, requests, receipts, Errc::outcome_unknown);
          for (const auto &r : receipts)
            known.push_back(r.request_id);
          const auto &head = receipts.back();
          acknowledged.generation = head.generation;
          acknowledged.last_seq = head.last_seq;
          acknowledged.root = head.root;
        };
        if constexpr (std::is_same_v<Result, Receipt>)
          advance({&result, 1});
        else
          advance(result);
        if (next)
          compact->acknowledged = *next;
      }
      if constexpr (Profile)
        *timing = {std::chrono::duration_cast<Ns>(copies - start),
                   std::chrono::duration_cast<Ns>(end - copies)};
      return result;
    } catch (const Error &error) {
      if (!intent && error.code() != Errc::outcome_unknown)
        throw;
    } catch (...) {
      // A failed allocation or transport after dispatch may hide a commit.
    }
    fenced = true;
    throw Error(Errc::outcome_unknown, "publication uncertain, close and reconcile exact input");
  }
};

WriterRuntime::WriterRuntime(const Path &p, const MirrorHead &h, std::optional<MirrorFiles> mirror)
    : impl_(std::make_unique<Impl>(p, h, mirror)) {}
WriterRuntime::WriterRuntime(const Path &p, const MirrorHead &h, const MirrorFiles &mirror,
                             const CompactJournal &compact)
    : impl_(std::make_unique<Impl>(p, h, mirror, &compact)) {}
WriterRuntime::~WriterRuntime() = default;

CompactPin WriterRuntime::compact_pin() const {
  impl_->owner_check();
  check(bool(impl_->compact), Errc::unsupported_feature, "no compact journal");
  return impl_->compact->acknowledged;
}

void WriterRuntime::restore_compact(const Path &directory, const CompactPin &pin,
                                    const Path &target, Requests pending) {
  if (!pending.empty()) {
    validate_requests(pending);
    validate_next(pin.head, pending);
  }
  writer_detail::restore_log(directory, pin, target, !pending.empty(), [&](auto bytes) {
    check(verify_image(bytes, pin.head, pending, true).has_value(), Errc::outcome_unknown,
          "unproven pending journal publication");
  });
}
MirrorHead WriterRuntime::head() const {
  impl_->owner_check();
  return impl_->acknowledged;
}
WriteProvider WriterRuntime::provider(std::string_view key) const {
  impl_->owner_check();
  return impl_->policy(key).info;
}
U WriterRuntime::activate(std::string_view key, const Path &path, U expected) {
  return impl_->replace(key, &path, expected);
}
U WriterRuntime::reset(std::string_view key, U expected) {
  return impl_->replace(key, nullptr, expected);
}
Receipt WriterRuntime::append(const Digest &parent, U id, Rows rows) {
  const AppendRequest request{id, rows};
  return impl_->publish<Receipt>(parent, {&request, 1});
}
Receipts WriterRuntime::append_group(const Digest &parent, Requests requests) {
  return impl_->publish<Receipts>(parent, requests);
}
Receipts WriterRuntime::append_group(const Digest &parent, Requests requests, GroupTiming &timing) {
  timing = {};
  return impl_->publish<Receipts, true>(parent, requests, &timing);
}

namespace {
// Recovery is offline. Hold both survivor locks through exclusive publication.
// Copy the verified wire image so original group boundaries and receipts survive.
using durable::Handle;

struct Survivor {
  const Path &path;
  Handle file;
  struct stat initial{};
  std::array<std::uint8_t, 8192> slots;
  std::optional<Receipts> next;

  explicit Survivor(const Path &p)
      : path(p), file(::open(p.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)) {
    file.lock();
    initial = file.inspect(p);
  }
  std::size_t size() const { return static_cast<std::size_t>(initial.st_size); }
  bool current() const { return file.named(AT_FDCWD, path.c_str()) && file.unchanged(initial); }
  void verify(std::span<std::uint8_t> storage, const MirrorHead &h, Requests requests) {
    auto image = storage.first(size());
    file.read(image);
    next = verify_image(image, h, requests, true);
    std::ranges::copy(image.first(slots.size()), slots.begin());
    check(current(), Errc::io, "survivor changed during verification");
  }
  void recheck(std::span<const std::uint8_t> source, std::span<std::uint8_t> scratch) const {
    // Equal D02 roots bind the same contiguous chunk/footer bytes. The two
    // slots can legitimately differ with publication history, so pin each
    // survivor's own slots and compare only its verified data prefix.
    file.compare(0, slots, scratch);
    file.compare(slots.size(), source.first(size()).subspan(slots.size()), scratch);
  }
};

void publish_copy(const Path &target, const Survivor &source, const Survivor &peer,
                  std::span<const std::uint8_t> image) {
  durable::publish(
      target, image,
      [&](auto &buffer) {
        source.recheck(image, buffer);
        peer.recheck(image, buffer);
      },
      [&] { return source.current() && peer.current(); }, [](const char *) {});
}

std::optional<Receipts> replace_missing(const Path &primary, const MirrorHead &h,
                                        const MirrorFiles &files, Requests requests) {
  std::array<const Path *, 2> survivors{};
  std::size_t count = 0;
  const Path *missing = nullptr;
  struct stat first_identity{};
  for (const auto *path : {&files.journal, &primary, &files.replica}) {
    check(path->has_filename() && path->native().find('\0') == std::string::npos,
          Errc::invalid_input, "invalid rebuild path");
    struct stat info{};
    if (::lstat(path->c_str(), &info) != 0) {
      check(errno == ENOENT, Errc::io, "cannot inspect rebuild path");
      check(!missing, Errc::conflict, "two survivors required");
      missing = path;
    } else {
      check(S_ISREG(info.st_mode) && info.st_nlink == 1, Errc::conflict, "invalid survivor path");
      check(count < survivors.size(), Errc::conflict, "replacement already exists");
      if (count == 0)
        first_identity = info;
      else
        check(info.st_dev != first_identity.st_dev || info.st_ino != first_identity.st_ino,
              Errc::conflict, "survivors must be distinct");
      survivors[count++] = path;
    }
  }
  check(missing && count == 2, Errc::conflict, "expected one missing target");
  // Journal first when present. Without it, only an exact data successor
  // proves the pending request passed the journal-first dispatch barrier.
  Survivor first(*survivors[0]), second(*survivors[1]);
  // Each publication extends the wire image. Decode the longer file last to
  // reuse one buffer. Length only selects read order, never a valid successor.
  auto &source = first.size() >= second.size() ? first : second;
  auto &peer = &source == &first ? second : first;
  std::vector<std::uint8_t> image(source.size());
  peer.verify(image, h, requests);
  source.verify(image, h, requests);
  if (missing == &files.journal) {
    check(requests.empty() || first.next || second.next, Errc::outcome_unknown,
          "lost pending intent");
    check(!first.next || !second.next || first.next == second.next, Errc::conflict,
          "different surviving receipts");
  } else {
    check(!second.next || first.next == second.next, Errc::conflict,
          "data advanced without durable intent");
    // A crashed process can leave a visible intent before its last sync.
    // Restore the journal barrier before publishing any successor data.
    if (first.next)
      first.file.sync(Errc::outcome_unknown);
  }
  check(source.size() == peer.size() ? bool(source.next) == bool(peer.next)
                                     : source.next && !peer.next,
        Errc::conflict, "survivor sizes disagree with verified history");
  publish_copy(*missing, source, peer, image);
  return std::move(source.next);
}
} // namespace

std::optional<Receipts> WriterRuntime::recover_group(const Path &primary, const MirrorHead &h,
                                                     Requests requests,
                                                     std::optional<MirrorFiles> files) {
  validate_requests(requests);
  validate_next(h, requests);
  distinct(primary, files);
  // Keep native exclusive locks on every target through validation and repair.
  // A crash after writing the payload can leave an unpublished suffix, so
  // inspect the committed prefix here. Never clone such a suffix to a spare.
  std::array<const Path *, 3> paths{&primary, nullptr, nullptr};
  if (files)
    paths = {&files->journal, &primary, &files->replica};
  std::array<std::optional<AppendSession>, 3> sessions;
  std::optional<Receipts> intent;
  const std::size_t count = files ? 3 : 1;
  for (std::size_t i = 0; i < count; ++i) {
    const auto &path = *paths[i];
    sessions[i].emplace(path, h.file_id);
    Handle fd(::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK));
    const auto next = verify_image(fd.image(path), h, requests, false);
    if (i == 0)
      intent = next;
    else
      check(!next || next == intent, Errc::conflict, "copy advanced without exact durable intent");
  }
  if (!intent) {
    // All IDs were absent in every locked image. Resolve on each store to
    // re-establish the native file and directory sync boundary before returning.
    for (std::size_t i = 0; i < count; ++i) {
      sessions[i].reset();
      check(!resolve(*paths[i], h.file_id, requests.front().request_id), Errc::outcome_unknown,
            "request appeared during recovery");
    }
    return {};
  }
  try {
    for (std::size_t i = 0; i < count; ++i) {
      // Exact retry of the journal syncs the intent before repairing any peer.
      const auto result = sessions[i]->append_group(h.root, requests);
      check(result == *intent, Errc::outcome_unknown, "recovery receipts diverged");
    }
  } catch (...) {
    throw Error(Errc::outcome_unknown, "recovery incomplete, retain the same pending input");
  }
  return intent;
}

std::optional<Receipt> WriterRuntime::recover(const Path &primary, const MirrorHead &h, U id,
                                              Rows rows, std::optional<MirrorFiles> files) {
  const AppendRequest request{id, rows};
  const auto result = recover_group(primary, h, {&request, 1}, std::move(files));
  if (result)
    return result->front();
  return {};
}

void WriterRuntime::rebuild(const Path &primary, const MirrorHead &h, const MirrorFiles &files) {
  (void)replace_missing(primary, h, files, {});
}

std::optional<Receipt> WriterRuntime::rebuild(const Path &primary, const MirrorHead &h,
                                              const MirrorFiles &files, U id, Rows rows) {
  const AppendRequest request{id, rows};
  const auto result = rebuild_group(primary, h, files, {&request, 1});
  if (result)
    return result->front();
  return {};
}

std::optional<Receipts> WriterRuntime::rebuild_group(const Path &primary, const MirrorHead &h,
                                                     const MirrorFiles &files, Requests requests) {
  validate_requests(requests);
  validate_next(h, requests);
  const auto expected = replace_missing(primary, h, files, requests);
  try {
    const auto result = recover_group(primary, h, requests, files);
    check(result == expected, Errc::outcome_unknown, "rebuild receipt changed");
    return result;
  } catch (...) {
    throw Error(Errc::outcome_unknown, "replacement published, reconcile exact pending input");
  }
}
} // namespace hivedb::plugins
