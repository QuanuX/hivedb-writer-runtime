// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include "compact_journal.hpp"
#include <blake3.h>
#include <charconv>

#ifdef HIVEDB_FAULT_TEST
namespace hivedb::testing {
void compact_step(const char *);
}
#endif

namespace hivedb::plugins::writer_detail {
namespace {
using durable::check;
using durable::Handle;
using Path = std::filesystem::path;
using View = std::span<const std::uint8_t>;
using U = std::uint64_t;
namespace fs = std::filesystem;

Digest extend(const Digest &prior, View frame) {
  blake3_hasher state;
  blake3_hasher_init(&state);
  constexpr std::string_view tag = "HiveDB.JDL1";
  blake3_hasher_update(&state, tag.data(), tag.size());
  blake3_hasher_update(&state, prior.data(), prior.size());
  blake3_hasher_update(&state, frame.data(), frame.size());
  Digest next;
  blake3_hasher_finalize(&state, next.data(), next.size());
  return next;
}

int open_log(const Path &path, bool create) {
  check(path.is_absolute() && path.lexically_normal() == path && path.has_filename() &&
            path.native().find('\0') == std::string::npos,
        Errc::invalid_input, "invalid compact journal directory");
  constexpr int flags = O_DIRECTORY | O_RDONLY | O_CLOEXEC | O_NOFOLLOW;
  Handle parent(::open(path.parent_path().c_str(), flags));
  const auto name = path.filename();
  if (create) {
    if (::mkdirat(parent.fd, name.c_str(), 0700) != 0)
      throw Error(errno == EEXIST ? Errc::conflict : Errc::io,
                  "cannot create fresh compact journal");
    parent.sync(Errc::io);
  }
  return ::openat(parent.fd, name.c_str(), flags);
}

bool assigned(const Handle &dir, const Path &path) {
  struct stat held{}, entry{};
  return ::fstat(dir.fd, &held) == 0 && ::lstat(path.c_str(), &entry) == 0 &&
         S_ISDIR(entry.st_mode) && held.st_ino == entry.st_ino && held.st_dev == entry.st_dev;
}

std::string name_of(U ordinal) { return std::to_string(ordinal) + ".jdl"; }

void matches(const JournalPin &pin, const MirrorHead &expected) {
  check(MirrorHead{pin.file_id, pin.stream, pin.epoch, pin.generation, pin.last_seq, pin.root} ==
            expected,
        Errc::stale_head, "compact journal head mismatch");
}
} // namespace

CompactLog::CompactLog(const Path &shadow, const MirrorHead &head, const CompactJournal &config)
    : shadow_(shadow), directory_(config.directory),
      source_(::open(shadow.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)),
      dir_(open_log(directory_, true)), end_(0), async_prepare(config.async_prepare) {
  dir_.lock();
  const auto initial = source_.inspect(shadow_);
  const auto seed = source_.image(shadow_);
  matches(pin_journal(seed), head);
  acknowledged.head = head;
  const auto bytes = View(seed);
  auto frame =
      pack_journal_delta(0, 0, bytes.first(journal_slot_bytes), bytes.subspan(journal_slot_bytes));
  store(frame, initial, acknowledged);
}

void CompactLog::store(View frame, const struct stat &before, CompactPin &next) {
  next.chain = extend(acknowledged.chain, frame);
  auto current = [&] {
    return assigned(dir_, directory_) && source_.named(AT_FDCWD, shadow_.c_str()) &&
           source_.unchanged(before);
  };
  durable::publish(
      directory_ / name_of(next.ordinal), frame, [](auto &) {}, current,
      [&](const char *point) {
#ifdef HIVEDB_FAULT_TEST
        if (next.ordinal)
          testing::compact_step(point);
#else
        (void)point;
#endif
      });
  end_ = static_cast<std::size_t>(before.st_size);
}

CompactPin CompactLog::persist(const Receipt &last, const journal_detail::PreparedPages *pages) {
  const auto before = source_.inspect(shadow_);
  const auto end = static_cast<std::size_t>(before.st_size);
  check(end > end_, Errc::corrupt, "missing native journal publication");
  std::array<std::uint8_t, journal_slot_bytes> slots;
  source_.read(slots);
  tail_.resize(end - end_);
  source_.read(tail_, end_);
  auto next = acknowledged;
  next.head.generation = last.generation;
  next.head.last_seq = last.last_seq;
  next.head.root = last.root;
  ++next.ordinal;
  // The new native slot must describe exactly this receipt and the other
  // slot must retain the previous head. Never admit a stale scratch image.
  const auto old = delta_detail::previous_slot(slots, end_, end);
  auto slot_matches = [&](std::size_t offset, const MirrorHead &head) {
    const auto slot = View(slots).subspan(offset, packed_detail::page);
    return packed_detail::read_le(slot.subspan(16, 8)) == head.generation &&
           std::ranges::equal(slot.subspan(72, head.root.size()), head.root);
  };
  check(slot_matches(old, acknowledged.head) && slot_matches(packed_detail::page - old, next.head),
        Errc::corrupt, "native journal slots differ from receipts");
  auto frame = pack_journal_delta(next.ordinal, end_, slots, tail_, pages);
  store(frame, before, next);
  return next;
}

void restore_log(const Path &path, const CompactPin &pin, const Path &target, bool pending,
                 const std::function<void(View)> &validate) {
  check(pin.ordinal <= pin.head.generation && pin.head.generation <= Limits{}.max_generations,
        Errc::capacity, "invalid compact pin");
  Handle dir(open_log(path, false));
  dir.lock();
  struct stat initial{};
  check(::fstat(dir.fd, &initial) == 0 && assigned(dir, path), Errc::io,
        "journal assignment changed");
  const auto last = pin.ordinal + (pending ? 1 : 0);
  // Never choose an older valid prefix when a descendant is present.
  // A stage surviving process death is not a published name.
  for (const auto &entry : fs::directory_iterator(path)) {
    const auto file = entry.path().filename().string();
    if (file.starts_with(".hive-rebuild-"))
      continue;
    U n{};
    const auto result = std::from_chars(file.data(), file.data() + file.size(), n);
    check(result.ec == std::errc{} && file == name_of(n) && n <= last, Errc::conflict,
          "unrecognized or unexpected journal descendant");
  }

  Digest chain{};
  std::vector<std::uint8_t> image;
  for (U i = 0; i <= last; ++i) {
    const auto name = name_of(i);
    const int fd = ::openat(dir.fd, name.c_str(), O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
    if (fd < 0 && errno == ENOENT)
      throw Error(i > pin.ordinal ? Errc::outcome_unknown : Errc::corrupt,
                  "missing compact publication");
    Handle source(fd);
    struct stat st{};
    check(source.named(dir.fd, name.c_str()) && ::fstat(fd, &st) == 0 && st.st_size > 0 &&
              static_cast<U>(st.st_size) <= journal_delta_max_bytes,
          Errc::corrupt, "invalid compact frame");
    std::vector<std::uint8_t> frame(static_cast<std::size_t>(st.st_size));
    source.read(frame);
    check(source.unchanged(st), Errc::io, "frame changed during recovery");
    chain = extend(chain, frame);
    apply_journal_delta(image, i, frame);
    if (i == pin.ordinal) {
      check(chain == pin.chain, Errc::stale_head, "compact journal chain differs from pin");
      matches(pin_journal(image), pin.head);
    }
  }
  // Only one unacknowledged group can follow the pinned frontier. Native
  // verification binds every row, request, footer and publication boundary.
  if (pending)
    validate(image);
  auto current = [&] { return assigned(dir, path) && dir.unchanged(initial); };
  check(current(), Errc::io, "compact log changed during recovery");
  dir.sync(Errc::outcome_unknown);
  durable::publish(target, image, [](auto &) {}, current, [](const char *) {});
}
} // namespace hivedb::plugins::writer_detail
