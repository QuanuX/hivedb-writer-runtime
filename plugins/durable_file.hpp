// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include <algorithm>
#include <array>
#include <cerrno>
#include <fcntl.h>
#include <hivedb/reader.hpp>
#include <random>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#if defined(__linux__)
#include <linux/fs.h>
#include <sys/syscall.h>
#endif

namespace hivedb::plugins::durable {
using Path = std::filesystem::path;
using U = std::uint64_t;
inline void check(bool ok, Errc code, const char *message) {
  if (!ok)
    throw Error(code, message);
}

struct Handle {
  int fd;
  explicit Handle(int n) : fd(n) { check(fd >= 0, Errc::io, "cannot open publication target"); }
  Handle(const Handle &) = delete;
  Handle &operator=(const Handle &) = delete;
  ~Handle() { ::close(fd); }

  void lock() const {
    while (::flock(fd, LOCK_EX | LOCK_NB) != 0)
      if (errno != EINTR)
        throw Error(errno == EWOULDBLOCK ? Errc::busy : Errc::io, "cannot lock publication file");
  }
  void sync(Errc error) const {
    while (::fsync(fd) != 0)
      if (errno != EINTR)
        throw Error(error, "publication sync failed");
  }
  bool named(int dir, const char *name) const noexcept {
    struct stat held{}, entry{};
    return ::fstat(fd, &held) == 0 && S_ISREG(held.st_mode) && held.st_nlink == 1 &&
           ::fstatat(dir, name, &entry, AT_SYMLINK_NOFOLLOW) == 0 && held.st_dev == entry.st_dev &&
           held.st_ino == entry.st_ino;
  }
  void read(std::span<std::uint8_t> bytes, std::size_t offset = 0) const {
    while (!bytes.empty()) {
      const auto n = ::pread(fd, bytes.data(), bytes.size(), static_cast<off_t>(offset));
      if (n < 0 && errno == EINTR)
        continue;
      check(n > 0, Errc::io, "short publication read");
      offset += static_cast<std::size_t>(n);
      bytes = bytes.subspan(static_cast<std::size_t>(n));
    }
  }
  struct stat inspect(const Path &path) const {
    struct stat info{};
    check(named(AT_FDCWD, path.c_str()) && ::fstat(fd, &info) == 0 && info.st_size >= 0, Errc::io,
          "invalid recovery target");
    check(static_cast<U>(info.st_size) <= Limits{}.max_bytes, Errc::capacity, "file byte limit");
    return info;
  }
  bool unchanged(const struct stat &before, bool renamed = false) const noexcept {
    struct stat now{};
    if (::fstat(fd, &now) || before.st_size != now.st_size || before.st_mode != now.st_mode)
      return false;
    auto equal = [](auto a, auto b) { return a.tv_sec == b.tv_sec && a.tv_nsec == b.tv_nsec; };
    // A successful rename may update the inode change time.
#if defined(__APPLE__)
    return equal(before.st_mtimespec, now.st_mtimespec) &&
           (renamed || equal(before.st_ctimespec, now.st_ctimespec));
#else
    return equal(before.st_mtim, now.st_mtim) && (renamed || equal(before.st_ctim, now.st_ctim));
#endif
  }
  std::vector<std::uint8_t> image(const Path &path) const {
    const auto info = inspect(path);
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(info.st_size));
    read(bytes);
    return bytes;
  }

  void compare(std::size_t offset, std::span<const std::uint8_t> expected,
               std::span<std::uint8_t> scratch) const {
    while (!expected.empty()) {
      auto part = scratch.first(std::min(scratch.size(), expected.size()));
      read(part, offset);
      check(std::ranges::equal(part, expected.first(part.size())), Errc::corrupt,
            "publication bytes differ from verified history");
      offset += part.size();
      expected = expected.subspan(part.size());
    }
  }
};

// Common exclusive publication for recovery images and journal frames.
// The source must remain stable across the rename and directory barrier.
template <class Verify, class Current, class Step>
void publish(const Path &target, std::span<const std::uint8_t> image, Verify verify,
             Current current, Step step) {
  check(target.has_filename() && target.native().find('\0') == std::string::npos,
        Errc::invalid_input, "invalid publication path");
  const auto parent = target.has_parent_path() ? target.parent_path() : Path(".");
  const auto name = target.filename();
  Handle dir(::open(parent.c_str(), O_RDONLY | O_CLOEXEC | O_DIRECTORY | O_NOFOLLOW));
  std::random_device random;
  auto temp = ".hive-rebuild-" + std::to_string(random()) + "-" + std::to_string(random());
  if (temp.size() == name.native().size())
    temp += '-';
  Handle stage(
      ::openat(dir.fd, temp.c_str(), O_RDWR | O_CLOEXEC | O_CREAT | O_EXCL | O_NOFOLLOW, 0600));
  struct Cleanup {
    int dir;
    const Handle &stage;
    const std::string &temp;
    pid_t owner = ::getpid();
    bool active = true;
    ~Cleanup() {
      if (active && owner == ::getpid() && stage.named(dir, temp.c_str()))
        (void)::unlinkat(dir, temp.c_str(), 0);
    }
  } cleanup{dir.fd, stage, temp};
  stage.lock();
  std::array<std::uint8_t, 65536> buffer;
  auto bytes = image;
  while (!bytes.empty()) {
    const auto n = ::write(stage.fd, bytes.data(), std::min(buffer.size(), bytes.size()));
    if (n < 0 && errno == EINTR)
      continue;
    check(n > 0, Errc::io, "cannot write publication stage");
    bytes = bytes.subspan(static_cast<std::size_t>(n));
  }
  step("before-file-sync");
  stage.sync(Errc::io);
  step("staged");
  struct stat held{}, entry{}, info{};
  check(::fstat(stage.fd, &info) == 0 && info.st_size == static_cast<off_t>(image.size()) &&
            (info.st_mode & 0777) == 0600,
        Errc::io, "invalid publication stage");
  verify(buffer);
  stage.compare(0, image, buffer);
  check(::fstat(dir.fd, &held) == 0 && ::lstat(parent.c_str(), &entry) == 0 &&
            held.st_dev == entry.st_dev && held.st_ino == entry.st_ino && current() &&
            stage.named(dir.fd, temp.c_str()) && stage.unchanged(info),
        Errc::io, "publication target changed");
#if defined(__APPLE__)
  const auto rc = ::renameatx_np(dir.fd, temp.c_str(), dir.fd, name.c_str(), RENAME_EXCL);
#elif defined(__FreeBSD__) && defined(AT_RENAME_NOREPLACE)
  const auto rc = ::renameat2(dir.fd, temp.c_str(), dir.fd, name.c_str(), AT_RENAME_NOREPLACE);
#elif defined(__linux__) && defined(SYS_renameat2)
  const auto rc =
      ::syscall(SYS_renameat2, dir.fd, temp.c_str(), dir.fd, name.c_str(), RENAME_NOREPLACE);
#else
  const auto rc = -1;
  errno = ENOTSUP;
#endif
  if (rc != 0) {
    if (errno == EEXIST)
      throw Error(Errc::conflict, "replacement already exists");
    if (errno == ENOSYS || errno == EINVAL || errno == ENOTSUP)
      throw Error(Errc::unsupported_feature, "exclusive rename unavailable");
    throw Error(Errc::outcome_unknown, "exclusive publication uncertain");
  }
  cleanup.active = false;
  step("renamed");
  dir.sync(Errc::outcome_unknown);
  step("synced");
  check(stage.named(AT_FDCWD, target.c_str()) && stage.unchanged(info, true) && current(),
        Errc::outcome_unknown, "assignment changed during publication");
}

} // namespace hivedb::plugins::durable
