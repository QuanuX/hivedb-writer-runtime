// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include <hivedb/reader.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <span>
#include <vector>

namespace hivedb::plugins {
// Keep this record independently of the archive. The slot hashes distinguish
// different publication boundaries even when all the request receipts match.
struct JournalPin {
  std::uint64_t file_id, stream, epoch, generation, last_seq;
  Digest root;
  std::array<Digest, 2> slots;
  bool operator==(const JournalPin &) const = default;
};

namespace packed_detail {
using U = std::uint64_t;
using Bytes = std::vector<std::uint8_t>;
using View = std::span<const std::uint8_t>;
inline constexpr std::array<std::uint8_t, 8> magic{'H', 'I', 'V', 'E', 'P', 'K', 'J', 1};
inline constexpr std::size_t page = 4096, header = magic.size() + 4;
inline constexpr auto max_pages = Limits{}.max_bytes / page;

inline void require(bool ok, const char *message) {
  if (!ok)
    throw Error(Errc::corrupt, message);
}

inline U read_le(View bytes) {
  U value = 0;
  for (std::size_t i = 0; i < bytes.size(); ++i)
    value |= U{bytes[i]} << (8 * i);
  return value;
}
inline void put_le(Bytes &out, U value, std::size_t length) {
  for (std::size_t i = 0; i < length; ++i) {
    out.push_back(static_cast<std::uint8_t>(value));
    value >>= 8;
  }
}

inline void encode_uint(Bytes &out, U value) {
  while (value >= 128) {
    out.push_back(static_cast<std::uint8_t>(value | 128));
    value >>= 7;
  }
  out.push_back(static_cast<std::uint8_t>(value));
}

inline U decode_uint(View &in) {
  U value = 0;
  for (unsigned shift = 0; shift <= 63; shift += 7) {
    require(!in.empty(), "truncated journal integer");
    const auto byte = in.front();
    in = in.subspan(1);
    require(shift != 63 || byte <= 1, "journal integer overflow");
    value |= U(byte & 127) << shift;
    if (byte < 128) {
      require(!shift || byte, "noncanonical journal integer");
      return value;
    }
  }
  throw Error(Errc::corrupt, "invalid journal integer");
}

// D02 columns are little-endian 64-bit words. Unsigned modular prediction
// also preserves arbitrary slot bytes, footer digests and int64 extremes.
inline void encode_page(View input, Bytes &encoded) {
  encoded.clear();
  U word = 0, delta = 0, run = 0;
  auto flush = [&] {
    if (run) {
      encoded.push_back(0);
      encode_uint(encoded, run);
      run = 0;
    }
  };
  for (std::size_t i = 0; i < page; i += 8) {
    const auto next = read_le(input.subspan(i, 8));
    const U residual = next - word - delta;
    delta = next - word;
    word = next;
    if (residual) {
      flush();
      encode_uint(encoded, (residual << 1) ^ (U{0} - (residual >> 63)));
    } else {
      ++run;
    }
  }
  flush();
}

inline void decode_page(View input, Bytes &out) {
  U word = 0, delta = 0;
  bool run = false;
  std::size_t remaining = page / 8;
  while (remaining) {
    const U value = decode_uint(input);
    U count = 1;
    if (value) {
      run = false;
      delta += (value >> 1) ^ (U{0} - (value & 1));
    } else {
      require(!run, "split journal run");
      run = true;
      count = decode_uint(input);
      require(count && count <= remaining, "invalid journal run");
    }
    remaining -= static_cast<std::size_t>(count);
    for (U i = 0; i < count; ++i) {
      word += delta;
      put_le(out, word, 8);
    }
  }
  require(input.empty(), "trailing journal page bytes");
}

inline Bytes expand(View input) {
  if (input.size() > header + max_pages * (page + 2))
    throw Error(Errc::capacity, "packed journal exceeds limit");
  require(input.size() >= header, "short packed journal");
  if (!std::ranges::equal(input.first(magic.size()), magic))
    throw Error(Errc::unsupported_feature, "unsupported packed journal");
  const auto count = read_le(input.subspan(magic.size(), 4));
  if (count > max_pages)
    throw Error(Errc::capacity, "decoded journal exceeds limit");
  input = input.subspan(header);
  require(count >= 2 && input.size() >= 5 * count && input.size() <= (page + 2) * count,
          "invalid journal page count");
  Bytes out, scratch;
  out.reserve(static_cast<std::size_t>(count) * page);
  for (U i = 0; i < count; ++i) {
    require(input.size() >= 2, "missing journal page length");
    const auto n = static_cast<std::size_t>(read_le(input.first(2)));
    input = input.subspan(2);
    require(n >= 3 && n <= page && n <= input.size(), "invalid journal page length");
    const auto payload = input.first(n);
    if (n == page) {
      encode_page(payload, scratch);
      require(scratch.size() >= page, "noncanonical raw journal page");
      out.insert(out.end(), payload.begin(), payload.end());
    } else {
      decode_page(payload, out);
    }
    input = input.subspan(n);
  }
  require(input.empty(), "trailing packed journal bytes");
  return out;
}
} // namespace packed_detail

// Anchor only a trusted, stable image. A pin derived from the received
// archive itself cannot detect substitution or rollback.
[[nodiscard]] inline JournalPin pin_journal(std::span<const std::uint8_t> d02) {
  if (d02.size() > Limits{}.max_bytes)
    throw Error(Errc::capacity, "journal exceeds limit");
  const auto snap = decode_exact(d02);
  if (snap.version() != 2)
    throw Error(Errc::unsupported_feature, "journal requires D02");
  if (snap.degraded())
    throw Error(Errc::corrupt, "degraded journal");
  JournalPin pin{snap.file_id(),
                 snap.stream(),
                 snap.epoch(),
                 snap.generation(),
                 snap.rows().size(),
                 snap.root(),
                 {}};
  for (std::size_t i = 0; i < pin.slots.size(); ++i) {
    auto &hash = pin.slots[i];
    const auto offset = (i + 1) * packed_detail::page - hash.size();
    std::ranges::copy(d02.subspan(offset, hash.size()), hash.begin());
  }
  return pin;
}

[[nodiscard]] inline std::vector<std::uint8_t> pack_journal(std::span<const std::uint8_t> d02) {
  using namespace packed_detail;
  (void)pin_journal(d02);
  const auto count = d02.size() / page;
  Bytes out, encoded;
  out.reserve(header + count * (page + 2));
  out.insert(out.end(), magic.begin(), magic.end());
  put_le(out, count, 4);
  for (std::size_t i = 0; i < count; ++i) {
    const auto raw = d02.subspan(i * page, page);
    encode_page(raw, encoded);
    const auto payload = encoded.size() < page ? View(encoded) : raw;
    put_le(out, payload.size(), 2);
    out.insert(out.end(), payload.begin(), payload.end());
  }
  return out;
}

// Inspection only. These functions never publish, acknowledge or replace a file.
[[nodiscard]] inline std::vector<std::uint8_t>
unpack_journal(std::span<const std::uint8_t> packed) {
  auto bytes = packed_detail::expand(packed);
  (void)pin_journal(bytes);
  return bytes;
}
[[nodiscard]] inline std::vector<std::uint8_t> restore_journal(std::span<const std::uint8_t> packed,
                                                               const JournalPin &trusted) {
  auto bytes = packed_detail::expand(packed);
  if (pin_journal(bytes) != trusted)
    throw Error(Errc::stale_head, "journal differs from independently retained pin");
  return bytes;
}
} // namespace hivedb::plugins
