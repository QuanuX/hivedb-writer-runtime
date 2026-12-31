// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include <bit>
#include <cstring>
#include <hivedb/packed_journal.hpp>
#include <hivedb/writer.hpp>
#include <utility>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace hivedb::plugins {
inline constexpr std::size_t journal_slot_bytes = 2 * packed_detail::page;

namespace delta_detail {
using packed_detail::Bytes;
using packed_detail::page;
using packed_detail::read_le;
using packed_detail::require;
using packed_detail::U;
using packed_detail::View;

// Little-endian ordinal and previous D02 length, then a packed page stream
// containing both slots and only the new tail. CRC32C covers everything
// except its own trailing four bytes.
inline constexpr std::array<std::uint8_t, 8> magic{'H', 'I', 'V', 'E', 'J', 'D', 'L', 1};
inline constexpr std::size_t prefix = magic.size() + 16;
inline constexpr std::size_t overhead = prefix + packed_detail::header + 4;

inline std::uint32_t crc32c(View in) {
  // Portable slicing by eight. No architecture-specific instruction set required.
  static constexpr auto table = [] {
    std::array<std::array<std::uint32_t, 256>, 8> t{};
    for (std::uint32_t i = 0; i < 256; ++i) {
      auto v = i;
      for (unsigned bit = 0; bit < 8; ++bit)
        v = (v >> 1) ^ ((v & 1) ? 0x82f63b78u : 0u);
      t[0][i] = v;
    }
    for (std::size_t j = 1; j < t.size(); ++j)
      for (std::size_t i = 0; i < 256; ++i) {
        const auto v = t[j - 1][i];
        t[j][i] = (v >> 8) ^ t[0][v & 255];
      }
    return t;
  }();
  std::uint32_t crc = 0xffffffffu;
  while (in.size() >= 8) {
    const auto a = crc ^ static_cast<std::uint32_t>(read_le(in.first(4)));
    crc = table[7][a & 255] ^ table[6][(a >> 8) & 255] ^ table[5][(a >> 16) & 255] ^
          table[4][a >> 24] ^ table[3][in[4]] ^ table[2][in[5]] ^ table[1][in[6]] ^ table[0][in[7]];
    in = in.subspan(8);
  }
  for (auto c : in)
    crc = (crc >> 8) ^ table[0][(crc ^ c) & 255];
  return ~crc;
}

inline U checked_end(U ordinal, U prior, U tail) {
  require((ordinal == 0) == (prior == 0) && prior % page == 0 &&
              (!prior || (prior >= journal_slot_bytes && tail)) && tail % page == 0,
          "invalid journal delta boundary");
  const U start = std::max<U>(prior, journal_slot_bytes);
  if (ordinal > Limits{}.max_generations || start > Limits{}.max_bytes ||
      tail > Limits{}.max_bytes - start)
    throw Error(Errc::capacity, "journal delta exceeds D02 limits");
  return start + tail;
}

// Validate cheap structural boundaries only. Native verification of all
// digests, rows, identities and publication widths belongs to pin_journal.
inline std::size_t previous_slot(View slots, U prior, U end) {
  constexpr std::array<std::uint8_t, 16> d02{'H', 'I', 'V', 'E', '_', 'D', 'B', 1,
                                             0,   0,   2,   0,   0,   16,  0,   0};
  require(slots.size() == journal_slot_bytes, "expected both journal slots");
  for (const auto pos : {std::size_t{0}, page})
    require(std::ranges::equal(slots.subspan(pos, d02.size()), d02), "expected D02 journal");
  const std::size_t old =
      read_le(slots.subspan(16, 8)) > read_le(slots.subspan(page + 16, 8)) ? page : 0;
  require(read_le(slots.subspan(page - old + 40, 8)) == end &&
              (!prior || read_le(slots.subspan(old + 40, 8)) == prior),
          "journal delta does not cover one publication");
  return old;
}

inline void pack_pages(View input, Bytes &frame, Bytes &scratch) {
  require(input.size() % page == 0, "journal page not aligned");
  while (!input.empty()) {
    const auto raw = input.first(page);
    packed_detail::encode_page(raw, scratch);
    const auto payload = scratch.size() < page ? View(scratch) : raw;
    packed_detail::put_le(frame, payload.size(), 2);
    frame.insert(frame.end(), payload.begin(), payload.end());
    input = input.subspan(page);
  }
}
} // namespace delta_detail

namespace journal_detail {
class PreparedPages;
}

[[nodiscard]] inline std::vector<std::uint8_t>
pack_journal_delta(std::uint64_t ordinal, std::uint64_t prior_bytes,
                   std::span<const std::uint8_t> slots, std::span<const std::uint8_t> tail,
                   const journal_detail::PreparedPages *prepared);

namespace journal_detail {
// No caller-supplied encoded bytes. Only row data can seed a preparation.
// Retain the exact bytes for comparison with the actual native publication.
class PreparedPages {
  struct Chunk {
    std::uint64_t request_id;
    std::vector<std::uint8_t> raw, encoded;
  };
  std::vector<Chunk> chunks_;

public:
  PreparedPages() = default;
  PreparedPages(PreparedPages &&) noexcept = default;
  PreparedPages &operator=(PreparedPages &&) noexcept = default;
  explicit PreparedPages(std::span<const AppendRequest> requests) {
    using namespace delta_detail;
    if (requests.empty() || requests.size() > max_group_requests)
      throw Error(Errc::invalid_input, "invalid journal preparation width");
    chunks_.reserve(requests.size());
    Bytes scratch;
    std::size_t rows = 0;
    for (const auto &request : requests) {
      const auto n = request.rows.size();
      if (!request.request_id || !n || n > max_batch_rows)
        throw Error(Errc::invalid_input, "invalid journal preparation request");
      rows += n;
      if (rows > Limits{}.max_rows)
        throw Error(Errc::capacity, "too many prepared journal rows");
      const auto size = std::max<std::size_t>(65536, (n * 32 + page - 1) / page * page);
      auto &chunk = chunks_.emplace_back();
      chunk.request_id = request.request_id;
      chunk.raw.resize(size); // Includes any zero padding at the end of each column.
      auto put = [&](std::size_t offset, U word) {
        if constexpr (std::endian::native == std::endian::big)
          word = std::byteswap(word);
        std::memcpy(chunk.raw.data() + offset, &word, sizeof(word));
      };
      const auto stride = size / 4;
      for (std::size_t i = 0; i < n; ++i) {
        const auto &row = request.rows[i];
        put(8 * i, row.arrival_seq);
        put(stride + 8 * i, static_cast<U>(row.ingress_ns));
        put(2 * stride + 8 * i, static_cast<U>(row.exchange_ns));
        put(3 * stride + 8 * i, static_cast<U>(row.value));
      }
      chunk.encoded.reserve(size + 2 * (size / page));
      pack_pages(chunk.raw, chunk.encoded, scratch);
    }
  }

private:
  friend std::vector<std::uint8_t>
  hivedb::plugins::pack_journal_delta(std::uint64_t, std::uint64_t, std::span<const std::uint8_t>,
                                      std::span<const std::uint8_t>, const PreparedPages *);

  void append_checked(std::span<const std::uint8_t> tail, std::vector<std::uint8_t> &frame,
                      std::vector<std::uint8_t> &scratch) const {
    using namespace delta_detail;
    auto remaining = tail;
    for (const auto &chunk : chunks_) {
      const auto n = chunk.raw.size();
      require(remaining.size() >= n + page && read_le(remaining.subspan(n + 32, 8)) == n &&
                  read_le(remaining.subspan(n + 176, 8)) == chunk.request_id &&
                  std::memcmp(remaining.data(), chunk.raw.data(), n) == 0,
              "prepared journal differs from native publication");
      remaining = remaining.subspan(n + page);
    }
    require(!chunks_.empty() && remaining.empty(), "wrong journal preparation width");
    for (const auto &chunk : chunks_) {
      frame.insert(frame.end(), chunk.encoded.begin(), chunk.encoded.end());
      const auto n = chunk.raw.size();
      pack_pages(tail.subspan(n, page), frame, scratch); // Always encode native footers.
      tail = tail.subspan(n + page);
    }
  }
};
} // namespace journal_detail

[[nodiscard]] inline journal_detail::PreparedPages
prepack_journal_rows(std::span<const AppendRequest> requests) {
  return journal_detail::PreparedPages(requests);
}

inline constexpr std::size_t journal_delta_max_bytes =
    delta_detail::overhead + packed_detail::max_pages * (packed_detail::page + 2);

// Frame zero seeds the stream with an entire stable D02 image, possibly
// empty. Each successor captures exactly one native publication. The owner
// must keep these spans immutable until packing completes.
[[nodiscard]] inline std::vector<std::uint8_t>
pack_journal_delta(std::uint64_t ordinal, std::uint64_t prior_bytes,
                   std::span<const std::uint8_t> slots, std::span<const std::uint8_t> tail,
                   const journal_detail::PreparedPages *prepared = nullptr) {
  using namespace delta_detail;
  using packed_detail::put_le;
  const auto end = checked_end(ordinal, prior_bytes, tail.size());
  previous_slot(slots, prior_bytes, end);
  const auto count = (journal_slot_bytes + tail.size()) / page;
  Bytes frame, scratch;
  frame.reserve(overhead + count * (page + 2));
  frame.insert(frame.end(), magic.begin(), magic.end());
  put_le(frame, ordinal, 8);
  put_le(frame, prior_bytes, 8);
  frame.insert(frame.end(), packed_detail::magic.begin(), packed_detail::magic.end());
  put_le(frame, count, 4);
  pack_pages(slots, frame, scratch);
  if (prepared)
    prepared->append_checked(tail, frame, scratch);
  else
    pack_pages(tail, frame, scratch);
  put_le(frame, crc32c(frame), 4);
  return frame;
}

// Replay into a private candidate. Any failure leaves its bytes unchanged.
// Verify pin_journal(image) against an independently retained pin before
// using the result. A frame checksum cannot prove authenticity or freshness.
inline void apply_journal_delta(std::vector<std::uint8_t> &image, std::uint64_t expected_ordinal,
                                std::span<const std::uint8_t> frame) {
  using namespace delta_detail;
  if (frame.size() > journal_delta_max_bytes)
    throw Error(Errc::capacity, "oversized journal delta");
  require(frame.size() >= overhead, "truncated journal delta");
  if (!std::ranges::equal(frame.first(magic.size()), magic))
    throw Error(Errc::unsupported_feature, "unsupported journal delta");
  const auto ordinal = read_le(frame.subspan(8, 8));
  const auto prior = read_le(frame.subspan(16, 8));
  require(ordinal == expected_ordinal && prior == image.size(), "journal delta sequence mismatch");
  const auto count = read_le(frame.subspan(prefix + packed_detail::magic.size(), 4));
  require(count >= 2, "journal delta missing slots");
  const auto end = checked_end(ordinal, prior, (count - 2) * page);
  require(crc32c(frame.first(frame.size() - 4)) == read_le(frame.last(4)),
          "journal delta checksum mismatch");
  auto decoded = packed_detail::expand(frame.subspan(prefix, frame.size() - prefix - 4));
  const auto slots = View(decoded).first(journal_slot_bytes);
  const auto old = previous_slot(slots, prior, end);
  if (!prior) {
    image = std::move(decoded);
    return;
  }
  require(std::ranges::equal(slots.subspan(old, page), View(image).subspan(old, page)),
          "journal delta lost previous head");
  image.insert(image.end(), decoded.begin() + journal_slot_bytes, decoded.end());
  std::ranges::copy(slots, image.begin());
}
} // namespace hivedb::plugins
