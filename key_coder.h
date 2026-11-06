#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_KEY_CODER_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_KEY_CODER_H

#include "google/cloud/internal/make_status.h"
#include "google/cloud/status_or.h"
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

/**
 * KeyCoder class is responsible for API used in encoding and decoding keys for
 * the persistent database. The general format of the key is row#col#timestamp,
 * where # is a separator, and the timestamp is 8 bytes: big-endian encoding of
 * the timestamp with its bits reversed, so that newer cells sort first. # is
 * two bytes: "\x00\x01". 0x00 is the "logical" separator. 0x01 is used to
 * distinguish 0x00 added by the encoder from the 0x00 already present in the
 * row or col. For that, any existing 0x00 in the row or col is swapped for
 * "\x00\xFF". Because 0x01 is smaller than 0xFF and any other byte is greater
 * than 0x00, bytewise order of the encoded keys matches the order of
 * (row, col) tuples.
 */
namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {

struct DecodeResult {
  std::string row;
  std::string col;
  uint64_t timestamp;
};

class KeyCoder {
 public:
  static std::string Encode(std::string_view row, std::string_view col,
                            uint64_t timestamp);

  static std::string RowPrefix(std::string_view row);
  static std::string RowKeyPrefix(std::string_view prefix);
  static std::string ColumnPrefix(std::string_view row, std::string_view col);

  static std::string NextRow(std::string_view row);
  static std::string NextColumn(std::string_view row, std::string_view col);

  // Exclusive upper bound of all keys starting with `prefix`; std::nullopt if
  // unbounded (empty or all-0xFF `prefix`).
  static std::optional<std::string> PrefixEnd(std::string_view prefix);

  static StatusOr<DecodeResult> Decode(std::string_view full_key);

  static std::string ClosedRowRangeStart(std::string_view start);
  static std::string ClosedRowRangeEnd(std::string_view end);
  static std::string OpenRowRangeStart(std::string_view start);
  static std::string OpenRowRangeEnd(std::string_view end);

 private:
  static void AppendEscaped(std::string& dest, std::string_view src);

  static StatusOr<std::string> ConsumeField(std::string_view src, size_t& pos);

  static constexpr char kSeparator{'\x00'};
  static constexpr char kEndEsc{'\x01'};
  static constexpr char kExistingEsc{'\xFF'};
};

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_KEY_CODER_H
