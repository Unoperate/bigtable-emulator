#include "key_coder.h"
#include "google/cloud/internal/big_endian.h"
#include "absl/strings/escaping.h"

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {

std::string KeyCoder::Encode(std::string_view row, std::string_view col,
                             uint64_t timestamp) {
  return ColumnPrefix(row, col) +
         google::cloud::internal::EncodeBigEndian(~timestamp);
}

std::string KeyCoder::ColumnPrefix(std::string_view row, std::string_view col) {
  std::string buffer = KeyCoder::RowPrefix(row);
  AppendEscaped(buffer, col);
  buffer.append({kSeparator, kEndEsc});
  return buffer;
}

std::string KeyCoder::NextRow(std::string_view row) {
  return *KeyCoder::PrefixEnd(KeyCoder::RowPrefix(row));
}

std::string KeyCoder::NextColumn(std::string_view row, std::string_view col) {
  return *KeyCoder::PrefixEnd(KeyCoder::ColumnPrefix(row, col));
}

std::string KeyCoder::ClosedRowRangeStart(std::string_view start) {
  std::string buffer;
  AppendEscaped(buffer, start);
  return buffer;
}

std::string KeyCoder::ClosedRowRangeEnd(std::string_view end) {
  return KeyCoder::NextRow(end);
}

std::string KeyCoder::OpenRowRangeStart(std::string_view start) {
  return KeyCoder::ClosedRowRangeEnd(start);
}

std::string KeyCoder::OpenRowRangeEnd(std::string_view end) {
  return KeyCoder::ClosedRowRangeStart(end);
}

std::string KeyCoder::RowPrefix(std::string_view row) {
  std::string buffer;
  AppendEscaped(buffer, row);
  buffer.append({kSeparator, kEndEsc});
  return buffer;
}

std::string KeyCoder::RowKeyPrefix(std::string_view prefix) {
  std::string buffer;
  AppendEscaped(buffer, prefix);
  return buffer;
}

std::optional<std::string> KeyCoder::PrefixEnd(std::string_view prefix) {
  std::string buffer(prefix);
  while (!buffer.empty() && buffer.back() == kExistingEsc) buffer.pop_back();
  if (buffer.empty()) return std::nullopt;
  ++buffer.back();
  return buffer;
}

StatusOr<DecodeResult> KeyCoder::Decode(std::string_view full_key) {
  size_t pos = 0;
  DecodeResult decode_result;
  auto res = ConsumeField(full_key, pos);
  if (!res.ok()) return res.status();
  decode_result.row = res.value();

  res = ConsumeField(full_key, pos);
  if (!res.ok()) return res.status();
  decode_result.col = res.value();

  auto be_ts = google::cloud::internal::DecodeBigEndian<std::uint64_t>(
      std::string(full_key.substr(pos)));

  if (!be_ts) {
    return InternalError(
        "Failed to decode timestamp: " + be_ts.status().message(),
        GCP_ERROR_INFO().WithMetadata("key", absl::CHexEscape(full_key)));
  }
  decode_result.timestamp = ~be_ts.value();

  return decode_result;
}

void KeyCoder::AppendEscaped(std::string& dest, std::string_view src) {
  size_t pos = 0;
  while (true) {
    size_t sep_idx = src.find(kSeparator, pos);

    if (sep_idx == absl::string_view::npos) {
      dest.append(src.data() + pos, src.size() - pos);
      break;
    }

    dest.append(src.data() + pos, sep_idx - pos);
    dest.append({kSeparator, kExistingEsc});
    pos = sep_idx + 1;
  }
}

StatusOr<std::string> KeyCoder::ConsumeField(std::string_view src,
                                             size_t& pos) {
  std::string res;
  while (pos < src.size()) {
    size_t sep_idx = src.find(kSeparator, pos);
    if (sep_idx == std::string::npos) {
      return InternalError(
          "Failed to decode key: missing field terminator",
          GCP_ERROR_INFO().WithMetadata("key", absl::CHexEscape(src)));
    }

    res.append(src, pos, sep_idx - pos);
    if (sep_idx + 1 >= src.size())
      return InternalError(
          "Failed to decode key: separator at the end of the key",
          GCP_ERROR_INFO().WithMetadata("key", absl::CHexEscape(src)));
    char next_byte = src[sep_idx + 1];
    if (next_byte == kExistingEsc) {
      res.push_back(kSeparator);
      pos = sep_idx + 2;
    } else if (next_byte == kEndEsc) {
      pos = sep_idx + 2;
      return res;
    } else {
      return InternalError(
          "Failed to decode key: invalid byte after separator",
          GCP_ERROR_INFO().WithMetadata("key", absl::CHexEscape(src)));
    }
  }
  return InternalError(
      "Failed to decode key: missing field terminator",
      GCP_ERROR_INFO().WithMetadata("key", absl::CHexEscape(src)));
}

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google
