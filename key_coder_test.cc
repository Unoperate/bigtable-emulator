#include "key_coder.h"
#include "google/cloud/testing_util/status_matchers.h"
#include "absl/strings/escaping.h"
#include "absl/strings/match.h"
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {
namespace {

using ::google::cloud::testing_util::StatusIs;
using ::std::string_literals::operator""s;

std::vector<std::string> TrickyStrings() {
  return {""s,      "\0"s,    "\0\0"s, "\0\x01"s, "\0\xFF"s, "\x01"s,
          "\xFF"s,  "a"s,     "a\0"s,  "a\x01"s,  "a\xFF"s,  "a!"s,
          "ab"s,    "row1"s,  "row10"s, "row2"s};
}

std::vector<uint64_t> TrickyTimestamps() {
  return {0, 1, 1000, std::numeric_limits<uint64_t>::max()};
}

struct Cell {
  std::string row;
  std::string col;
  uint64_t ts;
  std::string key;
};

std::vector<Cell> AllCells() {
  std::vector<Cell> cells;
  for (auto const& row : TrickyStrings()) {
    for (auto const& col : TrickyStrings()) {
      for (auto ts : TrickyTimestamps()) {
        cells.push_back({row, col, ts, KeyCoder::Encode(row, col, ts)});
      }
    }
  }
  return cells;
}

std::vector<std::string> AllPrefixes() {
  std::vector<std::string> prefixes;
  for (auto const& row : TrickyStrings()) {
    prefixes.push_back(KeyCoder::RowPrefix(row));
    for (auto const& col : TrickyStrings()) {
      prefixes.push_back(KeyCoder::ColumnPrefix(row, col));
    }
  }
  return prefixes;
}

std::string ColumnKeyWithTimestampBytes(std::size_t n) {
  return KeyCoder::ColumnPrefix("row", "col") + std::string(n, '\x42');
}

TEST(KeyCoderTest, EncodeBytes) {
  EXPECT_EQ(KeyCoder::Encode("r", "c", 0),
            "r\0\x01"s + "c\0\x01"s + std::string(8, '\xFF'));
  EXPECT_EQ(KeyCoder::Encode("a\0b"s, "", 1),
            "a\0\xFF"s + "b\0\x01"s + "\0\x01"s + std::string(7, '\xFF') +
                "\xFE"s);
  EXPECT_EQ(KeyCoder::Encode("", "", std::numeric_limits<uint64_t>::max()),
            "\0\x01\0\x01"s + std::string(8, '\0'));
}

TEST(KeyCoderTest, RowPrefixBytes) {
  EXPECT_EQ(KeyCoder::RowPrefix(""), "\0\x01"s);
  EXPECT_EQ(KeyCoder::RowPrefix("a"), "a\0\x01"s);
  EXPECT_EQ(KeyCoder::RowPrefix("\0"s), "\0\xFF\0\x01"s);
}

TEST(KeyCoderTest, ColumnPrefixBytes) {
  EXPECT_EQ(KeyCoder::ColumnPrefix("a", "b"), "a\0\x01"s + "b\0\x01"s);
  EXPECT_EQ(KeyCoder::ColumnPrefix("a", ""), "a\0\x01\0\x01"s);
}

TEST(KeyCoderTest, NextRowBytes) {
  EXPECT_EQ(KeyCoder::NextRow("a"), "a\0\x02"s);
}

TEST(KeyCoderTest, NextColumnBytes) {
  EXPECT_EQ(KeyCoder::NextColumn("a", "b"), "a\0\x01"s + "b\0\x02"s);
}

TEST(KeyCoderTest, RowRangeHelperBytes) {
  EXPECT_EQ(KeyCoder::ClosedRowRangeStart("a"), "a"s);
  EXPECT_EQ(KeyCoder::OpenRowRangeEnd("a"), "a"s);
  EXPECT_EQ(KeyCoder::ClosedRowRangeEnd("a"), "a\0\x02"s);
  EXPECT_EQ(KeyCoder::OpenRowRangeStart("a"), "a\0\x02"s);
  EXPECT_EQ(KeyCoder::ClosedRowRangeStart("a\0"s), "a\0\xFF"s);
}

TEST(KeyCoderTest, RoundTrip) {
  for (auto const& cell : AllCells()) {
    auto decoded = KeyCoder::Decode(cell.key);
    ASSERT_STATUS_OK(decoded) << absl::CHexEscape(cell.key);
    EXPECT_EQ(decoded->row, cell.row) << absl::CHexEscape(cell.key);
    EXPECT_EQ(decoded->col, cell.col) << absl::CHexEscape(cell.key);
    EXPECT_EQ(decoded->timestamp, cell.ts) << absl::CHexEscape(cell.key);
  }
}

TEST(KeyCoderTest, OrderMatchesTupleOrder) {
  auto const cells = AllCells();
  for (auto const& a : cells) {
    for (auto const& b : cells) {
      bool const expected =
          std::tie(a.row, a.col, b.ts) < std::tie(b.row, b.col, a.ts);
      EXPECT_EQ(a.key < b.key, expected)
          << absl::CHexEscape(a.key) << " vs " << absl::CHexEscape(b.key);
    }
  }
}

TEST(KeyCoderTest, RowPrefixMatchesOnlyItsRow) {
  auto const cells = AllCells();
  for (auto const& row : TrickyStrings()) {
    auto const prefix = KeyCoder::RowPrefix(row);
    for (auto const& cell : cells) {
      EXPECT_EQ(absl::StartsWith(cell.key, prefix), cell.row == row)
          << absl::CHexEscape(prefix) << " vs " << absl::CHexEscape(cell.key);
    }
  }
}

TEST(KeyCoderTest, RowKeyPrefixMatchesRowsWithPrefix) {
  auto const cells = AllCells();
  for (auto const& row_prefix : TrickyStrings()) {
    auto const prefix = KeyCoder::RowKeyPrefix(row_prefix);
    for (auto const& cell : cells) {
      EXPECT_EQ(absl::StartsWith(cell.key, prefix),
                absl::StartsWith(cell.row, row_prefix))
          << absl::CHexEscape(prefix) << " vs " << absl::CHexEscape(cell.key);
    }
  }
}

TEST(KeyCoderTest, ColumnPrefixMatchesOnlyItsColumn) {
  auto const cells = AllCells();
  for (auto const& row : TrickyStrings()) {
    for (auto const& col : TrickyStrings()) {
      auto const prefix = KeyCoder::ColumnPrefix(row, col);
      for (auto const& cell : cells) {
        EXPECT_EQ(absl::StartsWith(cell.key, prefix),
                  cell.row == row && cell.col == col)
            << absl::CHexEscape(prefix) << " vs " << absl::CHexEscape(cell.key);
      }
    }
  }
}

TEST(KeyCoderTest, NextRowBoundsRow) {
  auto const cells = AllCells();
  for (auto const& row : TrickyStrings()) {
    auto const bound = KeyCoder::NextRow(row);
    for (auto const& cell : cells) {
      EXPECT_EQ(bound <= cell.key, cell.row > row)
          << absl::CHexEscape(bound) << " vs " << absl::CHexEscape(cell.key);
    }
  }
}

TEST(KeyCoderTest, NextColumnBoundsColumn) {
  auto const cells = AllCells();
  for (auto const& row : TrickyStrings()) {
    for (auto const& col : TrickyStrings()) {
      auto const bound = KeyCoder::NextColumn(row, col);
      for (auto const& cell : cells) {
        EXPECT_EQ(bound <= cell.key,
                  std::tie(cell.row, cell.col) > std::tie(row, col))
            << absl::CHexEscape(bound) << " vs " << absl::CHexEscape(cell.key);
      }
    }
  }
}

TEST(KeyCoderTest, ClosedRowRangeStartBounds) {
  auto const cells = AllCells();
  for (auto const& start : TrickyStrings()) {
    auto const bound = KeyCoder::ClosedRowRangeStart(start);
    for (auto const& cell : cells) {
      EXPECT_EQ(bound <= cell.key, cell.row >= start)
          << absl::CHexEscape(bound) << " vs " << absl::CHexEscape(cell.key);
    }
  }
}

TEST(KeyCoderTest, ClosedRowRangeEndBounds) {
  auto const cells = AllCells();
  for (auto const& end : TrickyStrings()) {
    auto const bound = KeyCoder::ClosedRowRangeEnd(end);
    for (auto const& cell : cells) {
      EXPECT_EQ(cell.key < bound, cell.row <= end)
          << absl::CHexEscape(bound) << " vs " << absl::CHexEscape(cell.key);
    }
  }
}

TEST(KeyCoderTest, OpenRowRangeStartBounds) {
  auto const cells = AllCells();
  for (auto const& start : TrickyStrings()) {
    auto const bound = KeyCoder::OpenRowRangeStart(start);
    for (auto const& cell : cells) {
      EXPECT_EQ(bound <= cell.key, cell.row > start)
          << absl::CHexEscape(bound) << " vs " << absl::CHexEscape(cell.key);
    }
  }
}

TEST(KeyCoderTest, OpenRowRangeEndBounds) {
  auto const cells = AllCells();
  for (auto const& end : TrickyStrings()) {
    auto const bound = KeyCoder::OpenRowRangeEnd(end);
    for (auto const& cell : cells) {
      EXPECT_EQ(cell.key < bound, cell.row < end)
          << absl::CHexEscape(bound) << " vs " << absl::CHexEscape(cell.key);
    }
  }
}

TEST(KeyCoderTest, PrefixEndValues) {
  EXPECT_EQ(KeyCoder::PrefixEnd(""), std::nullopt);
  EXPECT_EQ(KeyCoder::PrefixEnd("\xFF"s), std::nullopt);
  EXPECT_EQ(KeyCoder::PrefixEnd("\xFF\xFF"s), std::nullopt);
  EXPECT_EQ(KeyCoder::PrefixEnd("a"), std::optional<std::string>("b"));
  EXPECT_EQ(KeyCoder::PrefixEnd("a\xFF"s), std::optional<std::string>("b"));
  EXPECT_EQ(KeyCoder::PrefixEnd("a\xFF\xFF"s), std::optional<std::string>("b"));
  EXPECT_EQ(KeyCoder::PrefixEnd("a\x01"s),
            std::optional<std::string>("a\x02"s));
  EXPECT_EQ(KeyCoder::PrefixEnd("a\xFE"s),
            std::optional<std::string>("a\xFF"s));
  EXPECT_EQ(KeyCoder::PrefixEnd("a\x7F"s),
            std::optional<std::string>("a\x80"s));
  EXPECT_EQ(KeyCoder::PrefixEnd("\0"s), std::optional<std::string>("\x01"s));
}

TEST(KeyCoderTest, PrefixEndBoundsPrefix) {
  auto const cells = AllCells();
  for (auto const& prefix : AllPrefixes()) {
    auto const end = KeyCoder::PrefixEnd(prefix);
    ASSERT_TRUE(end.has_value()) << absl::CHexEscape(prefix);
    for (auto const& cell : cells) {
      EXPECT_EQ(absl::StartsWith(cell.key, prefix),
                prefix <= cell.key && cell.key < *end)
          << absl::CHexEscape(prefix) << " vs " << absl::CHexEscape(cell.key);
    }
  }
}

TEST(KeyCoderTest, DecodeRejectsEmpty) {
  EXPECT_THAT(KeyCoder::Decode(""), StatusIs(StatusCode::kInternal));
}

TEST(KeyCoderTest, DecodeRejectsMissingTerminator) {
  EXPECT_THAT(KeyCoder::Decode("row"), StatusIs(StatusCode::kInternal));
}

TEST(KeyCoderTest, DecodeRejectsTrailingSeparator) {
  EXPECT_THAT(KeyCoder::Decode("row\0"s), StatusIs(StatusCode::kInternal));
}

TEST(KeyCoderTest, DecodeRejectsInvalidEscape) {
  EXPECT_THAT(
      KeyCoder::Decode("a\0\x02"s + "col\0\x01"s + std::string(8, '\0')),
      StatusIs(StatusCode::kInternal));
}

TEST(KeyCoderTest, DecodeRejectsMissingColumn) {
  EXPECT_THAT(KeyCoder::Decode("row\0\x01"s), StatusIs(StatusCode::kInternal));
}

TEST(KeyCoderTest, DecodeRejectsMissingTimestamp) {
  EXPECT_THAT(KeyCoder::Decode(ColumnKeyWithTimestampBytes(0)),
              StatusIs(StatusCode::kInternal));
}

TEST(KeyCoderTest, DecodeRejectsShortTimestamp) {
  EXPECT_THAT(KeyCoder::Decode(ColumnKeyWithTimestampBytes(7)),
              StatusIs(StatusCode::kInternal));
}

TEST(KeyCoderTest, DecodeRejectsLongTimestamp) {
  EXPECT_THAT(KeyCoder::Decode(ColumnKeyWithTimestampBytes(9)),
              StatusIs(StatusCode::kInternal));
}

}  // namespace
}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google
