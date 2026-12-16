// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "google/cloud/internal/big_endian.h"
#include "google/cloud/internal/make_status.h"
#include "google/cloud/status.h"
#include "google/cloud/status_or.h"
#include "google/cloud/testing_util/status_matchers.h"
#include "absl/strings/escaping.h"
#include "absl/strings/match.h"
#include "absl/strings/str_format.h"
#include "bigtable_limits.h"
#include "column_family.h"
#include "in_memory/in_memory_backend.h"
#include "in_memory/in_memory_column_family.h"
#include "persistent/key_coder.h"
#include "persistent/persistent_backend.h"
#include "persistent/persistent_column_family.h"
#include "table.h"
#include "test_util.h"
#include <google/bigtable/admin/v2/bigtable_table_admin.pb.h>
#include <google/bigtable/admin/v2/table.pb.h>
#include <google/bigtable/v2/bigtable.pb.h>
#include <google/bigtable/v2/data.pb.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {

using ::google::cloud::testing_util::StatusIs;
using ::std::string_literals::operator""s;

constexpr char kTableName[] = "projects/test/instances/test/tables/test";

Status SetCellsInMultipleRows(
    std::shared_ptr<google::cloud::bigtable::emulator::Table> table,
    std::string const& table_name,
    std::map<std::string, std::vector<SetCellParams>> params) {
  for (auto& p : params) {
    auto status = SetCells(table, table_name, p.first, p.second);
    if (!status.ok()) {
      return status;
    }
  }

  return Status();
}

StatusOr<bool> HasInMemoryRowBool(
    std::shared_ptr<google::cloud::bigtable::emulator::Table>& table,
    std::string const& column_family, std::string const& row_key) {
  auto* utilities =
      static_cast<InMemoryTableOperations*>(table->GetUtilities());
  auto column_family_it = utilities->find(column_family);
  if (column_family_it == utilities->end()) {
    return NotFoundError(
        "column family not found in table",
        GCP_ERROR_INFO().WithMetadata("column family", column_family));
  }

  auto const& cf =
      std::static_pointer_cast<InMemoryColumnFamily>(column_family_it->second);
  auto column_family_row_it = cf->find(row_key);
  if (column_family_row_it == cf->end()) {
    return false;
  }

  return true;
}

StatusOr<bool> HasPersistentRowBool(
    std::shared_ptr<google::cloud::bigtable::emulator::Table>& table,
    std::string const& column_family, std::string const& row_key) {
  auto* utilities =
      static_cast<PersistentTableOperations*>(table->GetUtilities());
  auto column_family_it = utilities->find(column_family);
  if (column_family_it == utilities->end()) {
    return NotFoundError(
        "column family not found in table",
        GCP_ERROR_INFO().WithMetadata("column family", column_family));
  }

  auto const& cf = std::static_pointer_cast<PersistentColumnFamily>(
      column_family_it->second);
  auto iter = utilities->GetIterator(cf);
  std::string const row_prefix = KeyCoder::EscapedRowWithSeparator(row_key);
  iter->Seek(row_prefix);
  return iter->Valid() && iter->key().starts_with(row_prefix);
}

StatusOr<bool> HasRowBool(
    std::shared_ptr<google::cloud::bigtable::emulator::Table>& table,
    std::string const& column_family, std::string const& row_key) {
  if (IsPersistent(*table)) {
    return HasPersistentRowBool(table, column_family, row_key);
  }
  return HasInMemoryRowBool(table, column_family, row_key);
}

std::string BackendName(::testing::TestParamInfo<bool> const& info) {
  return info.param ? "Persistent" : "InMemory";
}

/// Runs each test on both backends; GetParam() is true for the persistent
/// one.
class DropRowRange : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() override { std::filesystem::remove_all(TestDataDir()); }
  void TearDown() override { std::filesystem::remove_all(TestDataDir()); }
};

INSTANTIATE_TEST_SUITE_P(Backends, DropRowRange, ::testing::Bool(),
                         BackendName);

TEST_P(DropRowRange, DropAll) {
  std::vector<std::string> column_families = {"column_family_1",
                                              "column_family_2"};

  auto maybe_table = CreateTable(kTableName, column_families, GetParam());
  ASSERT_STATUS_OK(maybe_table);

  auto table = maybe_table.value();

  std::map<std::string, std::vector<SetCellParams>> params = {
      {"0",
       {{column_families[0], "column_1", 1000, "data_0"},
        {column_families[1], "column_1", 3000, "data_2"}}},
      {"1",
       {{column_families[0], "column_1", 2000, "data_1"},
        {column_families[1], "column_1", 4000, "data_3"}}}};

  ASSERT_STATUS_OK(SetCellsInMultipleRows(table, kTableName, params));

  ::google::bigtable::admin::v2::DropRowRangeRequest request;
  request.set_name(kTableName);
  request.set_delete_all_data_from_table(true);

  auto status = table->DropRowRange(request);
  ASSERT_STATUS_OK(status);

  for (auto& p : params) {
    for (auto& set_cell_params : p.second) {
      auto status_or =
          HasRowBool(table, set_cell_params.column_family_name, p.first);
      ASSERT_STATUS_OK(status_or);
      ASSERT_FALSE(status_or.value());
    }
  }
}

TEST_P(DropRowRange, DeleteAllFalseKeepsRows) {
  std::vector<std::string> column_families = {"column_family_1",
                                              "column_family_2"};

  auto maybe_table = CreateTable(kTableName, column_families, GetParam());
  ASSERT_STATUS_OK(maybe_table);

  auto table = maybe_table.value();

  std::map<std::string, std::vector<SetCellParams>> params = {
      {"0",
       {{column_families[0], "column_1", 1000, "data_0"},
        {column_families[1], "column_1", 3000, "data_2"}}},
      {"1",
       {{column_families[0], "column_1", 2000, "data_1"},
        {column_families[1], "column_1", 4000, "data_3"}}}};

  ASSERT_STATUS_OK(SetCellsInMultipleRows(table, kTableName, params));

  ::google::bigtable::admin::v2::DropRowRangeRequest request;
  request.set_name(kTableName);
  request.set_delete_all_data_from_table(false);

  ASSERT_STATUS_OK(table->DropRowRange(request));

  for (auto& p : params) {
    for (auto& set_cell_params : p.second) {
      auto status_or =
          HasRowBool(table, set_cell_params.column_family_name, p.first);
      ASSERT_STATUS_OK(status_or);
      EXPECT_TRUE(status_or.value());
    }
  }
}

TEST_P(DropRowRange, DropSome) {
  std::vector<std::string> column_families = {"column_family_1",
                                              "column_family_2"};

  auto maybe_table = CreateTable(kTableName, column_families, GetParam());
  ASSERT_STATUS_OK(maybe_table);

  auto table = maybe_table.value();

  std::map<std::string, std::vector<SetCellParams>> params = {
      {"a",
       {
           {column_families[0], "column_1", 1000, "data_0"},
       }},
      {"aa",
       {{column_families[0], "column_1", 2000, "data_1"},
        {column_families[1], "column_1", 5000, "data_5"}}},
      {"aaa", {{column_families[0], "column_1", 3000, "data_2"}}},
      {"aab", {{column_families[0], "column_1", 4000, "data_3"}}},
      {"ab", {{column_families[1], "column_1", 6000, "data_6"}}},
  };

  ASSERT_STATUS_OK(SetCellsInMultipleRows(table, kTableName, params));

  ::google::bigtable::admin::v2::DropRowRangeRequest request;
  request.set_name(kTableName);
  std::string prefix = "aa";
  request.set_row_key_prefix(prefix);

  auto status = table->DropRowRange(request);
  ASSERT_STATUS_OK(status);

  for (auto& p : params) {
    for (auto& set_cell_params : p.second) {
      if (absl::StartsWith(p.first, prefix)) {
        auto status_or =
            HasRowBool(table, set_cell_params.column_family_name, p.first);
        ASSERT_STATUS_OK(status_or);
        ASSERT_FALSE(status_or.value());
      } else {
        auto status_or =
            HasRowBool(table, set_cell_params.column_family_name, p.first);
        ASSERT_STATUS_OK(status_or);
        ASSERT_TRUE(status_or.value());
      }
    }
  }
}

TEST_P(DropRowRange, PrefixDropsOnlyRowsStartingWithIt) {
  struct Case {
    std::string row_prefix;
    std::vector<std::string> rows_to_keep;
    std::vector<std::string> rows_to_drop;
  };
  std::vector<Case> const cases = {
      {"a", {"`", "b"}, {"a", "a\0"s, "ab"}},
      {"a\0"s, {"a", "ab"}, {"a\0"s, "a\0b"s}},
      {"\xFF", {"\xFE", "\xFE\xFF"}, {"\xFF", "\xFF\0"s, "\xFF\xFF"}},
  };
  std::vector<std::string> column_families = {"cf"};
  auto maybe_table = CreateTable(kTableName, column_families, GetParam());
  ASSERT_STATUS_OK(maybe_table);
  auto table = maybe_table.value();

  for (auto const& c : cases) {
    for (auto const& rows : {c.rows_to_keep, c.rows_to_drop}) {
      for (auto const& row : rows) {
        std::vector<SetCellParams> cells = {{"cf", "c", 1000, "v"}};
        ASSERT_STATUS_OK(SetCells(table, kTableName, row, cells));
      }
    }
    ::google::bigtable::admin::v2::DropRowRangeRequest request;
    request.set_name(kTableName);
    request.set_row_key_prefix(c.row_prefix);
    ASSERT_STATUS_OK(table->DropRowRange(request));

    for (auto const& row : c.rows_to_keep) {
      auto has_row = HasRowBool(table, "cf", row);
      ASSERT_STATUS_OK(has_row);
      EXPECT_TRUE(*has_row)
          << absl::CHexEscape(c.row_prefix) << " vs " << absl::CHexEscape(row);
    }
    for (auto const& row : c.rows_to_drop) {
      auto has_row = HasRowBool(table, "cf", row);
      ASSERT_STATUS_OK(has_row);
      EXPECT_FALSE(*has_row)
          << absl::CHexEscape(c.row_prefix) << " vs " << absl::CHexEscape(row);
    }
  }
}

TEST_P(DropRowRange, MaxBytePrefixKeepsRowsBelowIt) {
  std::vector<std::string> column_families = {"empty", "below"};
  auto maybe_table = CreateTable(kTableName, column_families, GetParam());
  ASSERT_STATUS_OK(maybe_table);
  auto table = maybe_table.value();
  std::vector<SetCellParams> cells = {{"below", "c", 1000, "v"}};
  ASSERT_STATUS_OK(SetCells(table, kTableName, "a", cells));

  ::google::bigtable::admin::v2::DropRowRangeRequest request;
  request.set_name(kTableName);
  request.set_row_key_prefix("\xFF");
  ASSERT_STATUS_OK(table->DropRowRange(request));

  auto has_row = HasRowBool(table, "below", "a");
  ASSERT_STATUS_OK(has_row);
  EXPECT_TRUE(*has_row);
}

TEST_P(DropRowRange, InvalidRequestFailsBeforeTableAccess) {
  std::vector<std::string> column_families = {"cf"};
  auto maybe_table = CreateTable(kTableName, column_families, GetParam());
  ASSERT_STATUS_OK(maybe_table);
  // Closing the table resets its operations_, so any request that reaches
  // AdminOperations() fails with kNotFound. Getting kInvalidArgument shows each
  // check runs before the table is accessed.
  ASSERT_STATUS_OK((*maybe_table)->Close());

  ::google::bigtable::admin::v2::DropRowRangeRequest no_target;
  no_target.set_name(kTableName);
  auto empty_prefix = no_target;
  empty_prefix.set_row_key_prefix("");
  auto long_prefix = no_target;
  long_prefix.set_row_key_prefix(std::string(kMaxRowLen + 1, 'a'));

  for (auto const& request : {no_target, empty_prefix, long_prefix}) {
    EXPECT_THAT((*maybe_table)->DropRowRange(request),
                StatusIs(StatusCode::kInvalidArgument))
        << request.DebugString();
  }
}

TEST_P(DropRowRange, DropAllKeepsAggregateFamily) {
  auto maybe_table = CreateTable(
      CreateSchema(kTableName, {{"sum", SumColumnFamily()}}), GetParam());
  ASSERT_STATUS_OK(maybe_table);
  auto table = maybe_table.value();

  auto const add = AddToCellRequest(kTableName, "row", "sum", "c", 1000, 100);
  ASSERT_STATUS_OK(table->MutateRow(add, kNoDeadline));

  ::google::bigtable::admin::v2::DropRowRangeRequest request;
  request.set_name(kTableName);
  request.set_delete_all_data_from_table(true);
  ASSERT_STATUS_OK(table->DropRowRange(request));

  ASSERT_STATUS_OK(table->MutateRow(add, kNoDeadline));
  ASSERT_STATUS_OK(table->MutateRow(add, kNoDeadline));
  EXPECT_STATUS_OK(
      HasCell(table, "sum", "row", "c", 1000,
              google::cloud::internal::EncodeBigEndian<std::int64_t>(200)));
}

class FailingDropOperations : public InMemoryTableOperations {
 public:
  Status DropRowRange(std::string const&) override {
    return UnavailableError("write failed", GCP_ERROR_INFO());
  }
  Status RemoveAllDataFromColumnFamilies() override {
    return UnavailableError("commit failed", GCP_ERROR_INFO());
  }
};

TEST(DropRowRangeFailure, UnavailableMarksTableUnavailable) {
  ::google::bigtable::admin::v2::DropRowRangeRequest prefix_request;
  prefix_request.set_name(kTableName);
  prefix_request.set_row_key_prefix("a");
  ::google::bigtable::admin::v2::DropRowRangeRequest all_request;
  all_request.set_name(kTableName);
  all_request.set_delete_all_data_from_table(true);

  for (auto const& request : {prefix_request, all_request}) {
    ::google::bigtable::admin::v2::Table schema;
    schema.set_name(kTableName);
    Table table(kTableName, std::move(schema),
                std::make_unique<FailingDropOperations>());
    EXPECT_THAT(table.DropRowRange(request), StatusIs(StatusCode::kUnavailable))
        << request.DebugString();
    EXPECT_THAT(table.CheckAvailable(), StatusIs(StatusCode::kUnavailable))
        << request.DebugString();
  }
}

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google
