// Copyright 2024 Google LLC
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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_BACKEND_IN_MEMORY_IN_MEMORY_BACKEND_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_BACKEND_IN_MEMORY_IN_MEMORY_BACKEND_H

#include "google/cloud/status.h"
#include "google/cloud/status_or.h"
#include "absl/strings/match.h"
#include "absl/types/optional.h"
#include "absl/types/variant.h"
#include "backend/in_memory/in_memory_column_family.h"
#include "backend/table_operations.h"
#include "column_family.h"
#include "filter.h"
#include "range_set.h"
#include <google/bigtable/admin/v2/bigtable_table_admin.pb.h>
#include <google/bigtable/admin/v2/table.pb.h>
#include <google/bigtable/v2/bigtable.pb.h>
#include <google/bigtable/v2/data.pb.h>
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <map>
#include <memory>
#include <mutex>
#include <stack>
#include <string>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {

struct RestoreValue {
  InMemoryColumnFamily& column_family;
  std::string column_qualifier;
  std::chrono::microseconds timestamp;
  std::string value;
};

struct DeleteValue {
  InMemoryColumnFamily& column_family;
  std::string column_qualifier;
  std::chrono::microseconds timestamp;
};

// NOLINTNEXTLINE(misc-multiple-inheritance)
class InMemoryTableOperations
    : public TableOperationsBase<InMemoryColumnFamily>,
      public std::enable_shared_from_this<InMemoryTableOperations> {
 public:
  static StatusOr<std::shared_ptr<TableOperations>> Create(
      google::bigtable::admin::v2::Table const& schema);

  std::unique_ptr<RowTransaction> NewRowTransaction(
      std::string const& row_key) override;

  StatusOr<CellStream> CreateCellStream(
      std::shared_ptr<StringRangeSet> range_set,
      absl::optional<google::bigtable::v2::RowFilter>) const override;

  StatusOr<std::size_t> GetRowCountEstimate() override {
    std::size_t row_count_estimate = 0;
    for (auto const& cf : column_families_) {
      row_count_estimate = std::max(cf.second->size(), row_count_estimate);
    }

    return row_count_estimate;
  };

  Status RemoveAllDataFromColumnFamilies() override {
    for (auto& column_family : column_families_) {
      column_family.second->RemoveAllDataFromColumnFamily();
    }
    return Status();
  }

  Status DropRowRange(std::string const& row_key_prefix) override {
    for (auto& cf : column_families_) {
      for (auto row_it = cf.second->lower_bound(row_key_prefix);
           row_it != cf.second->end();) {
        if (absl::StartsWith(row_it->first, row_key_prefix)) {
          row_it = cf.second->erase(row_it);
        } else {
          break;
        }
      }
    }
    return Status();
  }

  StatusOr<google::bigtable::admin::v2::Table> ModifyColumnFamilies(
      google::bigtable::admin::v2::ModifyColumnFamiliesRequest const& request,
      google::bigtable::admin::v2::Table schema) override;

  Status PersistSchema(
      google::bigtable::admin::v2::Table const& /*schema*/) override {
    return Status();
  }

  void Cleanup() override { column_families_.clear(); }

 protected:
  void LockScopeImpl(bool /*modify_cfs*/) const override { mu_.lock(); }

  void UnlockScopeImpl(bool /*modify_cfs*/) const override { mu_.unlock(); }

 private:
  std::shared_ptr<InMemoryTableOperations> get() { return shared_from_this(); }

  mutable std::mutex mu_;
};

class InMemoryRowTransaction : public RowTransaction {
 public:
  explicit InMemoryRowTransaction(
      std::shared_ptr<InMemoryTableOperations> utilities,
      std::string const& row_key)
      : RowTransaction(row_key), utilities_(std::move(utilities)) {}

  ~InMemoryRowTransaction() override {
    if (!committed_) {
      Undo();
    }
  };

  Status commit() override {
    committed_ = true;
    return Status();
  }

  Status AddToCell(
      ::google::bigtable::v2::Mutation_AddToCell const& add_to_cell,
      absl::optional<std::chrono::microseconds> timestamp_override) override;

  // timestamp_override, if provided, will be used instead of
  // set_cell.timestamp. The override is used to set the timestamp to
  // the server time in case a timestamp <= 0 is provided.
  Status SetCell(
      ::google::bigtable::v2::Mutation_SetCell const& set_cell,
      absl::optional<std::chrono::microseconds> timestamp_override) override;
  Status DeleteFromColumn(
      ::google::bigtable::v2::Mutation_DeleteFromColumn const&
          delete_from_column) override;
  Status DeleteFromFamily(
      ::google::bigtable::v2::Mutation_DeleteFromFamily const&
          delete_from_family) override;
  Status DeleteFromRow() override;

  StatusOr<::google::bigtable::v2::ReadModifyWriteRowResponse>
  ReadModifyWriteRow(
      google::bigtable::v2::ReadModifyWriteRowRequest const& request) override;

 private:
  void Undo();
  std::shared_ptr<InMemoryTableOperations> utilities_;
  bool committed_ = false;
  std::stack<absl::variant<DeleteValue, RestoreValue>> undo_;
};

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_BACKEND_IN_MEMORY_IN_MEMORY_BACKEND_H
