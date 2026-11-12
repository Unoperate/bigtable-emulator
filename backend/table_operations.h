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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_BACKEND_TABLE_OPERATIONS_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_BACKEND_TABLE_OPERATIONS_H

#include "google/cloud/internal/make_status.h"
#include "google/cloud/status.h"
#include "google/cloud/status_or.h"
#include "absl/types/optional.h"
#include "backend/in_memory/in_memory_column_family.h"
#include "column_family.h"
#include "filter.h"
#include "range_set.h"
#include <google/bigtable/admin/v2/bigtable_table_admin.pb.h>
#include <google/bigtable/admin/v2/table.pb.h>
#include <google/bigtable/admin/v2/types.pb.h>
#include <google/bigtable/v2/bigtable.pb.h>
#include <google/bigtable/v2/data.pb.h>
#include <chrono>
#include <map>
#include <memory>
#include <string>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {

class RowTransaction;

Status ValidateAddToCellTransaction(
    ::google::bigtable::v2::Mutation_AddToCell const& add_to_cell,
    absl::optional<::google::bigtable::admin::v2::Type> const& cf_value_type);

google::bigtable::v2::ReadModifyWriteRowResponse
FamiliesToReadModifyWriteResponse(
    std::string const& row_key,
    std::map<std::string, InMemoryColumnFamily> const& families);

/**
 * This class encapsulates implementation-specific details of a table,
 * such as creating cell streams, locking etc.
 */
class TableOperations {
 public:
  virtual ~TableOperations() = default;

  virtual std::unique_ptr<RowTransaction> NewRowTransaction(
      std::string const& row_key) = 0;

  virtual StatusOr<CellStream> CreateCellStream(
      std::shared_ptr<StringRangeSet> range_set,
      absl::optional<google::bigtable::v2::RowFilter>) const = 0;

  virtual StatusOr<std::size_t> GetRowCountEstimate() = 0;

  virtual Status RemoveAllDataFromColumnFamilies() = 0;

  virtual Status DropRowRange(std::string const& row_key_prefix) = 0;

  virtual StatusOr<google::bigtable::admin::v2::Table> ModifyColumnFamilies(
      google::bigtable::admin::v2::ModifyColumnFamiliesRequest const& request,
      google::bigtable::admin::v2::Table schema) = 0;

  virtual void Cleanup() = 0;

  virtual Status PersistSchema(google::bigtable::admin::v2::Table const&) = 0;

  /**
   * Table object would like to use locking, but depending on the type
   * (InMemory, Persistent), it would like to lock a different lock (mutex, or
   * shared). ScopedLock abstract this.
   */
  class ScopedLock {
   public:
    explicit ScopedLock(TableOperations* parent, bool modify_cfs)
        : parent_(parent), modify_cfs_(modify_cfs) {
      parent_->LockScopeImpl(modify_cfs_);
    }

    ScopedLock(ScopedLock const&) = delete;
    ScopedLock& operator=(ScopedLock const&) = delete;

    ~ScopedLock() { parent_->UnlockScopeImpl(modify_cfs_); }

   private:
    TableOperations* parent_;
    bool modify_cfs_;
  };

  ScopedLock LockScope(bool modify_cfs) { return ScopedLock(this, modify_cfs); }

 protected:
  virtual void LockScopeImpl(bool modify_cfs) const = 0;
  virtual void UnlockScopeImpl(bool modify_cfs) const = 0;
};

template <class CF>
class TableOperationsBase : public TableOperations {
 public:
  typename std::map<std::string, std::shared_ptr<CF>>::iterator begin() {
    return column_families_.begin();
  }
  typename std::map<std::string, std::shared_ptr<CF>>::iterator end() {
    return column_families_.end();
  }
  typename std::map<std::string, std::shared_ptr<CF>>::iterator find(
      std::string const& column_family) {
    return column_families_.find(column_family);
  }

  template <typename MESSAGE>
  StatusOr<std::shared_ptr<CF>> FindColumnFamily(MESSAGE const& message) const {
    auto column_family_it = column_families_.find(message.family_name());
    if (column_family_it == column_families_.end()) {
      return google::cloud::internal::NotFoundError(
          "No such column family.",
          GCP_ERROR_INFO().WithMetadata("column family",
                                        message.family_name()));
    }
    return column_family_it->second;
  }

 protected:
  std::map<std::string, std::shared_ptr<CF>> column_families_;
};

class RowTransaction {
 public:
  explicit RowTransaction(std::string const& row_key) : row_key_(row_key) {}
  virtual ~RowTransaction() = default;

  virtual Status commit() = 0;

  // timestamp_override, if provided, will be used instead of
  // set_cell.timestamp. The override is used to set the timestamp to
  // the server time in case a timestamp <= 0 is provided.
  virtual Status SetCell(
      ::google::bigtable::v2::Mutation_SetCell const& set_cell,
      absl::optional<std::chrono::microseconds> timestamp_override) = 0;
  virtual Status AddToCell(
      ::google::bigtable::v2::Mutation_AddToCell const& add_to_cell,
      absl::optional<std::chrono::microseconds> timestamp_override) = 0;
  ;
  Status MergeToCell(
      ::google::bigtable::v2::Mutation_MergeToCell const& merge_to_cell);
  virtual Status DeleteFromColumn(
      ::google::bigtable::v2::Mutation_DeleteFromColumn const&
          delete_from_column) = 0;
  virtual Status DeleteFromFamily(
      ::google::bigtable::v2::Mutation_DeleteFromFamily const&
          delete_from_family) = 0;
  virtual Status DeleteFromRow() = 0;

  virtual StatusOr<::google::bigtable::v2::ReadModifyWriteRowResponse>
  ReadModifyWriteRow(
      google::bigtable::v2::ReadModifyWriteRowRequest const& request) = 0;

  // row_key_ is initialized from the request proto, and therefore it
  // is safe to access it while the mutation request is ongoing. We
  // store a reference to it to avoid copying a potentially very large
  // (up to 4KB) value.
  std::string const& row_key_;
};

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_BACKEND_TABLE_OPERATIONS_H
