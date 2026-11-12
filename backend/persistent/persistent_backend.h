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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_BACKEND_PERSISTENT_PERSISTENT_BACKEND_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_BACKEND_PERSISTENT_PERSISTENT_BACKEND_H

#include "google/cloud/status.h"
#include "google/cloud/status_or.h"
#include "absl/types/optional.h"
#include "backend/persistent/persistent_column_family.h"
#include "backend/table_operations.h"
#include "column_family.h"
#include "filter.h"
#include "range_set.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include <google/bigtable/admin/v2/bigtable_table_admin.pb.h>
#include <google/bigtable/admin/v2/table.pb.h>
#include <google/bigtable/v2/bigtable.pb.h>
#include <google/bigtable/v2/data.pb.h>
#include <chrono>
#include <cstddef>
#include <memory>
#include <shared_mutex>
#include <string>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {

class PersistentRowTransaction;

// NOLINTNEXTLINE(misc-multiple-inheritance)
class PersistentTableOperations
    : public TableOperationsBase<PersistentColumnFamily>,
      public std::enable_shared_from_this<PersistentTableOperations> {
 public:
  static StatusOr<std::shared_ptr<TableOperations>> CreateNew(
      std::string const& data_root, google::bigtable::admin::v2::Table& schema);

  static StatusOr<std::shared_ptr<TableOperations>> OpenExisting(
      std::string const& data_root, google::bigtable::admin::v2::Table& schema);

  std::unique_ptr<RowTransaction> NewRowTransaction(
      std::string const& row_key) override;

  StatusOr<CellStream> CreateCellStream(
      std::shared_ptr<StringRangeSet> range_set,
      absl::optional<google::bigtable::v2::RowFilter>) const override;

  StatusOr<std::size_t> GetRowCountEstimate() override;
  Status RemoveAllDataFromColumnFamilies() override;

  Status DropRowRange(std::string const& row_key_prefix) override;

  StatusOr<google::bigtable::admin::v2::Table> ModifyColumnFamilies(
      google::bigtable::admin::v2::ModifyColumnFamiliesRequest const& request,
      google::bigtable::admin::v2::Table schema) override;

  Status PersistSchema(
      google::bigtable::admin::v2::Table const& schema) override;

  void Cleanup() override {
    column_families_.clear();
    db_.reset();
  }

  StatusOr<google::bigtable::admin::v2::Table> LoadSchema() const;

  std::unique_ptr<rocksdb::Iterator> GetIterator(
      std::shared_ptr<PersistentColumnFamily> const& cf) const {
    return std::unique_ptr<rocksdb::Iterator>(
        db_->NewIterator(rocksdb::ReadOptions(), cf->GetRaw()));
  }

  friend PersistentRowTransaction;

 protected:
  /**
   * Persistent table gets the shared lock when it doesn't modify schema,
   * and exclusive otherwise.
   *
   * @param modify_cfs
   * Controls whether to get exclusive or shared lock
   */
  void LockScopeImpl(bool modify_cfs) const override {
    if (modify_cfs) {
      mu_.lock();
    } else {
      mu_.lock_shared();
    }
  }

  /**
   * Persistent table gets the shared lock when it doesn't modify schema,
   * and exclusive otherwise.
   *
   * @param modify_cfs
   * Controls whether to get exclusive or shared lock
   */
  void UnlockScopeImpl(bool modify_cfs) const override {
    if (modify_cfs) {
      mu_.unlock();
    } else {
      mu_.unlock_shared();
    }
  }

 private:
  Status ReconcileColumnFamiliesToTarget(
      ::google::bigtable::admin::v2::Table const& target_schema);

  std::shared_ptr<PersistentTableOperations> get() {
    return shared_from_this();
  }

  std::string table_name_;
  /**
   * To close a rocksdb database, in the simplest case it is enough to delete a
   * pointer to it
   * (https://github.com/facebook/rocksdb/wiki/basic-operations#closing-a-database,
   * https://github.com/facebook/rocksdb/wiki/basic-operations#concurrency).
   * We also don't need to care about locking here, as rocksdb has internal
   * synchronization.
   */
  std::shared_ptr<rocksdb::TransactionDB> db_;
  mutable std::shared_mutex mu_;
};

class PersistentRowTransaction : public RowTransaction {
 public:
  explicit PersistentRowTransaction(
      std::shared_ptr<PersistentTableOperations> utilities,
      std::string const& row_key, rocksdb::TransactionDB* db)
      : RowTransaction(row_key), utilities_(std::move(utilities)) {
    txn_ = std::unique_ptr<rocksdb::Transaction>(
        db->BeginTransaction(rocksdb::WriteOptions()));
  }

  Status commit() override;
  Status AddToCell(
      ::google::bigtable::v2::Mutation_AddToCell const& add_to_cell,
      absl::optional<std::chrono::microseconds> timestamp_override) override;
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
  std::unique_ptr<rocksdb::Transaction> txn_;
  std::shared_ptr<PersistentTableOperations> utilities_;
};

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_BACKEND_PERSISTENT_PERSISTENT_BACKEND_H
