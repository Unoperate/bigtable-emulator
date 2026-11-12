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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_TABLE_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_TABLE_H

#include "google/cloud/status.h"
#include "google/cloud/status_or.h"
#include "absl/synchronization/mutex.h"
#include "backend/table_operations.h"
#include "row_streamer.h"
#include <google/bigtable/admin/v2/bigtable_table_admin.pb.h>
#include <google/bigtable/admin/v2/table.pb.h>
#include <google/bigtable/v2/bigtable.pb.h>
#include <google/bigtable/v2/data.pb.h>
#include <google/protobuf/field_mask.pb.h>
#include <grpcpp/support/sync_stream.h>
#include <memory>
#include <string>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {

class InMemoryRowTransaction;
class PersistentRowTransaction;

/// Objects of this class represent Bigtable tables.
class Table {
 public:
  static StatusOr<std::shared_ptr<Table>> Create(
      google::bigtable::admin::v2::Table schema, bool should_persist,
      std::string const& data_root = "/tmp/");

  static StatusOr<std::shared_ptr<Table>> Load(
      std::string const& table_name, std::string const& data_root = "/tmp/");

  google::bigtable::admin::v2::Table GetSchema() const;

  Status Update(google::bigtable::admin::v2::Table const& new_schema,
                google::protobuf::FieldMask const& to_update);

  StatusOr<google::bigtable::admin::v2::Table> ModifyColumnFamilies(
      google::bigtable::admin::v2::ModifyColumnFamiliesRequest const& request);

  bool IsDeleteProtected() const;

  StatusOr<google::bigtable::v2::CheckAndMutateRowResponse> CheckAndMutateRow(
      google::bigtable::v2::CheckAndMutateRowRequest const& request);

  Status MutateRow(google::bigtable::v2::MutateRowRequest const& request);

  Status DoMutationsWithPossibleRollbackLocked(
      std::string const& row_key,
      google::protobuf::RepeatedPtrField<google::bigtable::v2::Mutation> const&
          mutations);

  Status ReadRows(google::bigtable::v2::ReadRowsRequest const& request,
                  RowStreamer& row_streamer) const;

  StatusOr<::google::bigtable::v2::ReadModifyWriteRowResponse>
  ReadModifyWriteRow(
      google::bigtable::v2::ReadModifyWriteRowRequest const& request);

  Status SampleRowKeys(
      double pass_probability,
      grpc::ServerWriter<google::bigtable::v2::SampleRowKeysResponse>* writer)
      const;

  Status DropRowRange(
      ::google::bigtable::admin::v2::DropRowRangeRequest const& request);

  void MarkForDeletion();

  // TODO(prawilny): make it follow appropriate convention so that nobody uses
  // it by accident. For testing only
  TableOperations* GetUtilities() { return utilities_.get(); }

  ~Table() = default;

 private:
  Table() = default;

  friend class RowTransaction;
  friend class InMemoryRowTransaction;
  friend class PersistentRowTransaction;
  enum class OpenMode { kCreateNew, kOpenExisting };

  Status PrepareSchema();

  google::bigtable::admin::v2::Table schema_;

  static StatusOr<std::shared_ptr<Table>> Open(
      google::bigtable::admin::v2::Table schema, bool should_persist,
      std::string const& data_root, OpenMode mode);

  Status DoMutationsWithPossibleRollback(
      std::string const& row_key,
      google::protobuf::RepeatedPtrField<google::bigtable::v2::Mutation> const&
          mutations);

  /// Writer-preferring. Data operations take it shared if
  /// `utilities_->AllowsConcurrentDataOperations()`, exclusive otherwise;
  /// admin operations always take it exclusive.
  mutable absl::Mutex mu_;
  std::unique_ptr<TableOperations> utilities_;
};

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_TABLE_H
