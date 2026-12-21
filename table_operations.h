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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_TABLE_OPERATIONS_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_TABLE_OPERATIONS_H

#include "google/cloud/status.h"
#include "google/cloud/status_or.h"
#include "absl/types/optional.h"
#include <google/bigtable/v2/bigtable.pb.h>
#include <google/bigtable/v2/data.pb.h>
#include <chrono>
#include <string>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {

namespace btproto = ::google::bigtable::v2;

/// One row operation, rolled back if destroyed without Commit(). Lives only
/// while the Table holds its data lock.
class RowTransaction {
 public:
  explicit RowTransaction(std::string const& row_key) : row_key_(row_key) {}
  virtual ~RowTransaction() = default;

  // timestamp_override, if provided, will be used instead of
  // set_cell.timestamp. The override is used to set the timestamp to
  // the server time in case a timestamp of -1 is provided.
  virtual Status SetCell(
      ::google::bigtable::v2::Mutation_SetCell const& set_cell,
      absl::optional<std::chrono::microseconds> timestamp_override) = 0;
  virtual Status AddToCell(
      ::google::bigtable::v2::Mutation_AddToCell const& add_to_cell) = 0;
  /// Returns UNIMPLEMENTED for now.
  virtual Status MergeToCell(
      ::google::bigtable::v2::Mutation_MergeToCell const& merge_to_cell) = 0;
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

  /// Whether `filter` leaves any cell of this row.
  virtual StatusOr<bool> RowMatches(
      absl::optional<btproto::RowFilter> const& filter) = 0;

  virtual Status Commit() = 0;

 protected:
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

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_TABLE_OPERATIONS_H
