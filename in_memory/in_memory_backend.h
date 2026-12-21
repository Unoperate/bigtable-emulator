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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_IN_MEMORY_IN_MEMORY_BACKEND_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_IN_MEMORY_IN_MEMORY_BACKEND_H

#include "google/cloud/status.h"
#include "google/cloud/status_or.h"
#include "absl/types/optional.h"
#include "absl/types/variant.h"
#include "in_memory/in_memory_column_family.h"
#include "table.h"
#include <google/bigtable/v2/bigtable.pb.h>
#include <google/bigtable/v2/data.pb.h>
#include <chrono>
#include <memory>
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

class InMemoryRowTransaction {
 public:
  explicit InMemoryRowTransaction(std::shared_ptr<Table> table,
                                  std::string const& row_key)
      : row_key_(row_key) {
    table_ = std::move(table);
    committed_ = false;
  };

  ~InMemoryRowTransaction() {
    if (!committed_) {
      Undo();
    }
  };

  void commit() { committed_ = true; }

  // timestamp_override, if provided, will be used instead of
  // set_cell.timestamp. The override is used to set the timestamp to
  // the server time in case a timestamp <= 0 is provided.
  Status SetCell(::google::bigtable::v2::Mutation_SetCell const& set_cell,
                 absl::optional<std::chrono::microseconds> timestamp_override =
                     absl::nullopt);
  Status AddToCell(
      ::google::bigtable::v2::Mutation_AddToCell const& add_to_cell,
      absl::optional<std::chrono::microseconds> timestamp_override);
  Status MergeToCell(
      ::google::bigtable::v2::Mutation_MergeToCell const& merge_to_cell);
  Status DeleteFromColumn(
      ::google::bigtable::v2::Mutation_DeleteFromColumn const&
          delete_from_column);
  Status DeleteFromFamily(
      ::google::bigtable::v2::Mutation_DeleteFromFamily const&
          delete_from_family);
  Status DeleteFromRow();

  StatusOr<::google::bigtable::v2::ReadModifyWriteRowResponse>
  ReadModifyWriteRow(
      google::bigtable::v2::ReadModifyWriteRowRequest const& request);

 private:
  void Undo();

  bool committed_;
  std::shared_ptr<Table> table_;
  std::stack<absl::variant<DeleteValue, RestoreValue>> undo_;
  // row_key_ is initialized from the request proto and therefore it
  // is safe to access it while the mutation request is ongoing. We
  // store a reference to it to avoid copying a potentially very large
  // (up to 4KB) value.
  std::string const& row_key_;
};

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_BIGTABLE_EMULATOR_IN_MEMORY_IN_MEMORY_BACKEND_H
