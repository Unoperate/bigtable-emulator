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

#include "backend/table_operations.h"
#include "google/cloud/internal/make_status.h"
#include "google/cloud/status.h"
#include "absl/strings/str_format.h"
#include "backend/in_memory/in_memory_column_family.h"
#include "column_family.h"
#include <google/bigtable/admin/v2/types.pb.h>
#include <google/bigtable/v2/bigtable.pb.h>
#include <google/bigtable/v2/data.pb.h>
#include <map>
#include <string>
#include <utility>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {

Status ValidateAddToCellTransaction(
    ::google::bigtable::v2::Mutation_AddToCell const& add_to_cell,
    absl::optional<::google::bigtable::admin::v2::Type> const& cf_value_type) {
  if (!cf_value_type.has_value() ||
      !cf_value_type.value().has_aggregate_type()) {
    return InvalidArgumentError(
        "column family is not configured to contain aggregation cells or "
        "aggregation type not properly configured",
        GCP_ERROR_INFO().WithMetadata("column family",
                                      add_to_cell.family_name()));
  }

  // Ensure that we support the aggregation that is configured in the
  // column family.
  switch (cf_value_type.value().aggregate_type().aggregator_case()) {
    case google::bigtable::admin::v2::Type::Aggregate::kSum:
    case google::bigtable::admin::v2::Type::Aggregate::kMin:
    case google::bigtable::admin::v2::Type::Aggregate::kMax:
      break;
    default:
      return UnimplementedError(
          "column family configured with unimplemented aggregation",
          GCP_ERROR_INFO()
              .WithMetadata("column family", add_to_cell.family_name())
              .WithMetadata("configured aggregation",
                            absl::StrFormat("%d", cf_value_type.value()
                                                      .aggregate_type()
                                                      .aggregator_case())));
  }

  if (!add_to_cell.has_input()) {
    return InvalidArgumentError(
        "input not set",
        GCP_ERROR_INFO().WithMetadata("mutation", add_to_cell.DebugString()));
  }

  switch (add_to_cell.input().kind_case()) {
    case google::bigtable::v2::Value::kIntValue:
      if (!add_to_cell.input().has_int_value()) {
        return InvalidArgumentError("input value not set",
                                    GCP_ERROR_INFO().WithMetadata(
                                        "mutation", add_to_cell.DebugString()));
      }
      break;
    default:
      return InvalidArgumentError(
          "only int64 values are supported",
          GCP_ERROR_INFO().WithMetadata("mutation", add_to_cell.DebugString()));
  }

  if (!add_to_cell.has_column_qualifier() ||
      !add_to_cell.column_qualifier().has_raw_value()) {
    return InvalidArgumentError(
        "column qualifier not set",
        GCP_ERROR_INFO().WithMetadata("mutation", add_to_cell.DebugString()));
  }

  return Status();
}

// NOLINTBEGIN(readability-convert-member-functions-to-static)
Status RowTransaction::MergeToCell(
    ::google::bigtable::v2::Mutation_MergeToCell const& merge_to_cell) {
  return UnimplementedError(
      "Unsupported mutation type.",
      GCP_ERROR_INFO().WithMetadata("mutation", merge_to_cell.DebugString()));
}
// NOLINTEND(readability-convert-member-functions-to-static)

google::bigtable::v2::ReadModifyWriteRowResponse
FamiliesToReadModifyWriteResponse(
    std::string const& row_key,
    std::map<std::string, InMemoryColumnFamily> const& families) {
  google::bigtable::v2::ReadModifyWriteRowResponse resp;
  auto* row = resp.mutable_row();
  row->set_key(row_key);

  for (auto const& fam : families) {
    auto* family = row->add_families();
    family->set_name(fam.first);
    for (auto const& r : fam.second) {
      for (auto const& cfr : r.second) {
        auto* col = family->add_columns();
        col->set_qualifier(cfr.first);
        for (auto const& cr : cfr.second) {
          auto* cell = col->add_cells();
          cell->set_timestamp_micros(cr.first.count());
          cell->set_value(std::move(cr.second));
        }
      }
    }
  }

  return resp;
}

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google
