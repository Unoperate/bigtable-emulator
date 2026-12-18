#include "test_util.h"
#include "google/cloud/status.h"
#include "google/cloud/status_or.h"
#include "in_memory/in_memory_backend.h"
#include "in_memory/in_memory_column_family.h"
#include "table.h"
#include <google/bigtable/admin/v2/table.pb.h>
#include <google/bigtable/v2/bigtable.pb.h>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <vector>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {

StatusOr<std::shared_ptr<Table>> CreateTable(
    std::string const& table_name, std::vector<std::string>& column_families) {
  ::google::bigtable::admin::v2::Table schema;
  schema.set_name(table_name);
  for (auto& column_family_name : column_families) {
    (*schema.mutable_column_families())[column_family_name] =
        ::google::bigtable::admin::v2::ColumnFamily();
  }
  return CreateTable(std::move(schema));
}

StatusOr<std::shared_ptr<Table>> CreateTable(
    ::google::bigtable::admin::v2::Table schema) {
  auto status = PrepareTableSchema(schema);
  if (!status.ok()) {
    return status;
  }
  auto maybe_operations = InMemoryBackend().CreateTable(schema);
  if (!maybe_operations) {
    return maybe_operations.status();
  }
  auto name = schema.name();
  return std::make_shared<Table>(std::move(name), std::move(schema),
                                 *std::move(maybe_operations));
}

Status SetCells(
    std::shared_ptr<google::cloud::bigtable::emulator::Table>& table,
    std::string const& table_name, std::string const& row_key,
    std::vector<SetCellParams>& set_cell_params) {
  ::google::bigtable::v2::MutateRowRequest mutation_request;
  mutation_request.set_table_name(table_name);
  mutation_request.set_row_key(row_key);

  for (auto m : set_cell_params) {
    auto* mutation_request_mutation = mutation_request.add_mutations();
    auto* set_cell_mutation = mutation_request_mutation->mutable_set_cell();
    set_cell_mutation->set_family_name(m.column_family_name);
    set_cell_mutation->set_column_qualifier(m.column_qualifier);
    set_cell_mutation->set_timestamp_micros(m.timestamp_micros);
    set_cell_mutation->set_value(m.data);
  }

  return table->MutateRow(mutation_request);
}

::google::bigtable::admin::v2::Table CreateSchema(
    std::string const& table_name,
    std::map<std::string, ::google::bigtable::admin::v2::ColumnFamily> const&
        column_families) {
  ::google::bigtable::admin::v2::Table schema;

  schema.set_name(table_name);
  for (auto const& cf : column_families) {
    (*schema.mutable_column_families())[cf.first] = cf.second;
  }

  return schema;
}

::google::bigtable::admin::v2::ColumnFamily SumColumnFamily() {
  ::google::bigtable::admin::v2::ColumnFamily column_family;
  auto* aggregate =
      column_family.mutable_value_type()->mutable_aggregate_type();
  aggregate->mutable_sum();
  aggregate->mutable_input_type()
      ->mutable_int64_type()
      ->mutable_encoding()
      ->mutable_big_endian_bytes();
  return column_family;
}

::google::bigtable::v2::MutateRowRequest AddToCellRequest(
    std::string const& table_name, std::string const& row_key,
    std::string const& column_family, std::string const& column_qualifier,
    int64_t timestamp_micros, int64_t value) {
  ::google::bigtable::v2::MutateRowRequest request;
  request.set_table_name(table_name);
  request.set_row_key(row_key);
  auto* add_to_cell = request.add_mutations()->mutable_add_to_cell();
  add_to_cell->set_family_name(column_family);
  add_to_cell->mutable_column_qualifier()->set_raw_value(column_qualifier);
  add_to_cell->mutable_timestamp()->set_raw_timestamp_micros(timestamp_micros);
  add_to_cell->mutable_input()->set_int_value(value);
  return request;
}

Status HasCell(std::shared_ptr<google::cloud::bigtable::emulator::Table>& table,
               std::string const& column_family, std::string const& row_key,
               std::string const& column_qualifier, int64_t timestamp_micros,
               std::string const& value) {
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
    return NotFoundError("no row key found in column family",
                         GCP_ERROR_INFO()
                             .WithMetadata("row key", row_key)
                             .WithMetadata("column family", column_family));
  }

  auto& column_family_row = column_family_row_it->second;
  auto column_row_it = column_family_row.find(column_qualifier);
  if (column_row_it == column_family_row.end()) {
    return NotFoundError(
        "no column found with qualifier",
        GCP_ERROR_INFO().WithMetadata("column qualifier", column_qualifier));
  }

  auto& column_row = column_row_it->second;
  auto timestamp_it =
      column_row.find(std::chrono::microseconds(timestamp_micros));
  if (timestamp_it == column_row.end()) {
    return NotFoundError(
        "timestamp not found",
        GCP_ERROR_INFO().WithMetadata("timestamp",
                                      absl::StrFormat("%d", timestamp_micros)));
  }

  if (timestamp_it->second != value) {
    return NotFoundError("wrong value",
                         GCP_ERROR_INFO()
                             .WithMetadata("expected", value)
                             .WithMetadata("found", timestamp_it->second));
  }

  return Status();
}

Status HasRow(std::shared_ptr<google::cloud::bigtable::emulator::Table>& table,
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
    return NotFoundError("row key not found in column family",
                         GCP_ERROR_INFO()
                             .WithMetadata("row key", row_key)
                             .WithMetadata("column family", column_family));
  }

  return Status();
}

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google
