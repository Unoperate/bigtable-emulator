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

#include "registry.h"
#include "google/cloud/internal/make_status.h"
#include "google/cloud/status.h"
#include "google/cloud/status_or.h"
#include "absl/strings/match.h"
#include "table.h"
#include <google/bigtable/admin/v2/table.pb.h>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {
namespace {

namespace btadmin = google::bigtable::admin::v2;

/**
 * Obtain a limited view of a `Table`'s schema, by applying a `TableView`.
 *
 * @param table_name table name in the form of
 *     `/projects/{}/instances/{}/tables/{}` to be returned in the
 * @param table the table in question
 * @param view the view to apply
 * @param default_view the view to fall back to in case `view` is set to
 *     `btadmin::Table::VIEW_UNSPECIFIED`. `default_view` should not be set to
 *     `btadmin::Table::VIEW_UNSPECIFIED`.
 * @return the trimmed schema or error
 */
StatusOr<btadmin::Table> ApplyView(std::string const& table_name,
                                   Table const& table, btadmin::Table_View view,
                                   btadmin::Table_View default_view) {
  if (view == btadmin::Table::VIEW_UNSPECIFIED) {
    view = default_view;
  }
  switch (view) {
    case btadmin::Table::VIEW_UNSPECIFIED:
      return google::cloud::internal::InternalError(
          "VIEW_UNSPECIFIED cannot be the default view");
    case btadmin::Table::NAME_ONLY: {
      btadmin::Table res;
      res.set_name(table_name);
      return res;
    }
    case btadmin::Table::SCHEMA_VIEW: {
      btadmin::Table res;
      res.set_name(table_name);
      auto before_view = table.GetSchema();
      *res.mutable_column_families() =
          std::move(*before_view.mutable_column_families());
      res.set_granularity(before_view.granularity());
      return res;
    }
    case btadmin::Table::REPLICATION_VIEW:
    case btadmin::Table::ENCRYPTION_VIEW: {
      btadmin::Table res;
      res.set_name(table_name);
      auto before_view = table.GetSchema();
      *res.mutable_cluster_states() =
          std::move(*before_view.mutable_cluster_states());
      return res;
    }
    case btadmin::Table::FULL:
      return table.GetSchema();
    default:
      return google::cloud::internal::UnimplementedError(
          "Unsupported view.",
          GCP_ERROR_INFO().WithMetadata("view", Table_View_Name(view)));
  }
}

}  // anonymous namespace

StatusOr<std::shared_ptr<Registry>> Registry::Create(
    std::unique_ptr<Backend> backend) {
  auto maybe_restored = backend->Restore();
  if (!maybe_restored) {
    return maybe_restored.status();
  }

  std::shared_ptr<Registry> registry(new Registry(std::move(backend)));
  for (auto& restored : *maybe_restored) {
    auto name = restored.name;
    registry->table_by_name_.emplace(
        std::move(name),
        std::make_shared<Table>(std::move(restored.name),
                                std::move(restored.schema),
                                std::move(restored.operations)));
  }
  return registry;
}

StatusOr<btadmin::Table> Registry::CreateTable(std::string const& table_name,
                                               btadmin::Table schema) {
  schema.set_name(table_name);
  std::cout << "Creating table " << table_name << std::endl;
  auto status = PrepareTableSchema(schema);
  if (!status.ok()) {
    return status;
  }
  auto maybe_operations = backend_->CreateTable(schema);
  if (!maybe_operations) {
    return maybe_operations.status();
  }
  auto table = std::make_shared<Table>(table_name, std::move(schema),
                                       *std::move(maybe_operations));
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!table_by_name_.emplace(table_name, table).second) {
      return google::cloud::internal::AlreadyExistsError(
          "Table already exists.",
          GCP_ERROR_INFO().WithMetadata("table_name", table_name));
    }
  }
  return table->GetSchema();
}

StatusOr<std::vector<btadmin::Table>> Registry::ListTables(
    std::string const& instance_name, btadmin::Table_View view) const {
  std::map<std::string, std::shared_ptr<Table>> table_by_name_copy;
  {
    std::lock_guard<std::mutex> lock(mu_);
    table_by_name_copy = table_by_name_;
  }
  std::vector<btadmin::Table> res;
  std::string const prefix = instance_name + "/tables/";
  std::cout << "Listing tables with prefix " << prefix << std::endl;
  for (auto name_and_table_it = table_by_name_copy.upper_bound(prefix);
       name_and_table_it != table_by_name_copy.end() &&
       absl::StartsWith(name_and_table_it->first, prefix);
       ++name_and_table_it) {
    auto maybe_view =
        ApplyView(name_and_table_it->first, *name_and_table_it->second, view,
                  btadmin::Table::NAME_ONLY);
    if (!maybe_view) {
      return maybe_view.status();
    }
    res.emplace_back(*maybe_view);
  }
  return res;
}

StatusOr<btadmin::Table> Registry::GetTable(std::string const& table_name,
                                            btadmin::Table_View view) const {
  std::shared_ptr<Table> found_table;
  {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = table_by_name_.find(table_name);
    if (it == table_by_name_.end()) {
      return NotFoundError("No such table.", GCP_ERROR_INFO().WithMetadata(
                                                 "table_name", table_name));
    }
    found_table = it->second;
  }
  return ApplyView(table_name, *found_table, view, btadmin::Table::SCHEMA_VIEW);
}

Status Registry::DeleteTable(std::string const& table_name) {
  {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = table_by_name_.find(table_name);
    if (it == table_by_name_.end()) {
      return NotFoundError("No such table.", GCP_ERROR_INFO().WithMetadata(
                                                 "table_name", table_name));
    }
    if (it->second->IsDeleteProtected()) {
      return FailedPreconditionError(
          "The table has deletion protection.",
          GCP_ERROR_INFO().WithMetadata("table_name", table_name));
    }
    table_by_name_.erase(it);
  }
  return Status();
}

bool Registry::HasTable(std::string const& table_name) const {
  std::lock_guard<std::mutex> lock(mu_);
  return table_by_name_.find(table_name) != table_by_name_.end();
}

StatusOr<std::shared_ptr<Table>> Registry::FindTable(
    std::string const& table_name) {
  {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = table_by_name_.find(table_name);
    if (it == table_by_name_.end()) {
      return NotFoundError("No such table.", GCP_ERROR_INFO().WithMetadata(
                                                 "table_name", table_name));
    }
    return it->second;
  }
}

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google
