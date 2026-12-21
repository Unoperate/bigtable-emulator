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

#include "registry.h"
#include "google/cloud/status.h"
#include "google/cloud/testing_util/status_matchers.h"
#include "absl/synchronization/notification.h"
#include "backend.h"
#include "in_memory/in_memory_backend.h"
#include <google/bigtable/admin/v2/bigtable_table_admin.pb.h>
#include <google/bigtable/admin/v2/table.pb.h>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {
namespace {

using ::google::cloud::testing_util::StatusIs;

constexpr char const* kInstanceName = "projects/p/instances/i";
constexpr char const* kTableName = "projects/p/instances/i/tables/t";

/// Forwards to the in-memory backend, but CreateTable() announces that it has
/// started and then waits to be released.
class PausingBackend : public Backend {
 public:
  PausingBackend(std::unique_ptr<Backend> backend, absl::Notification& entered,
                 absl::Notification& release)
      : backend_(std::move(backend)), entered_(entered), release_(release) {}

  StatusOr<std::vector<RestoredTable>> Restore() override {
    return backend_->Restore();
  }
  StatusOr<std::unique_ptr<TableOperations>> CreateTable(
      google::bigtable::admin::v2::Table const& schema) override {
    entered_.Notify();
    release_.WaitForNotification();
    return backend_->CreateTable(schema);
  }
  void DestroyTable(std::unique_ptr<TableOperations> operations) override {
    backend_->DestroyTable(std::move(operations));
  }
  void StopBackgroundWork() override { backend_->StopBackgroundWork(); }
  Status Shutdown() override { return backend_->Shutdown(); }

 private:
  std::unique_ptr<Backend> backend_;
  absl::Notification& entered_;
  absl::Notification& release_;
};

class UncommittedCreateBackend : public Backend {
 public:
  StatusOr<std::vector<RestoredTable>> Restore() override {
    return std::vector<RestoredTable>();
  }
  StatusOr<std::unique_ptr<TableOperations>> CreateTable(
      google::bigtable::admin::v2::Table const&) override {
    return UnavailableError("commit failed", GCP_ERROR_INFO());
  }
  void DestroyTable(std::unique_ptr<TableOperations>) override {}
  void StopBackgroundWork() override {}
  Status Shutdown() override { return Status(); }
};

TEST(RegistryCreationTest, FindTableBeingCreatedReturnsFailedPrecondition) {
  absl::Notification entered;
  absl::Notification release;
  auto registry = Registry::Create(std::make_unique<PausingBackend>(
      std::make_unique<InMemoryBackend>(), entered, release));
  ASSERT_STATUS_OK(registry);

  Status create_status;
  std::thread create([&] {
    create_status =
        (*registry)
            ->CreateTable(kTableName, google::bigtable::admin::v2::Table())
            .status();
  });
  entered.WaitForNotification();

  EXPECT_THAT((*registry)->FindTable(kTableName).status(),
              StatusIs(StatusCode::kFailedPrecondition));

  release.Notify();
  create.join();
  EXPECT_STATUS_OK(create_status);
  EXPECT_STATUS_OK((*registry)->FindTable(kTableName).status());
}

TEST(RegistryCreationTest, CreateTableWithFailedCommitReservesName) {
  auto registry =
      Registry::Create(std::make_unique<UncommittedCreateBackend>());
  ASSERT_STATUS_OK(registry);
  google::bigtable::admin::v2::Table schema;

  EXPECT_THAT((*registry)->CreateTable(kTableName, schema).status(),
              StatusIs(StatusCode::kUnavailable));
  EXPECT_THAT(
      (*registry)
          ->GetTable(kTableName, google::bigtable::admin::v2::Table::NAME_ONLY)
          .status(),
      StatusIs(StatusCode::kFailedPrecondition));
  EXPECT_THAT((*registry)->CheckTableExists(kTableName),
              StatusIs(StatusCode::kFailedPrecondition));
  EXPECT_THAT((*registry)->CreateTable(kTableName, schema).status(),
              StatusIs(StatusCode::kAlreadyExists));
}

TEST(RegistryCreationTest, ListTablesExcludesTableWithFailedCommit) {
  auto registry =
      Registry::Create(std::make_unique<UncommittedCreateBackend>());
  ASSERT_STATUS_OK(registry);
  EXPECT_THAT(
      (*registry)
          ->CreateTable(kTableName, google::bigtable::admin::v2::Table())
          .status(),
      StatusIs(StatusCode::kUnavailable));

  auto tables = (*registry)->ListTables(
      kInstanceName, google::bigtable::admin::v2::Table::NAME_ONLY);
  ASSERT_STATUS_OK(tables);
  EXPECT_TRUE(tables->empty());
}

}  // namespace
}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google
