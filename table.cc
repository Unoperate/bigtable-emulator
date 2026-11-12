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

#include "table.h"
#include "google/cloud/internal/make_status.h"
#include "google/cloud/status.h"
#include "google/cloud/status_or.h"
#include "absl/strings/str_format.h"
#include "backend/in_memory/in_memory_backend.h"
#include "backend/persistent/persistent_backend.h"
#include "backend/table_operations.h"
#include "bigtable_limits.h"
#include "column_family.h"
#include "filter.h"
#include "google/protobuf/util/field_mask_util.h"
#include "range_set.h"
#include "row_streamer.h"
#include <google/bigtable/admin/v2/bigtable_table_admin.pb.h>
#include <google/bigtable/admin/v2/table.pb.h>
#include <google/bigtable/v2/bigtable.pb.h>
#include <google/bigtable/v2/data.pb.h>
#include <google/protobuf/field_mask.pb.h>
#include <grpcpp/support/sync_stream.h>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

namespace google {
namespace cloud {
namespace bigtable {
namespace emulator {

namespace btadmin = ::google::bigtable::admin::v2;

namespace {
StatusOr<StringRangeSet> CreateStringRangeSet(
    google::bigtable::v2::RowSet const& row_set) {
  StringRangeSet res;
  for (auto const& row_key : row_set.row_keys()) {
    if (row_key.size() > kMaxRowLen) {
      return InvalidArgumentError(
          "The row_key in row_set is longer than 4KiB",
          GCP_ERROR_INFO()
              .WithMetadata("row_key size",
                            absl::StrFormat("%zu", row_key.size()))
              .WithMetadata("row_set", row_set.DebugString()));
    }

    if (row_key.empty()) {
      return InvalidArgumentError(
          "`row_key` empty",
          GCP_ERROR_INFO().WithMetadata("row_set", row_set.DebugString()));
    }
    res.Sum(StringRangeSet::Range(row_key, false, row_key, false));
  }
  for (auto const& row_range : row_set.row_ranges()) {
    auto maybe_range = StringRangeSet::Range::FromRowRange(row_range);
    if (!maybe_range) {
      return maybe_range.status();
    }
    if (maybe_range->IsEmpty()) {
      continue;
    }
    res.Sum(*std::move(maybe_range));
  }
  return res;
}

/// Holds `mu` for a data operation: shared if the backend allows concurrent
/// data operations, exclusive otherwise.
class DataLock {
 public:
  DataLock(absl::Mutex& mu, TableOperations const& operations)
      : mu_(mu), shared_(operations.AllowsConcurrentDataOperations()) {
    if (shared_) {
      mu_.ReaderLock();
    } else {
      mu_.Lock();
    }
  }

  DataLock(DataLock const&) = delete;
  DataLock& operator=(DataLock const&) = delete;

  ~DataLock() {
    if (shared_) {
      mu_.ReaderUnlock();
    } else {
      mu_.Unlock();
    }
  }

 private:
  absl::Mutex& mu_;
  bool shared_;
};
}  // anonymous namespace

StatusOr<std::shared_ptr<Table>> Table::Create(
    google::bigtable::admin::v2::Table schema, bool should_persist,
    std::string const& data_root) {
  return Open(std::move(schema), should_persist, data_root,
              OpenMode::kCreateNew);
}

google::bigtable::admin::v2::Table Table::GetSchema() const {
  absl::ReaderMutexLock lock(&mu_);
  return schema_;
}

void Table::MarkForDeletion() {
  absl::WriterMutexLock lock(&mu_);
  utilities_->Cleanup();
}

Status Table::DoMutationsWithPossibleRollbackLocked(
    std::string const& row_key,
    google::protobuf::RepeatedPtrField<google::bigtable::v2::Mutation> const&
        mutations) {
  DataLock lock(mu_, *utilities_);
  return DoMutationsWithPossibleRollback(row_key, mutations);
}

Status Table::PrepareSchema() {
  if (schema_.granularity() ==
      btadmin::Table::TIMESTAMP_GRANULARITY_UNSPECIFIED) {
    schema_.set_granularity(btadmin::Table::MILLIS);
  }
  if (schema_.granularity() != btadmin::Table::MILLIS) {
    return InvalidArgumentError(
        "Unsupported timestamp granularity.",
        GCP_ERROR_INFO().WithMetadata("schema", schema_.DebugString()));
  }
  if (schema_.cluster_states_size() > 0) {
    return InvalidArgumentError(
        "`cluster_states` not empty.",
        GCP_ERROR_INFO().WithMetadata("schema", schema_.DebugString()));
  }
  if (schema_.has_restore_info()) {
    return InvalidArgumentError(
        "`restore_info` not empty.",
        GCP_ERROR_INFO().WithMetadata("schema", schema_.DebugString()));
  }
  if (schema_.has_change_stream_config()) {
    return UnimplementedError(
        "`change_stream_config` not empty.",
        GCP_ERROR_INFO().WithMetadata("schema", schema_.DebugString()));
  }
  if (schema_.has_automated_backup_policy()) {
    return UnimplementedError(
        "`automated_backup_policy` not empty.",
        GCP_ERROR_INFO().WithMetadata("schema", schema_.DebugString()));
  }
  return Status();
}

Status Table::SampleRowKeys(
    double pass_probability,
    grpc::ServerWriter<google::bigtable::v2::SampleRowKeysResponse>* writer)
    const {
  if (pass_probability <= 0.0) {
    return InvalidArgumentError(
        "The sampling probabality must be positive",
        GCP_ERROR_INFO().WithMetadata("provided sampling probability",
                                      absl::StrFormat("%f", pass_probability)));
  }

  auto sample_every =
      static_cast<std::uint64_t>(std::ceil(1.0 / pass_probability));

  /**
   * For Persistent Table, CreateCellStream will create new RocksDB Iterator.
   * However, each iterator can work on a different version of data,
   * so for simplicity let's just acquire the exclusive lock (on the
   * assumption that SampleRowKeys won't be invoked often).
   */
  absl::WriterMutexLock lock(&mu_);

  // First, stream all rows and cells and compute the offsets.
  auto all_rows_set = std::make_shared<StringRangeSet>(StringRangeSet::All());
  auto maybe_all_rows_stream =
      utilities_->CreateCellStream(all_rows_set, absl::nullopt);
  if (!maybe_all_rows_stream) {
    return maybe_all_rows_stream.status();
  }

  auto& stream = *maybe_all_rows_stream;

  absl::optional<std::string> first_row_key;
  // The first row read will be used as a constant estimate of row
  // sizes. If we are sampling 1/n rows, the value added to the offset
  // (which is to be regarded as the size of all the rows before the
  // sampled one) will be (n * row_size_estimate).
  //
  // That is every time a row is sampled, we do: offset += (n *
  // row_size_estimate).
  std::size_t row_size_estimate = 0;

  for (; stream; ++stream) {
    if (first_row_key.has_value() &&
        stream->row_key() != first_row_key.value()) {
      break;
    }

    first_row_key = stream->row_key();

    row_size_estimate += stream->row_key().size();
    row_size_estimate += stream->column_qualifier().size();
    row_size_estimate += stream->value().size();
    row_size_estimate += sizeof(stream->timestamp());
  }

  if (!first_row_key.has_value()) {
    // No rows in the table
    google::bigtable::v2::SampleRowKeysResponse resp;
    resp.set_row_key("");
    resp.set_offset_bytes(0);

    auto opts = grpc::WriteOptions();
    opts.set_last_message();

    writer->WriteLast(std::move(resp), opts);
    return Status();
  }

  std::int64_t offset_delta = sample_every * row_size_estimate;

  google::bigtable::v2::RowFilter sample_filter;
  sample_filter.set_row_sample_filter(pass_probability);

  auto maybe_stream = utilities_->CreateCellStream(all_rows_set, sample_filter);
  if (!maybe_stream) {
    return maybe_stream.status();
  }

  auto& sampled_stream = *maybe_stream;

  std::int64_t offset = 0;

  bool wrote_a_sample;

  for (; sampled_stream; sampled_stream.Next(NextMode::kRow)) {
    google::bigtable::v2::SampleRowKeysResponse resp;
    offset += offset_delta;
    resp.set_row_key(sampled_stream->row_key());
    resp.set_offset_bytes(offset);

    writer->Write(std::move(resp));

    wrote_a_sample = true;
  }

  // Cloud bigtable client tests expect that, if they populated the
  // table with at least one row, then at least one row sample is
  // returned.
  //
  // In such a case, return any string that represents the last key,
  // and an offset that is the estimated row size * the number of rows
  // in the largest column family. We can return any string because
  // the keys returned need not be in the table. See the proto
  // specification.
  if (!wrote_a_sample) {
    auto maybe_row_count_estimate = utilities_->GetRowCountEstimate();
    if (!maybe_row_count_estimate.ok()) {
      return maybe_row_count_estimate.status();
    }

    std::size_t row_count_estimate = maybe_row_count_estimate.value();

    std::int64_t this_offset = row_count_estimate * row_size_estimate;

    google::bigtable::v2::SampleRowKeysResponse resp;
    resp.set_row_key("last_key");
    resp.set_offset_bytes(this_offset);
    writer->Write(std::move(resp));

    offset += this_offset;
  }

  google::bigtable::v2::SampleRowKeysResponse resp;
  resp.set_row_key("");
  // Client test code expects offset_bytes to be strictly
  // increasing.
  resp.set_offset_bytes(offset + 1);
  auto opts = grpc::WriteOptions();
  opts.set_last_message();
  writer->WriteLast(std::move(resp), opts);

  return Status();
}

StatusOr<std::shared_ptr<Table>> Table::Open(
    google::bigtable::admin::v2::Table schema, bool should_persist,
    std::string const& data_root, OpenMode mode) {
  std::shared_ptr<Table> res(new Table);
  res->schema_ = std::move(schema);

  Status parse_result = res->PrepareSchema();
  if (!parse_result.ok()) return parse_result;

  StatusOr<std::unique_ptr<TableOperations>> maybe_utilities;
  if (!should_persist) {
    maybe_utilities = InMemoryTableOperations::Create(res->schema_);
  } else {
    if (mode == OpenMode::kCreateNew) {
      maybe_utilities =
          PersistentTableOperations::CreateNew(data_root, res->schema_);
    } else {
      maybe_utilities =
          PersistentTableOperations::OpenExisting(data_root, res->schema_);
    }
  }

  if (!maybe_utilities.ok()) return maybe_utilities.status();
  res->utilities_ = *std::move(maybe_utilities);
  // On Table::Load, PrepareSchema ran on a placeholder; OpenExisting then
  // might have replaced schema_ with the persisted schema which was not
  // validated.
  if (res->schema_.granularity() != btadmin::Table::MILLIS) {
    return InvalidArgumentError(
        "Unsupported timestamp granularity.",
        GCP_ERROR_INFO().WithMetadata("schema", res->schema_.DebugString()));
  }
  return res;
}

StatusOr<btadmin::Table> Table::ModifyColumnFamilies(
    btadmin::ModifyColumnFamiliesRequest const& request) {
  absl::WriterMutexLock lock(&mu_);

  auto maybe_new_schema = utilities_->ModifyColumnFamilies(request, schema_);
  if (!maybe_new_schema) {
    return maybe_new_schema.status();
  }
  schema_ = *std::move(maybe_new_schema);
  return schema_;
}

Status Table::Update(google::bigtable::admin::v2::Table const& new_schema,
                     google::protobuf::FieldMask const& to_update) {
  using google::protobuf::util::FieldMaskUtil;

  google::protobuf::FieldMask allowed_mask;
  FieldMaskUtil::FromString(
      "change_stream_config,"
      "change_stream_config.retention_period,"
      "deletion_protection",
      &allowed_mask);
  if (!FieldMaskUtil::IsValidFieldMask<google::bigtable::admin::v2::Table>(
          to_update)) {
    return InvalidArgumentError(
        "Update mask is invalid.",
        GCP_ERROR_INFO().WithMetadata("mask", to_update.DebugString()));
  }

  google::protobuf::FieldMask disallowed_mask;
  FieldMaskUtil::Subtract<google::bigtable::admin::v2::Table>(
      to_update, allowed_mask, &disallowed_mask);
  if (disallowed_mask.paths_size() > 0) {
    return UnimplementedError(
        "Update mask contains disallowed fields.",
        GCP_ERROR_INFO().WithMetadata("mask", disallowed_mask.DebugString()));
  }

  absl::WriterMutexLock lock(&mu_);
  FieldMaskUtil::MergeMessageTo(new_schema, to_update,
                                FieldMaskUtil::MergeOptions(), &schema_);
  auto s = utilities_->PersistSchema(schema_);
  if (!s.ok()) return s;

  return Status();
}

Status Table::MutateRow(google::bigtable::v2::MutateRowRequest const& request) {
  DataLock lock(mu_, *utilities_);

  return DoMutationsWithPossibleRollback(request.row_key(),
                                         request.mutations());
}

StatusOr<std::shared_ptr<Table>> Table::Load(std::string const& table_name,
                                             std::string const& data_root) {
  google::bigtable::admin::v2::Table placeholder;
  placeholder.set_name(table_name);
  return Open(std::move(placeholder), true, data_root, OpenMode::kOpenExisting);
}

Status Table::DoMutationsWithPossibleRollback(
    std::string const& row_key,
    google::protobuf::RepeatedPtrField<google::bigtable::v2::Mutation> const&
        mutations) {
  if (row_key.size() > kMaxRowLen) {
    return InvalidArgumentError(
        "The row_key is longer than 4KiB",
        GCP_ERROR_INFO().WithMetadata("row_key size",
                                      absl::StrFormat("%zu", row_key.size())));
  }

  std::unique_ptr<RowTransaction> row_transaction =
      utilities_->NewRowTransaction(row_key);

  for (auto const& mutation : mutations) {
    if (mutation.has_set_cell()) {
      auto const& set_cell = mutation.set_cell();

      absl::optional<std::chrono::microseconds> timestamp_override =
          absl::nullopt;

      if (set_cell.timestamp_micros() < -1) {
        return InvalidArgumentError(
            "Timestamp micros cannot be < -1.",
            GCP_ERROR_INFO().WithMetadata("mutation", mutation.DebugString()));
      }

      if (set_cell.timestamp_micros() != -1 &&
          set_cell.timestamp_micros() % 1000 != 0) {
        return InvalidArgumentError(
            "Timestamp micros must be a multiple of 1000 (millisecond "
            "granularity).",
            GCP_ERROR_INFO().WithMetadata("mutation", mutation.DebugString()));
      }

      if (set_cell.timestamp_micros() == -1) {
        timestamp_override.emplace(NowTruncatedToMillis());
      }
      auto status = row_transaction->SetCell(set_cell, timestamp_override);
      if (!status.ok()) {
        return status;
      }
    } else if (mutation.has_add_to_cell()) {
      auto const& add_to_cell = mutation.add_to_cell();

      absl::optional<std::chrono::microseconds> timestamp_override =
          absl::nullopt;

      std::chrono::microseconds timestamp = std::chrono::microseconds::zero();

      if (add_to_cell.has_timestamp() &&
          add_to_cell.timestamp().has_raw_timestamp_micros()) {
        if (add_to_cell.timestamp().raw_timestamp_micros() > 0 &&
            add_to_cell.timestamp().raw_timestamp_micros() % 1000 != 0) {
          return InvalidArgumentError(
              "Timestamp micros must be a multiple of 1000 (millisecond "
              "granularity).",
              GCP_ERROR_INFO().WithMetadata("mutation",
                                            mutation.DebugString()));
        }
        timestamp = std::chrono::microseconds(
            add_to_cell.timestamp().raw_timestamp_micros());
      }

      // If no valid timestamp is provided, override with the system time.
      if (timestamp <= std::chrono::microseconds::zero()) {
        timestamp = NowTruncatedToMillis();
        timestamp_override.emplace(std::move(timestamp));
      }

      auto status = row_transaction->AddToCell(add_to_cell, timestamp_override);
      if (!status.ok()) {
        return status;
      }
    } else if (mutation.has_merge_to_cell()) {
      return UnimplementedError(
          "Unsupported mutation type.",
          GCP_ERROR_INFO().WithMetadata("mutation", mutation.DebugString()));
    } else if (mutation.has_delete_from_column()) {
      auto const& delete_from_column = mutation.delete_from_column();
      auto const& time_range = delete_from_column.time_range();
      if (time_range.start_timestamp_micros() % 1000 != 0 ||
          time_range.end_timestamp_micros() % 1000 != 0) {
        return InvalidArgumentError(
            "Timestamp micros must be a multiple of 1000 (millisecond "
            "granularity).",
            GCP_ERROR_INFO().WithMetadata("mutation", mutation.DebugString()));
      }
      auto status = row_transaction->DeleteFromColumn(delete_from_column);
      if (!status.ok()) {
        return status;
      }
    } else if (mutation.has_delete_from_family()) {
      auto const& delete_from_family = mutation.delete_from_family();
      auto status = row_transaction->DeleteFromFamily(delete_from_family);
      if (!status.ok()) {
        return status;
      }
    } else if (mutation.has_delete_from_row()) {
      auto status = row_transaction->DeleteFromRow();
      if (!status.ok()) {
        return status;
      }
    } else {
      return UnimplementedError(
          "Unsupported mutation type.",
          GCP_ERROR_INFO().WithMetadata("mutation", mutation.DebugString()));
    }
  }

  // If we get here, all mutations on the row have succeeded. We can
  // commit and return which will prevent the destructor from undoing
  // the transaction.
  return row_transaction->commit();
}

StatusOr<google::bigtable::v2::CheckAndMutateRowResponse>
Table::CheckAndMutateRow(
    google::bigtable::v2::CheckAndMutateRowRequest const& request) {
  DataLock lock(mu_, *utilities_);

  auto const& row_key = request.row_key();

  if (row_key.size() > kMaxRowLen) {
    return InvalidArgumentError(
        "The row_key is longer than 4KiB",
        GCP_ERROR_INFO()
            .WithMetadata("row_key size",
                          absl::StrFormat("%zu", row_key.size()))
            .WithMetadata("CheckAndMutateRequest", request.DebugString()));
  }

  if (row_key.empty()) {
    return InvalidArgumentError(
        "row key required",
        GCP_ERROR_INFO().WithMetadata("CheckAndMutateRowRequest",
                                      request.DebugString()));
  }

  if (request.true_mutations_size() == 0 &&
      request.false_mutations_size() == 0) {
    return InvalidArgumentError(
        "both true mutations and false mutations are empty",
        GCP_ERROR_INFO().WithMetadata("CheckAndMutateRowRequest",
                                      request.DebugString()));
  }

  auto range_set = std::make_shared<StringRangeSet>();
  range_set->Sum(StringRangeSet::Range(row_key, false, row_key, false));

  StatusOr<CellStream> maybe_stream;
  if (request.has_predicate_filter()) {
    maybe_stream = utilities_->CreateCellStream(
        range_set, std::move(request.predicate_filter()));
  } else {
    maybe_stream = utilities_->CreateCellStream(range_set, absl::nullopt);
  }

  if (!maybe_stream) {
    return maybe_stream.status();
  }

  bool a_cell_is_found = false;

  CellStream& stream = *maybe_stream;
  if (stream) {  // At least one cell/value found when filter is applied
    a_cell_is_found = true;
  }

  Status status;
  if (a_cell_is_found) {
    status = DoMutationsWithPossibleRollback(request.row_key(),
                                             request.true_mutations());
  } else {
    status = DoMutationsWithPossibleRollback(request.row_key(),
                                             request.false_mutations());
  }

  if (!status.ok()) {
    return status;
  }

  google::bigtable::v2::CheckAndMutateRowResponse success_response;
  success_response.set_predicate_matched(a_cell_is_found);

  return success_response;
}

Status Table::ReadRows(google::bigtable::v2::ReadRowsRequest const& request,
                       RowStreamer& row_streamer) const {
  std::shared_ptr<StringRangeSet> row_set;
  // We need to check that, not only do we have rows, but that it is
  // not empty (i.e. at least one of row_range or rows is specified).
  if (request.has_rows() && (request.rows().row_ranges_size() > 0 ||
                             request.rows().row_keys_size() > 0)) {
    auto maybe_row_set = CreateStringRangeSet(request.rows());
    if (!maybe_row_set) {
      return maybe_row_set.status();
    }

    row_set = std::make_shared<StringRangeSet>(*std::move(maybe_row_set));
  } else {
    row_set = std::make_shared<StringRangeSet>(StringRangeSet::All());
  }
  DataLock lock(mu_, *utilities_);
  StatusOr<CellStream> maybe_stream;
  if (request.has_filter()) {
    maybe_stream = utilities_->CreateCellStream(row_set, request.filter());
  } else {
    maybe_stream = utilities_->CreateCellStream(row_set, absl::nullopt);
  }

  if (!maybe_stream) {
    return maybe_stream.status();
  }

  std::int64_t rows_count = 0;
  absl::optional<std::string> current_row_key;
  CellStream& stream = *maybe_stream;
  for (; stream; ++stream) {
    if (request.rows_limit() > 0) {
      if (!current_row_key.has_value() ||
          stream->row_key() != current_row_key.value()) {
        rows_count++;
        current_row_key = stream->row_key();
      }

      if (rows_count > request.rows_limit()) {
        break;
      }
    }

    if (!row_streamer.Stream(*stream)) {
      return AbortedError("Stream closed by the client.", GCP_ERROR_INFO());
    }
  }

  if (!row_streamer.Flush(true)) {
    return AbortedError("Stream closed by the client.", GCP_ERROR_INFO());
  }
  return Status();
}

bool Table::IsDeleteProtected() const {
  absl::ReaderMutexLock lock(&mu_);
  return schema_.deletion_protection();
}

Status Table::DropRowRange(
    ::google::bigtable::admin::v2::DropRowRangeRequest const& request) {
  absl::WriterMutexLock lock(&mu_);

  if (!request.has_row_key_prefix() &&
      !request.has_delete_all_data_from_table()) {
    return InvalidArgumentError(
        "Neither row prefix nor deleted all data from table is set",
        GCP_ERROR_INFO().WithMetadata("DropRowRange request",
                                      request.DebugString()));
  }

  if (request.has_delete_all_data_from_table()) {
    Status status = utilities_->RemoveAllDataFromColumnFamilies();
    if (!status.ok()) {
      return status;
    }
    return Status();
  }

  auto const& row_key_prefix = request.row_key_prefix();
  if (request.row_key_prefix().size() > kMaxRowLen) {
    return InvalidArgumentError(
        "The row_key_prefix is longer than 4KiB",
        GCP_ERROR_INFO().WithMetadata(
            "row_key_prefix size",
            absl::StrFormat("%zu", request.row_key_prefix().size())));
  }
  if (row_key_prefix.empty()) {
    return InvalidArgumentError(
        "Row prefix provided is empty.",
        GCP_ERROR_INFO().WithMetadata("DropRowRange request",
                                      request.DebugString()));
  }

  Status status = utilities_->DropRowRange(row_key_prefix);
  if (!status.ok()) {
    return status;
  }
  return Status();
}

StatusOr<::google::bigtable::v2::ReadModifyWriteRowResponse>
Table::ReadModifyWriteRow(
    google::bigtable::v2::ReadModifyWriteRowRequest const& request) {
  if (request.row_key().size() > kMaxRowLen) {
    return InvalidArgumentError(
        "The row_key is longer than 4KiB",
        GCP_ERROR_INFO().WithMetadata(
            "row_key size", absl::StrFormat("%zu", request.row_key().size())));
  }

  DataLock lock(mu_, *utilities_);

  std::unique_ptr<RowTransaction> row_transaction =
      utilities_->NewRowTransaction(request.row_key());

  auto maybe_response = row_transaction->ReadModifyWriteRow(request);
  if (!maybe_response) {
    return maybe_response.status();
  }

  row_transaction->commit();

  return std::move(maybe_response.value());
}

}  // namespace emulator
}  // namespace bigtable
}  // namespace cloud
}  // namespace google
