# Copyright 2024 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

bigtable_emulator_common_hdrs = [
    "backend/backend.h",
    "backend/in_memory/in_memory_backend.h",
    "backend/in_memory/in_memory_column_family.h",
    "backend/persistent/key_coder.h",
    "backend/persistent/persistent_backend.h",
    "backend/persistent/persistent_column_family.h",
    "backend/persistent/redolog.h",
    "backend/table_operations.h",
    "bigtable_limits.h",
    "cell_view.h",
    "column_family.h",
    "filter.h",
    "filtered_map.h",
    "filtered_table_stream.h",
    "range_set.h",
    "registry.h",
    "row_streamer.h",
    "server.h",
    "table.h",
    "test_util.h",
    "to_grpc_status.h",
]

bigtable_emulator_common_srcs = [
    "backend/backend.cc",
    "backend/in_memory/in_memory_backend.cc",
    "backend/in_memory/in_memory_column_family.cc",
    "backend/persistent/key_coder.cc",
    "backend/persistent/persistent_backend.cc",
    "backend/persistent/persistent_column_family.cc",
    "backend/persistent/redolog.cc",
    "backend/table_operations.cc",
    "column_family.cc",
    "filter.cc",
    "filtered_table_stream.cc",
    "range_set.cc",
    "registry.cc",
    "row_streamer.cc",
    "server.cc",
    "table.cc",
    "test_util.cc",
    "to_grpc_status.cc",
]
