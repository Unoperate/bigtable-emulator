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

bigtable_emulator_unit_tests = [
    "backend/in_memory/in_memory_column_family_test.cc",
    "backend/persistent/key_coder_test.cc",
    "backend/persistent/persistent_filter_test.cc",
    "backend/persistent/persistent_modify_column_families_test.cc",
    "backend/persistent/persistent_transaction_concurrency_test.cc",
    "conditional_mutations_test.cc",
    "drop_row_range_test.cc",
    "filter_test.cc",
    "filtered_map_test.cc",
    "mutations_test.cc",
    "range_set_test.cc",
    "recovery_test.cc",
    "server_test.cc",
    "table_test.cc",
]
