# Copyright (c) 2025, Salesforce, Inc.
# SPDX-License-Identifier: Apache-2
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Constants used throughout the datacustomcode package."""

# File and directory names
ENTRYPOINT_FILE = "entrypoint.py"
CONFIG_FILE = "config.json"
PAYLOAD_DIR = "payload"
TESTS_DIR = "tests"
TEST_FILE = "test.json"
REQUIREMENTS_FILE = "requirements.txt"

# Default values
DEFAULT_PROFILE = "default"
DEFAULT_NETWORK = "default"
DEFAULT_CPU_SIZE = "CPU_2XL"

# Feature to template folder mapping
FEATURE_TEMPLATE_MAPPING = {
    "SearchIndexChunking": "chunking",
    "KnowledgeHarmonizationPostProcessing": "knowledge_harmonization_post_processing",
    "AgentforceScorer": "agentforce_scorer",
}

# Default function feature
FUNCTION_USE_IN_FEATURE_DEFAULT = "SearchIndexChunking"

# Feature name to Connect API name mapping (legacy functionInvokeOptions field)
USE_IN_FEATURE_MAPPING_FOR_CONNECT_API = {
    "SearchIndexChunking": "UnstructuredChunking",
}

# Function features sent via invokeOptions (v67.0) instead of the legacy
# functionInvokeOptions field
FUNCTION_INVOKE_OPTIONS_FEATURES = [
    "KnowledgeHarmonizationPostProcessing",
    "AgentforceScorer",
]

# Script (data transform) invoke options
SCRIPT_USE_IN_FEATURE_BATCH = "BatchTransform"
SCRIPT_USE_IN_FEATURE_STREAMING = "StreamingTransform"
SCRIPT_USE_IN_FEATURE_OPTIONS = [
    SCRIPT_USE_IN_FEATURE_BATCH,
    SCRIPT_USE_IN_FEATURE_STREAMING,
]

# (request type name, response type name) pair to feature name
REQUEST_TYPE_TO_FEATURE = {
    ("SearchIndexChunkingV1Request", "SearchIndexChunkingV1Response"): (
        "SearchIndexChunking"
    ),
    (
        "KnowledgeHarmonizationPostProcessingV1Request",
        "KnowledgeHarmonizationPostProcessingV1Response",
    ): "KnowledgeHarmonizationPostProcessing",
    ("AgentforceScorerV1Request", "AgentforceScorerV1Response"): "AgentforceScorer",
}
