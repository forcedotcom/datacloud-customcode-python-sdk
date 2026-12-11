from __future__ import annotations

import filecmp
import os
import tempfile

import pytest

from datacustomcode.constants import FEATURE_TEMPLATE_MAPPING
from datacustomcode.template import (
    copy_function_template,
    copy_script_template,
    function_template_dir,
    script_template_dir,
)

# Module each feature's request/response types live in
FEATURE_TYPES_MODULE = {
    "SearchIndexChunking": "feature_types.chunking",
    "AgentforceScorer": "feature_types.agentforce_scorer",
}


class TestTemplate:
    @pytest.fixture
    def temp_dir(self):
        """Create a temporary directory for testing."""
        with tempfile.TemporaryDirectory() as temp_dir:
            yield temp_dir

    def test_template_dir_exists(self):
        """Test that the template directory exists."""
        assert os.path.isdir(script_template_dir)
        # Verify there are actual files in the template dir
        assert len(os.listdir(script_template_dir)) > 0

    def test_copy_template_basic(self, temp_dir):
        """Test basic functionality of copy_template."""
        # Call the function to copy templates to temporary directory
        copy_script_template(temp_dir)

        # Get the list of files in both directories
        template_items = os.listdir(script_template_dir)
        copied_items = os.listdir(temp_dir)

        # Verify all template items were copied
        for item in template_items:
            assert item in copied_items

            # Check if the copied item matches the original
            source_path = os.path.join(script_template_dir, item)
            dest_path = os.path.join(temp_dir, item)

            if os.path.isdir(source_path):
                # For directories, check they exist and have the same structure
                assert os.path.isdir(dest_path)

                # Compare directory contents
                source_files = sorted(
                    [
                        f
                        for f in os.listdir(source_path)
                        if os.path.isfile(os.path.join(source_path, f))
                    ]
                )
                dest_files = sorted(
                    [
                        f
                        for f in os.listdir(dest_path)
                        if os.path.isfile(os.path.join(dest_path, f))
                    ]
                )
                assert source_files == dest_files

                # Compare file contents for all files in the directory
                for file in source_files:
                    source_file = os.path.join(source_path, file)
                    dest_file = os.path.join(dest_path, file)
                    assert filecmp.cmp(
                        source_file, dest_file
                    ), f"File content differs: {file}"
            else:
                # For files, check content matches
                assert os.path.isfile(dest_path)
                assert filecmp.cmp(
                    source_path, dest_path
                ), f"File content differs: {item}"

    def test_copy_template_creates_nonexistent_dir(self, temp_dir):
        """Test copy_template creates directories that don't exist."""
        nonexistent_dir = os.path.join(temp_dir, "new_dir")

        # Verify directory doesn't exist yet
        assert not os.path.exists(nonexistent_dir)

        # Copy templates
        copy_script_template(nonexistent_dir)

        # Verify directory was created
        assert os.path.isdir(nonexistent_dir)

        # Verify contents match the template directory
        template_items = set(os.listdir(script_template_dir))
        copied_items = set(os.listdir(nonexistent_dir))
        assert template_items == copied_items

    def test_copy_template_with_existing_content(self, temp_dir):
        """Test copy_template preserves existing content."""
        # Create a test file in the target directory
        test_file = os.path.join(temp_dir, "existing_file.txt")
        with open(test_file, "w") as f:
            f.write("This is an existing file")

        # Copy templates
        copy_script_template(temp_dir)

        # Verify the existing file is still there
        assert os.path.exists(test_file)

        # Read the content to verify it wasn't changed
        with open(test_file, "r") as f:
            content = f.read()
        assert content == "This is an existing file"

        # Verify all template items were also copied
        template_items = os.listdir(script_template_dir)
        for item in template_items:
            assert os.path.exists(os.path.join(temp_dir, item))

    # --- streaming=True behavior ---

    def test_copy_template_streaming_writes_config_yaml(self, temp_dir):
        """Design: streaming init drops a config.yaml at the project root
        that wires LocalDeltasReader + LocalDeltasWriter, so
        `datacustomcode run` picks the streaming reader/writer via
        run.py's auto-discovery.
        """
        copy_script_template(temp_dir, streaming=True)

        config_yaml = os.path.join(temp_dir, "config.yaml")
        assert os.path.isfile(config_yaml)
        content = open(config_yaml).read()
        assert "LocalDeltasReader" in content
        assert "LocalDeltasWriter" in content

    def test_copy_template_default_batch_omits_streaming_config(self, temp_dir):
        """Design: batch init MUST NOT write config.yaml — batch projects
        keep using the SDK-shipped default (QueryAPIDataCloudReader +
        PrintDataCloudWriter). Regression guard: dropping a project-local
        config.yaml would silently override the batch profile.
        """
        copy_script_template(temp_dir)
        assert not os.path.exists(os.path.join(temp_dir, "config.yaml"))


def _project_files(root):
    """Relative paths of every file in a scaffolded project."""
    return {
        os.path.relpath(os.path.join(dirpath, name), root)
        for dirpath, dirnames, filenames in os.walk(root)
        if "__pycache__" not in dirpath
        for name in filenames
    }


class TestFunctionTemplate:
    def test_base_template_has_no_feature_files(self):
        """Feature-specific files (payload, examples) live in the feature dir.

        Everything outside a feature dir is copied into every function
        project, so it must not belong to any one feature.
        """
        base_entries = set(os.listdir(function_template_dir)) - set(
            FEATURE_TEMPLATE_MAPPING.values()
        )
        assert "payload" not in base_entries
        assert "example" not in base_entries

    def test_every_feature_has_a_types_module(self):
        assert set(FEATURE_TYPES_MODULE) == set(FEATURE_TEMPLATE_MAPPING)

    @pytest.mark.parametrize("feature", sorted(FEATURE_TEMPLATE_MAPPING))
    def test_project_has_no_other_feature_files(self, tmp_path, feature):
        copy_function_template(str(tmp_path), feature)
        files = _project_files(tmp_path)

        assert os.path.join("payload", "entrypoint.py") in files
        assert os.path.join("payload", "tests", "test.json") in files
        # No other feature's template dir is copied in
        for template in FEATURE_TEMPLATE_MAPPING.values():
            assert not (tmp_path / template).exists()
        # No file references another feature's types
        other_modules = [
            module for name, module in FEATURE_TYPES_MODULE.items() if name != feature
        ]
        for relpath in files:
            content = (tmp_path / relpath).read_text(errors="ignore")
            for module in other_modules:
                assert module not in content, f"{relpath} references {module}"

    def test_scorer_project_files(self, tmp_path):
        copy_function_template(str(tmp_path), "AgentforceScorer")
        files = _project_files(tmp_path)

        assert not (tmp_path / "example").exists()
        assert not (tmp_path / "payload" / "utility.py").exists()
        assert {f for f in files if f.startswith("payload" + os.sep)} == {
            os.path.join("payload", "config.json"),
            os.path.join("payload", "entrypoint.py"),
            os.path.join("payload", "tests", "test.json"),
        }

    def test_chunking_project_keeps_its_files(self, tmp_path):
        """Moving chunking files into the chunking dir doesn't change its output."""
        copy_function_template(str(tmp_path), "SearchIndexChunking")

        assert (tmp_path / "payload" / "utility.py").is_file()
        for example in (
            "chunking_with_external_callout",
            "chunking_with_llm",
            "chunking_with_prediction",
        ):
            assert (tmp_path / "example" / example / "entrypoint.py").is_file()
            assert (tmp_path / "example" / example / "tests" / "test.json").is_file()
