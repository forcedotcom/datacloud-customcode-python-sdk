import json
import os
from unittest.mock import mock_open, patch

from click.testing import CliRunner

from datacustomcode.cli import deploy, init
from datacustomcode.deploy import AccessTokenResponse
from datacustomcode.scan import write_sdk_config


class TestInit:
    @patch("datacustomcode.template.copy_script_template")
    @patch("datacustomcode.scan.update_config")
    @patch("datacustomcode.scan.dc_config_json_from_file")
    @patch("datacustomcode.scan.write_sdk_config")
    @patch("builtins.open", new_callable=mock_open)
    def test_init_command(
        self, mock_file, mock_write_sdk, mock_scan, mock_update, mock_copy
    ):
        """Test init command."""
        mock_scan.return_value = {
            "sdkVersion": "1.0.0",
            "entryPoint": "entrypoint.py",
            "dataspace": "default",
            "permissions": {
                "read": {"dlo": ["input_dlo"]},
                "write": {"dlo": ["output_dlo"]},
            },
        }
        mock_update.return_value = {
            "sdkVersion": "1.0.0",
            "entryPoint": "entrypoint.py",
            "dataspace": "default",
            "permissions": {
                "read": {"dlo": ["input_dlo"]},
                "write": {"dlo": ["output_dlo"]},
            },
        }

        runner = CliRunner()
        with runner.isolated_filesystem():
            # Create test directory structure
            os.makedirs(os.path.join("test_dir", "payload"), exist_ok=True)

            result = runner.invoke(init, ["test_dir", "--code-type", "script"])

            assert result.exit_code == 0
            # A script with no --use-in-feature defaults to batch (streaming=False).
            mock_copy.assert_called_once_with("test_dir", streaming=False)
            # Verify SDK config was written
            mock_write_sdk.assert_called_once_with("test_dir", {"type": "script"})
            mock_scan.assert_called_once_with(
                os.path.join("test_dir", "payload", "entrypoint.py"),
                "script",
                streaming=False,
            )
            mock_update.assert_called_once_with(
                os.path.join("test_dir", "payload", "entrypoint.py")
            )

            # Verify the config.json was written with the correct content
            mock_file.assert_any_call(
                os.path.join("test_dir", "payload", "config.json"), "w"
            )

            # Get all write calls and join them to get the complete written content
            written_content = "".join(
                call.args[0] for call in mock_file().write.call_args_list
            )
            # The last write should be the updated config
            expected_content = json.dumps(mock_update.return_value, indent=2)
            assert expected_content in written_content

    @patch("datacustomcode.template.copy_script_template")
    @patch("datacustomcode.scan.update_config")
    @patch("datacustomcode.scan.dc_config_json_from_file")
    @patch("datacustomcode.scan.write_sdk_config")
    @patch("builtins.open", new_callable=mock_open)
    def test_init_command_streaming(
        self, mock_file, mock_write_sdk, mock_scan, mock_update, mock_copy
    ):
        """Test init command with --use-in-feature StreamingTransform."""
        mock_scan.return_value = {"streamingSource": {"type": "dlo", "name": ""}}
        mock_update.return_value = {"streamingSource": {"type": "dlo", "name": ""}}

        runner = CliRunner()
        with runner.isolated_filesystem():
            os.makedirs(os.path.join("test_dir", "payload"), exist_ok=True)

            result = runner.invoke(
                init,
                [
                    "test_dir",
                    "--code-type",
                    "script",
                    "--use-in-feature",
                    "StreamingTransform",
                ],
            )

            assert result.exit_code == 0
            mock_copy.assert_called_once_with("test_dir", streaming=True)
            mock_scan.assert_called_once_with(
                os.path.join("test_dir", "payload", "entrypoint.py"),
                "script",
                streaming=True,
            )

    @patch("datacustomcode.template.copy_script_template")
    @patch("datacustomcode.scan.update_config")
    @patch("datacustomcode.scan.dc_config_json_from_file")
    @patch("datacustomcode.scan.write_sdk_config")
    @patch("builtins.open", new_callable=mock_open)
    def test_init_command_batch_explicit(
        self, mock_file, mock_write_sdk, mock_scan, mock_update, mock_copy
    ):
        """Test init command with explicit --use-in-feature BatchTransform."""
        mock_scan.return_value = {"permissions": {"read": {}, "write": {}}}
        mock_update.return_value = {"permissions": {"read": {}, "write": {}}}

        runner = CliRunner()
        with runner.isolated_filesystem():
            os.makedirs(os.path.join("test_dir", "payload"), exist_ok=True)

            result = runner.invoke(
                init,
                [
                    "test_dir",
                    "--code-type",
                    "script",
                    "-u",
                    "BatchTransform",
                ],
            )

            assert result.exit_code == 0
            mock_copy.assert_called_once_with("test_dir", streaming=False)
            mock_scan.assert_called_once_with(
                os.path.join("test_dir", "payload", "entrypoint.py"),
                "script",
                streaming=False,
            )

    def test_init_command_invalid_use_in_feature(self):
        """A bad --use-in-feature value for a script aborts with an error."""
        runner = CliRunner()
        with runner.isolated_filesystem():
            os.makedirs(os.path.join("test_dir", "payload"), exist_ok=True)

            result = runner.invoke(
                init,
                [
                    "test_dir",
                    "--code-type",
                    "script",
                    "--use-in-feature",
                    "NotARealOption",
                ],
            )

            assert result.exit_code != 0
            assert "Invalid --use-in-feature" in result.output


class TestDeploy:
    @patch("datacustomcode.deploy.deploy_full")
    @patch("datacustomcode.token_provider.CredentialsTokenProvider")
    def test_deploy_command_success(self, mock_token_provider, mock_deploy_full):
        """Test successful deploy command."""
        # Mock token provider
        mock_provider_instance = mock_token_provider.return_value
        mock_provider_instance.get_token.return_value = AccessTokenResponse(
            access_token="test_token", instance_url="https://instance.example.com"
        )

        runner = CliRunner()
        with runner.isolated_filesystem():
            # Create test payload directory
            os.makedirs("payload", exist_ok=True)

            result = runner.invoke(deploy, ["--name", "test-job", "--version", "1.0.0"])

            assert result.exit_code == 0
            mock_token_provider.assert_called_once_with("default")
            mock_deploy_full.assert_called_once()

            # Check that deploy_full was called with correct arguments
            call_args = mock_deploy_full.call_args
            assert call_args[0][0] == "payload"  # path
            assert (
                call_args[0][1].name == "test_job"
            )  # metadata (hyphen sanitized to underscore)
            assert call_args[0][1].version == "1.0.0"
            assert call_args[0][1].description == "Custom Data Transform Code"
            assert call_args[0][2].access_token == "test_token"
            assert call_args[0][2].instance_url == "https://instance.example.com"

    @patch("datacustomcode.deploy.infer_use_in_feature")
    @patch("datacustomcode.deploy.deploy_full")
    @patch("datacustomcode.token_provider.CredentialsTokenProvider")
    def test_deploy_command_function_invoke_options(
        self, mock_token_provider, mock_deploy_full, mock_infer_feature
    ):
        """Test deploy command with function invoke options."""
        mock_provider_instance = mock_token_provider.return_value
        mock_provider_instance.get_token.return_value = AccessTokenResponse(
            access_token="test_token", instance_url="https://instance.example.com"
        )
        # Mock infer_use_in_feature to return a valid feature
        mock_infer_feature.return_value = "SearchIndexChunking"

        runner = CliRunner()
        with runner.isolated_filesystem():
            # Create test payload directory
            os.makedirs("payload", exist_ok=True)
            sdk_config = {"type": "function"}
            write_sdk_config(".", sdk_config)
            result = runner.invoke(
                deploy,
                ["--name", "test-job"],
            )

            assert result.exit_code == 0
            mock_deploy_full.assert_called_once()
            metadata = mock_deploy_full.call_args[0][1]
            assert metadata.functionInvokeOptions == ["UnstructuredChunking"]
            assert metadata.invokeOptions is None

    @patch("datacustomcode.deploy.infer_use_in_feature")
    @patch("datacustomcode.deploy.deploy_full")
    @patch("datacustomcode.token_provider.CredentialsTokenProvider")
    def test_deploy_command_knowledge_harmonization_uses_invoke_options(
        self, mock_token_provider, mock_deploy_full, mock_infer_feature
    ):
        """Knowledge Harmonization is not a legacy functionInvokeOptions value."""
        mock_provider_instance = mock_token_provider.return_value
        mock_provider_instance.get_token.return_value = AccessTokenResponse(
            access_token="test_token", instance_url="https://instance.example.com"
        )
        mock_infer_feature.return_value = "KnowledgeHarmonizationPostProcessing"

        runner = CliRunner()
        with runner.isolated_filesystem():
            os.makedirs("payload", exist_ok=True)
            write_sdk_config(".", {"type": "function"})
            result = runner.invoke(deploy, ["--name", "test-job"])

            assert result.exit_code == 0
            metadata = mock_deploy_full.call_args[0][1]
            assert metadata.invokeOptions == ["KnowledgeHarmonizationPostProcessing"]
            assert metadata.functionInvokeOptions is None

    @patch("datacustomcode.token_provider.CredentialsTokenProvider")
    def test_deploy_command_credentials_error(self, mock_token_provider):
        """Test deploy command when credentials are not available."""
        # Mock token provider to raise RuntimeError
        mock_provider_instance = mock_token_provider.return_value
        mock_provider_instance.get_token.side_effect = RuntimeError(
            "Failed to refresh access token"
        )

        runner = CliRunner()
        with runner.isolated_filesystem():
            # Create test payload directory
            os.makedirs("payload", exist_ok=True)

            result = runner.invoke(deploy, ["--name", "test-job"])

            assert result.exit_code == 1
            assert "Error: Failed to refresh access token" in result.output

    @patch("datacustomcode.deploy.deploy_full")
    @patch("datacustomcode.token_provider.CredentialsTokenProvider")
    def test_deploy_command_custom_path(self, mock_token_provider, mock_deploy_full):
        """Test deploy command with custom path."""
        mock_provider_instance = mock_token_provider.return_value
        mock_provider_instance.get_token.return_value = AccessTokenResponse(
            access_token="test_token", instance_url="https://instance.example.com"
        )

        runner = CliRunner()
        with runner.isolated_filesystem():
            # Create test directory
            os.makedirs("custom_path", exist_ok=True)

            result = runner.invoke(
                deploy, ["--path", "custom_path", "--name", "test-job"]
            )

            assert result.exit_code == 0
            mock_deploy_full.assert_called_once()

            # Check that deploy_full was called with custom path
            call_args = mock_deploy_full.call_args
            assert call_args[0][0] == "custom_path"  # path

    @patch("datacustomcode.deploy.deploy_full")
    @patch("datacustomcode.token_provider.CredentialsTokenProvider")
    def test_deploy_command_custom_description(
        self, mock_token_provider, mock_deploy_full
    ):
        """Test deploy command with custom description."""
        mock_provider_instance = mock_token_provider.return_value
        mock_provider_instance.get_token.return_value = AccessTokenResponse(
            access_token="test_token", instance_url="https://instance.example.com"
        )

        runner = CliRunner()
        with runner.isolated_filesystem():
            # Create test payload directory
            os.makedirs("payload", exist_ok=True)

            result = runner.invoke(
                deploy, ["--name", "test-job", "--description", "Custom description"]
            )

            assert result.exit_code == 0
            mock_deploy_full.assert_called_once()

            # Check that deploy_full was called with custom description
            call_args = mock_deploy_full.call_args
            assert call_args[0][1].description == "Custom description"

    @patch("datacustomcode.deploy.deploy_full")
    @patch("datacustomcode.token_provider.SFCLITokenProvider")
    def test_deploy_command_sf_cli_org(self, mock_sf_cli_provider, mock_deploy_full):
        """Test deploy command with --sf-cli-org flag."""
        mock_provider_instance = mock_sf_cli_provider.return_value
        mock_provider_instance.get_token.return_value = AccessTokenResponse(
            access_token="test_token", instance_url="https://test.salesforce.com"
        )

        runner = CliRunner()
        with runner.isolated_filesystem():
            os.makedirs("payload", exist_ok=True)
            result = runner.invoke(
                deploy, ["--name", "test-job", "--sf-cli-org", "my-org"]
            )

            assert result.exit_code == 0
            mock_sf_cli_provider.assert_called_once_with("my-org")
            mock_deploy_full.assert_called_once()
            call_args = mock_deploy_full.call_args
            # Check AccessTokenResponse passed directly
            assert call_args[0][2].access_token == "test_token"
            assert call_args[0][2].instance_url == "https://test.salesforce.com"

    @patch("datacustomcode.token_provider.SFCLITokenProvider")
    def test_deploy_command_sf_cli_org_error(self, mock_sf_cli_provider):
        """Test deploy command when --sf-cli-org fails."""
        mock_provider_instance = mock_sf_cli_provider.return_value
        mock_provider_instance.get_token.side_effect = RuntimeError(
            "sf command not found"
        )

        runner = CliRunner()
        with runner.isolated_filesystem():
            os.makedirs("payload", exist_ok=True)
            result = runner.invoke(
                deploy, ["--name", "test-job", "--sf-cli-org", "bad-org"]
            )
            assert result.exit_code == 1
            assert "sf command not found" in result.output
