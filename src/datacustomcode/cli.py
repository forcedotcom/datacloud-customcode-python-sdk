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
from importlib import metadata
import json
import os
import sys
from typing import (
    List,
    Optional,
    Union,
)

import click
from loguru import logger

from datacustomcode import AuthType
from datacustomcode.auth import configure_oauth_tokens
from datacustomcode.constants import (
    CONFIG_FILE,
    ENTRYPOINT_FILE,
    PAYLOAD_DIR,
    TEST_FILE,
    TESTS_DIR,
)
from datacustomcode.scan import find_base_directory, get_package_type


@click.group()
@click.option("--debug", is_flag=True)
def cli(debug: bool):
    logger.remove()
    if debug:
        logger.configure(handlers=[{"sink": sys.stderr, "level": "DEBUG"}])
    else:
        logger.configure(handlers=[{"sink": sys.stderr, "level": "INFO"}])


@cli.command()
def version():
    """Display the current version of the package."""
    print(__name__)
    try:
        version = metadata.version("salesforce-data-customcode")
        click.echo(f"salesforce-data-customcode version: {version}")
    except metadata.PackageNotFoundError:
        click.echo("Version information not available")


def _configure_client_credentials(
    login_url: str,
    client_id: str,
    profile: str,
) -> None:
    """Configure credentials for Client Credentials authentication."""
    from datacustomcode.credentials import AuthType, Credentials

    client_secret = click.prompt("Client Secret")

    credentials = Credentials(
        login_url=login_url,
        client_id=client_id,
        auth_type=AuthType.CLIENT_CREDENTIALS,
        client_secret=client_secret,
    )
    credentials.update_ini(profile=profile)
    click.secho(
        f"Client Credentials saved to profile '{profile}' successfully",
        fg="green",
    )


def _generate_function_test_file(entrypoint_path: str) -> Optional[str]:
    """Generate test.json file for a function.

    Args:
        entrypoint_path: Path to the function's entrypoint.py

    Returns:
        Path to generated test.json, or None if generation failed
    """
    from datacustomcode.function_utils import generate_test_json

    tests_dir = os.path.join(os.path.dirname(entrypoint_path), TESTS_DIR)
    os.makedirs(tests_dir, exist_ok=True)
    test_json_path = os.path.join(tests_dir, TEST_FILE)

    try:
        generate_test_json(entrypoint_path, test_json_path)
        logger.debug(f"Generated test JSON at {test_json_path}")
        return test_json_path
    except Exception as e:
        logger.warning(f"Could not generate test.json: {e}")
        return None


@cli.command()
@click.option("--profile", default="default", help="Credential profile name")
@click.option(
    "--auth-type",
    type=click.Choice(["oauth_tokens", "client_credentials"]),
    default="oauth_tokens",
    help="""Authentication method to use.

    \b
    oauth_tokens       - OAuth tokens (refresh_token) authentication (default)
    client_credentials - Server-to-server using client_id/secret only
    """,
)
def configure(profile: str, auth_type: str) -> None:
    """Configure credentials for connecting to Data Cloud."""
    from datacustomcode.credentials import AuthType

    # Common fields for all auth types
    click.echo(f"\nConfiguring {auth_type} authentication for profile '{profile}':\n")
    login_url = click.prompt("Login URL")
    client_id = click.prompt("Client ID")

    # Route to appropriate handler based on auth type
    if auth_type == AuthType.OAUTH_TOKENS.value:
        client_secret = click.prompt("Client Secret", hide_input=True)
        redirect_uri = click.prompt("Redirect URI")
        configure_oauth_tokens(
            login_url, client_id, client_secret, redirect_uri, profile
        )
    elif auth_type == AuthType.CLIENT_CREDENTIALS.value:
        _configure_client_credentials(login_url, client_id, profile)


@cli.command()
@click.option("--profile", default="default", help="Credential profile name")
def auth(profile: str):
    from datacustomcode.credentials import Credentials

    credentials = Credentials.from_available(profile=profile)
    if not credentials.redirect_uri:
        click.secho(
            "Error: Redirect URI is required for OAuth Tokens authentication",
            fg="red",
        )
        raise click.Abort()
    if credentials.auth_type == AuthType.OAUTH_TOKENS:
        configure_oauth_tokens(
            login_url=credentials.login_url,
            client_id=credentials.client_id,
            client_secret=credentials.client_secret,
            redirect_uri=credentials.redirect_uri,
            profile=profile,
        )


@cli.command()
@click.argument("path", default="payload")
@click.option("--network", default="default")
def zip(path: str, network: str):
    from datacustomcode.deploy import zip
    from datacustomcode.scan import find_base_directory, get_package_type

    logger.debug("Zipping project")
    base_directory = find_base_directory(path)
    package_type = get_package_type(base_directory)
    zip(path, network, package_type)


@cli.command()
@click.option("--path", default="payload")
@click.option("--name", required=True)
@click.option("--version", default="0.0.1")
@click.option("--description", default="Custom Data Transform Code")
@click.option("--profile", default="default")
@click.option("--network", default="default")
@click.option(
    "--cpu-size",
    default="CPU_2XL",
    help="""CPU size for deployment. Available options:

    \b
    CPU_L     - Large CPU instance
    CPU_XL    - X-Large CPU instance
    CPU_2XL   - 2X-Large CPU instance [DEFAULT]
    CPU_4XL   - 4X-Large CPU instance

    Choose based on your workload requirements.""",
)
@click.option(
    "--sf-cli-org",
    default=None,
    help="SF CLI org alias or username. Fetches credentials via `sf org display`.",
)
@click.option("--use-in-feature", default=None, hidden=True, deprecated=True)
def deploy(
    path: str,
    name: str,
    version: str,
    description: str,
    cpu_size: str,
    profile: str,
    network: str,
    sf_cli_org: Optional[str],
    use_in_feature: Optional[str],
):
    from datacustomcode.constants import (
        FUNCTION_INVOKE_OPTIONS_FEATURES,
        USE_IN_FEATURE_MAPPING_FOR_CONNECT_API,
    )
    from datacustomcode.deploy import (
        COMPUTE_TYPES,
        CodeExtensionMetadata,
        deploy_full,
        describe_supported_signatures,
        infer_use_in_feature,
    )
    from datacustomcode.token_provider import (
        CredentialsTokenProvider,
        SFCLITokenProvider,
    )

    logger.debug("Deploying project")

    if cpu_size not in COMPUTE_TYPES.keys():
        click.secho(
            f"Error: Invalid CPU size '{cpu_size}'. "
            f"Available options: {', '.join(COMPUTE_TYPES.keys())}",
            fg="red",
        )
        raise click.Abort()

    logger.debug(f"Deploying with CPU size: {cpu_size}")
    base_directory = find_base_directory(path)
    package_type = get_package_type(base_directory)
    metadata = CodeExtensionMetadata(
        name=name,
        version=version,
        description=description,
        computeType=COMPUTE_TYPES[cpu_size],
        codeType=package_type,
    )

    if package_type == "function":
        # Infer use_in_feature from function signature
        entrypoint_path = os.path.join(path, ENTRYPOINT_FILE)
        use_in_feature = infer_use_in_feature(entrypoint_path)
        if use_in_feature:
            logger.info(f"Inferred use_in_feature: {use_in_feature}")
        else:
            click.secho(
                "Error: Function signature does not match a supported type. "
                "Use a supported Request/Response pair in the function "
                "signature. For example, "
                f"{describe_supported_signatures(entrypoint_path)}.",
                fg="red",
            )
            raise click.Abort()

        if use_in_feature in FUNCTION_INVOKE_OPTIONS_FEATURES:
            # Newer function features only bind through invokeOptions (v67.0)
            metadata.invokeOptions = [use_in_feature]
        else:
            # Map feature names to Connect API names (legacy field)
            mapped_feature = USE_IN_FEATURE_MAPPING_FOR_CONNECT_API.get(
                use_in_feature, use_in_feature
            )
            metadata.functionInvokeOptions = [mapped_feature]

    try:
        if sf_cli_org:
            auth = SFCLITokenProvider(sf_cli_org).get_token()
        else:
            auth = CredentialsTokenProvider(profile).get_token()
    except RuntimeError as e:
        click.secho(f"Error: {e}", fg="red")
        raise click.Abort() from None

    deploy_full(path, metadata, auth, network)


@cli.command()
@click.argument("directory", default=".")
@click.option(
    "--code-type", default="script", type=click.Choice(["script", "function"])
)
@click.option(
    "--use-in-feature",
    "-u",
    default=None,
    help=(
        "Invoke option for this package. For scripts: 'BatchTransform' "
        "(default) or 'StreamingTransform'. For functions: 'SearchIndexChunking' "
        "(default), 'KnowledgeHarmonizationPostProcessing', or 'AgentforceScorer'."
    ),
)
def init(directory: str, code_type: str, use_in_feature: Optional[str]):
    from datacustomcode.constants import (
        FEATURE_TEMPLATE_MAPPING,
        FUNCTION_USE_IN_FEATURE_DEFAULT,
        SCRIPT_USE_IN_FEATURE_BATCH,
        SCRIPT_USE_IN_FEATURE_OPTIONS,
        SCRIPT_USE_IN_FEATURE_STREAMING,
    )
    from datacustomcode.scan import (
        dc_config_json_from_file,
        update_config,
        write_sdk_config,
    )
    from datacustomcode.template import copy_function_template, copy_script_template

    streaming = False
    if code_type == "script":
        use_in_feature = use_in_feature or SCRIPT_USE_IN_FEATURE_BATCH
        if use_in_feature not in SCRIPT_USE_IN_FEATURE_OPTIONS:
            click.secho(
                f"Error: Invalid --use-in-feature '{use_in_feature}' for a "
                f"script. Valid options: {', '.join(SCRIPT_USE_IN_FEATURE_OPTIONS)}.",
                fg="red",
            )
            raise click.Abort()
        streaming = use_in_feature == SCRIPT_USE_IN_FEATURE_STREAMING
    else:
        use_in_feature = use_in_feature or FUNCTION_USE_IN_FEATURE_DEFAULT
        if use_in_feature not in FEATURE_TEMPLATE_MAPPING:
            click.secho(
                f"Error: Invalid --use-in-feature '{use_in_feature}' for a "
                f"function. Valid options: {', '.join(FEATURE_TEMPLATE_MAPPING)}.",
                fg="red",
            )
            raise click.Abort()

    click.echo("Copying template to " + click.style(directory, fg="blue", bold=True))
    if code_type == "script":
        copy_script_template(directory, streaming=streaming)
    elif code_type == "function":
        copy_function_template(directory, use_in_feature)
    entrypoint_path = os.path.join(directory, PAYLOAD_DIR, ENTRYPOINT_FILE)
    config_location = os.path.join(os.path.dirname(entrypoint_path), CONFIG_FILE)

    # Write package type to SDK-specific config
    sdk_config = {"type": code_type}
    write_sdk_config(directory, sdk_config)

    config_json = dc_config_json_from_file(
        entrypoint_path, code_type, streaming=streaming
    )
    with open(config_location, "w") as f:
        json.dump(config_json, f, indent=2)

    updated_config_json = update_config(entrypoint_path)
    with open(config_location, "w") as f:
        json.dump(updated_config_json, f, indent=2)

    click.echo(
        "Start developing by updating the code in "
        + click.style(entrypoint_path, fg="blue", bold=True)
    )
    click.echo(
        "You can run "
        + click.style(f"datacustomcode scan {entrypoint_path}", fg="blue", bold=True)
        + " to automatically update config.json when you make changes to your code"
    )

    # Prefer the sample tests/test.json shipped in the template; only
    # generate one from the request model if the template doesn't have it
    if code_type == "function":
        template_test_json = os.path.join(
            os.path.dirname(entrypoint_path), TESTS_DIR, TEST_FILE
        )
        test_json_path: Optional[str]
        if os.path.isfile(template_test_json):
            test_json_path = template_test_json
            click.echo(
                "Sample test file at "
                + click.style(test_json_path, fg="blue", bold=True)
            )
        else:
            test_json_path = _generate_function_test_file(entrypoint_path)
            if test_json_path:
                click.echo(
                    "Generated test file at "
                    + click.style(test_json_path, fg="blue", bold=True)
                )
        if test_json_path:
            click.echo(
                "Test your function locally with "
                + click.style(
                    f"datacustomcode run {entrypoint_path} "
                    f"--test-with {test_json_path}",
                    fg="blue",
                    bold=True,
                )
            )


@cli.command()
@click.argument("filename")
@click.option("--config")
@click.option("--dry-run", is_flag=True)
@click.option(
    "--no-requirements", is_flag=True, help="Skip generating requirements.txt file"
)
def scan(filename: str, config: str, dry_run: bool, no_requirements: bool):
    from datacustomcode.scan import update_config, write_requirements_file

    config_location = config or os.path.join(os.path.dirname(filename), CONFIG_FILE)
    click.echo(
        "Dumping scan results to config file: "
        + click.style(config_location, fg="blue", bold=True)
    )
    click.echo("Scanning " + click.style(filename, fg="blue", bold=True) + "...")
    config_json = update_config(filename)

    click.secho(json.dumps(config_json, indent=2), fg="yellow")
    if not dry_run:
        with open(config_location, "w") as f:
            json.dump(config_json, f, indent=2)

        if not no_requirements:
            requirements_path = write_requirements_file(filename)
            click.echo(
                "Generated requirements file: "
                + click.style(requirements_path, fg="blue", bold=True)
            )


@cli.command()
@click.argument("entrypoint")
@click.option("--config-file", default=None)
@click.option("--dependencies", default=[], multiple=True)
@click.option("--profile", default="default")
@click.option(
    "--test-with",
    default=None,
    type=click.Path(exists=True),
    help="Path to test JSON file for function testing",
)
@click.option(
    "--sf-cli-org",
    default=None,
    help="SF CLI org alias or username. Fetches credentials via `sf org display`.",
)
def run(
    entrypoint: str,
    config_file: Union[str, None],
    dependencies: List[str],
    profile: str,
    test_with: Optional[str],
    sf_cli_org: Optional[str],
):
    from datacustomcode.run import run_entrypoint

    run_entrypoint(
        entrypoint,
        config_file,
        dependencies,
        profile,
        test_file=test_with,
        sf_cli_org=sf_cli_org,
    )
