"""Tests for Atlas CLI integration with Seeknal.

This module tests the Atlas Data Platform CLI commands that are
integrated into the Seeknal CLI.
"""

import re

import pytest
from typer.testing import CliRunner

from seeknal.cli.main import app
from seeknal.cli.atlas import atlas_app


runner = CliRunner()


_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def _assert_help_option(output: str, name: str) -> None:
    # Rich/Typer may split long option names across separately styled ANSI spans
    # in CI output (for example ``--run-id`` as ``-`` + ``-run`` + ``-id``).
    # Strip styling and compare a compact form so assertions stay focused on
    # whether the option is present rather than terminal rendering details.
    plain = _ANSI_ESCAPE_RE.sub("", output)
    compact = re.sub(r"[\s-]+", "", plain)
    assert name.replace("-", "") in compact


class TestAtlasCliIntegration:
    """Test Atlas CLI integration with main Seeknal CLI."""

    def test_atlas_command_appears_in_help(self):
        """Test that 'atlas' command appears in main CLI help."""
        result = runner.invoke(app, ["--help"])
        assert result.exit_code == 0
        assert "atlas" in result.output.lower()

    def test_atlas_help(self):
        """Test 'seeknal atlas --help' works."""
        result = runner.invoke(app, ["atlas", "--help"])
        assert result.exit_code == 0
        assert "governance" in result.output.lower()
        assert "lineage" in result.output.lower()


class TestLegacyAtlasCommandsRemoved:
    """The atlas-data-platform package commands (info, api start/status) are gone."""

    @pytest.mark.parametrize(
        "argv",
        [["atlas", "info"], ["atlas", "api", "start"], ["atlas", "api", "status"]],
    )
    def test_legacy_command_is_not_registered(self, argv):
        result = runner.invoke(app, argv)
        assert result.exit_code != 0
        assert "no such command" in _ANSI_ESCAPE_RE.sub("", result.output).lower()

    def test_atlas_module_has_no_package_helpers(self):
        from seeknal.cli import atlas

        assert not hasattr(atlas, "_check_atlas_installed")
        assert not hasattr(atlas, "_require_atlas")


class TestAtlasGovernanceCommands:
    """Test 'seeknal atlas governance' commands."""

    def test_governance_help(self):
        """Test 'seeknal atlas governance --help' works."""
        result = runner.invoke(app, ["atlas", "governance", "--help"])
        assert result.exit_code == 0
        assert "stats" in result.output.lower()
        assert "policies" in result.output.lower()
        assert "violations" in result.output.lower()

    def test_governance_stats_help(self):
        """Test 'seeknal atlas governance stats --help' shows options."""
        result = runner.invoke(app, ["atlas", "governance", "stats", "--help"])
        assert result.exit_code == 0
        _assert_help_option(result.output, "host")
        _assert_help_option(result.output, "port")
        _assert_help_option(result.output, "format")

    def test_governance_policies_help(self):
        """Test 'seeknal atlas governance policies --help' shows options."""
        result = runner.invoke(app, ["atlas", "governance", "policies", "--help"])
        assert result.exit_code == 0
        _assert_help_option(result.output, "status")
        _assert_help_option(result.output, "type")

    def test_governance_violations_help(self):
        """Test 'seeknal atlas governance violations --help' shows options."""
        result = runner.invoke(app, ["atlas", "governance", "violations", "--help"])
        assert result.exit_code == 0
        _assert_help_option(result.output, "severity")
        _assert_help_option(result.output, "status")


class TestAtlasLineageCommands:
    """Test 'seeknal atlas lineage' commands."""

    def test_lineage_help(self):
        """Test 'seeknal atlas lineage --help' works."""
        result = runner.invoke(app, ["atlas", "lineage", "--help"])
        assert result.exit_code == 0
        assert "show" in result.output.lower()
        assert "publish" in result.output.lower()

    def test_lineage_show_help(self):
        """Test 'seeknal atlas lineage show --help' shows options."""
        result = runner.invoke(app, ["atlas", "lineage", "show", "--help"])
        assert result.exit_code == 0
        _assert_help_option(result.output, "direction")
        _assert_help_option(result.output, "depth")

    def test_lineage_publish_help(self):
        """Test 'seeknal atlas lineage publish --help' shows options."""
        result = runner.invoke(app, ["atlas", "lineage", "publish", "--help"])
        assert result.exit_code == 0
        _assert_help_option(result.output, "inputs")
        _assert_help_option(result.output, "outputs")
        _assert_help_option(result.output, "run-id")

    def test_lineage_publish_requires_inputs_and_outputs(self):
        """Test lineage publish fails without inputs/outputs."""
        result = runner.invoke(app, ["atlas", "lineage", "publish", "test_pipeline"])
        assert result.exit_code == 1
        assert "inputs" in result.output.lower() or "outputs" in result.output.lower()


class TestAtlasModuleHelpers:
    """Test Atlas CLI module helpers."""

    def test_helper_functions_exist(self):
        """Test that helper functions exist in atlas module."""
        from seeknal.cli import atlas
        assert hasattr(atlas, "_echo_error")
        assert hasattr(atlas, "_echo_success")
        assert hasattr(atlas, "_echo_info")
        assert hasattr(atlas, "_echo_warning")


class TestAtlasAppExport:
    """Test that atlas_app is properly exported."""

    def test_atlas_app_is_typer(self):
        """Test that atlas_app is a Typer instance."""
        import typer
        assert isinstance(atlas_app, typer.Typer)

    def test_atlas_app_has_commands(self):
        """Test that atlas_app has expected command groups."""
        # Test by invoking help - this validates the structure
        result = runner.invoke(atlas_app, ["--help"])
        assert result.exit_code == 0
        assert "governance" in result.output
        assert "lineage" in result.output
