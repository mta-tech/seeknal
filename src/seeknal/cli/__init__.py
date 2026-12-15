"""Seeknal CLI - Command-line interface for feature store management.

This module provides the Seeknal CLI with optional Atlas Data Platform integration.

Core commands:
- seeknal init: Initialize a new project
- seeknal run: Execute transformation flows
- seeknal materialize: Write features to stores
- seeknal list: List resources
- seeknal show: Show resource details
- seeknal validate: Validate configurations
- seeknal version: Manage feature group versions

Atlas integration:
- seeknal atlas governance: Governance operations
- seeknal atlas lineage: Lineage tracking
"""

from .main import app
from .atlas import atlas_app

__all__ = ["app", "atlas_app"]
