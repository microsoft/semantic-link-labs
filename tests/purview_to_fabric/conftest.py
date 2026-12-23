"""Pytest configuration for the Purview to Fabric suites."""

import os
import warnings


def pytest_configure(config):
    if "P2F_SCALE" in os.environ and "PV2FAB_SCALE" not in os.environ:
        warnings.warn("P2F_SCALE is deprecated; use PV2FAB_SCALE.", DeprecationWarning)
    config.addinivalue_line(
        "markers",
        "scale: opt-in load test (250k objects); runs only with PV2FAB_SCALE=1",
    )
