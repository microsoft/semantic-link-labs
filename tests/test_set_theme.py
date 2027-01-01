from unittest.mock import MagicMock

import pytest

from sempy_labs.report._reportwrapper import ReportWrapper


def test_set_theme_rejects_unsupported_path():
    report = MagicMock()

    with pytest.raises(ValueError, match="Incorrect theme file path"):
        ReportWrapper.set_theme(report, theme_file_path="themes/custom.json")
