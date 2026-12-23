import pytest

from sempy_labs._ui_components import (
    KIT_JS,
    SEMANTIC_COLORS,
    contrast_ratio,
    design_tokens_css,
    kit_css,
)


def test_contrast_ratio_extremes():
    assert contrast_ratio("#000000", "#ffffff") == pytest.approx(21.0)
    assert contrast_ratio("#777777", "#777777") == pytest.approx(1.0)


@pytest.mark.parametrize("mode", ["light", "dark"])
def test_semantic_tone_text_meets_wcag_aa(mode):
    for name, modes in SEMANTIC_COLORS.items():
        text, background, _bar = modes[mode]
        assert contrast_ratio(text, background) >= 4.5, name


def test_kit_is_opt_in_and_scoped():
    css = design_tokens_css(".x", "x-dark", "x-auto") + kit_css(".x")
    assert ".x" in css
    assert "sllsKit" in KIT_JS
