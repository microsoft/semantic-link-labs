import ast
import re
from pathlib import Path


ROOT = Path(__file__).parents[1]
BPA_PATH = ROOT / "src/sempy_labs/semantic_model/_bpa.py"
UI_COMPONENTS_PATH = ROOT / "src/sempy_labs/_ui_components.py"
BPA_SOURCE = BPA_PATH.read_text(encoding="utf-8")
UI_COMPONENTS_SOURCE = UI_COMPONENTS_PATH.read_text(encoding="utf-8")


def test_rule_editor_sources_are_valid_python():
    ast.parse(BPA_SOURCE)
    ast.parse(UI_COMPONENTS_SOURCE)


def test_main_bpa_ui_shows_total_and_enabled_rule_counts():
    assert ".slls-bpa-main-rule-count" in BPA_SOURCE
    assert 'mainRuleCount.setAttribute("role", "status")' in BPA_SOURCE
    assert "function renderMainRuleCount()" in BPA_SOURCE
    assert 'mainRuleCount.textContent = "Rules loading\\u2026"' in BPA_SOURCE
    assert '`${plural(rules.length, "rule")} \\u2022 ${enabled} enabled`' in BPA_SOURCE
    assert '`${enabled} of ${rules.length} BPA rules are enabled`' in BPA_SOURCE
    assert "renderMainRuleCount();" in BPA_SOURCE


def test_header_reserves_room_for_the_pinned_buttons():
    # The pinned buttons are out of the flow, so the header must be padded past
    # them or the rule language picker is drawn underneath.
    buttons = len(re.findall(r"headPin\.(?:appendChild|insertBefore)\(", BPA_SOURCE))
    header_css = BPA_SOURCE.split(".slls-bpa-header {", 1)[1].split("}", 1)[0]
    padding = int(re.search(r"padding-right: (\d+)px", header_css)[1])

    assert buttons >= 4
    assert padding >= buttons * 32 + (buttons - 1) * 8


def test_rule_editor_confirms_default_reset():
    assert "function openResetRulesConfirm()" in BPA_SOURCE
    assert 'heading.textContent = "Restore default rules?"' in BPA_SOURCE
    assert (
        'makeButton("Restore defaults", "slls-bpa-btn-sm '
        'slls-bpa-btn-danger", ICON.reset)' in BPA_SOURCE
    )
    assert 'resetBtn.addEventListener("click", openResetRulesConfirm)' in BPA_SOURCE
    assert 'confirmBtn.addEventListener("click", () =>' in BPA_SOURCE


def test_rule_editor_uses_top_right_close_button():
    assert ".slls-bpa-rule-editor-close" in BPA_SOURCE
    assert 'modal.className = "slls-bpa-modal slls-bpa-rule-editor-modal"' in BPA_SOURCE
    assert 'slls-bpa-rule-editor-close", ICON.close)' in BPA_SOURCE
    assert 'closeBtn.title = "Close rule editor"' in BPA_SOURCE
    rule_editor = BPA_SOURCE.split("function openRulesPanel()", 1)[1].split(
        "// ------------------------------------------------------------------\n    // Screen switching", 1
    )[0]
    assert 'makeButton("Close", "")' not in rule_editor


def test_rule_editor_deletes_rules_through_active_ruleset():
    assert 'trash: `__SLLS_ICON_TRASH__`' in BPA_SOURCE
    assert '.replace("__SLLS_ICON_TRASH__", _UI_ICONS["trash"])' in BPA_SOURCE
    assert '"trash": (' in UI_COMPONENTS_SOURCE
    assert 'remaining = (model.get("rules") || []).filter' in BPA_SOURCE
    assert 'deleteBtn.disabled = (model.get("rules") || []).length <= 1' in BPA_SOURCE
    assert '"At least one rule must remain"' in BPA_SOURCE
    assert 'ruleset: { source: "custom", rules: rulesetEntries(remaining) }' in BPA_SOURCE
    assert 'history: { label: `Deleted "${rule.name}"`' in BPA_SOURCE
    assert 'runAction("set_ruleset", {' in BPA_SOURCE
    assert "silent: true" in BPA_SOURCE
    assert 'message: `Deleted "${rule.name}".`' not in BPA_SOURCE
    assert 'if not payload.get("silent"):' in BPA_SOURCE


def test_rule_editor_prompts_download_after_rule_changes():
    assert ".slls-bpa-rule-download-needed" in BPA_SOURCE
    assert ".slls-bpa-rule-download-hint" not in BPA_SOURCE
    assert ".slls-bpa-rule-download-cue" in BPA_SOURCE
    assert "Rules have changed. Use the highlighted Download rules button" in BPA_SOURCE
    assert 'const downloadCue = document.createElement("div")' in BPA_SOURCE
    assert "modal.appendChild(downloadCue)" in BPA_SOURCE
    assert "bar.appendChild(downloadCue)" not in BPA_SOURCE
    assert "let rulesNeedExport = false" in BPA_SOURCE
    assert "function markRulesChanged()" in BPA_SOURCE
    assert BPA_SOURCE.count("markRulesChanged();") >= 7
    assert 'exportBtn.setAttribute("data-rules-export", "")' in BPA_SOURCE
    assert 'exportBtn.classList.toggle("slls-bpa-rule-download-needed", rulesNeedExport)' in BPA_SOURCE
    assert 'button.classList.add("slls-bpa-rule-download-needed")' in BPA_SOURCE
    assert 'button.title = "Download your changed rules for future use"' in BPA_SOURCE
    assert BPA_SOURCE.count('button.setAttribute("aria-label", button.title)') == 2
    assert "function markRulesExported()" in BPA_SOURCE
    assert 'button.classList.remove("slls-bpa-rule-download-needed")' in BPA_SOURCE
    assert 'if (cue) cue.classList.add("show")' in BPA_SOURCE
    assert 'if (cue) cue.classList.remove("show")' in BPA_SOURCE


def test_rule_editor_shows_transient_status_inside_editor():
    assert ".slls-bpa-rule-status" in BPA_SOURCE
    assert 'ruleStatus.setAttribute("role", "status")' in BPA_SOURCE
    assert "activeRuleStatus = ruleStatus" in BPA_SOURCE
    assert 'activeRuleStatus && overlay.classList.contains("show")' in BPA_SOURCE
    assert 'setStatus("", "")' in BPA_SOURCE
    assert "activeRuleStatus.textContent = s.message" in BPA_SOURCE
    assert "}, 3500)" in BPA_SOURCE


def test_overlay_modals_are_vertically_centred():
    modal_css = BPA_SOURCE[
        BPA_SOURCE.index(".slls-bpa-modal {") : BPA_SOURCE.index(".slls-bpa-modal h2 {")
    ]
    overlay_css = BPA_SOURCE[
        BPA_SOURCE.index(".slls-bpa-overlay {") : BPA_SOURCE.index(
            ".slls-bpa-overlay.show"
        )
    ]

    assert "margin: auto;" in modal_css
    assert "margin: 0 auto;" not in modal_css
    # Auto margins centre the modal without clipping one taller than the viewport,
    # so the overlay stays top-aligned and scrollable.
    assert "align-items: flex-start;" in overlay_css
    assert "overflow-y: auto;" in overlay_css


def test_change_model_opens_picker_as_modal_over_the_results():
    assert 'selectOverlay.className = "slls-bpa-overlay"' in BPA_SOURCE
    assert 'selectModal.className = "slls-bpa-modal slls-bpa-picker-modal"' in (
        BPA_SOURCE
    )
    assert ".slls-bpa-picker-modal { position: relative;" in BPA_SOURCE
    assert "function openSelectPicker()" in BPA_SOURCE
    assert "selectModal.appendChild(selectSection)" in BPA_SOURCE
    assert "else openSelectPicker();" in BPA_SOURCE
    # The picker used to replace the results screen instead of opening over it.
    assert "goToSelectScreen" not in BPA_SOURCE


def test_picker_modal_close_button_returns_to_the_results():
    assert "slls-bpa-picker-close" in BPA_SOURCE
    assert ".slls-bpa-picker-close { position: absolute;" in BPA_SOURCE
    assert 'selectCloseBtn.title = "Close and return to the results"' in BPA_SOURCE
    assert 'selectCloseBtn.addEventListener("click", closeSelectPicker)' in BPA_SOURCE
    assert "function closeSelectPicker()" in BPA_SOURCE
    assert "selectScreen.appendChild(selectSection)" in BPA_SOURCE
    assert 'selectOverlay.classList.contains("show")) closeSelectPicker()' in BPA_SOURCE
    assert "if (ev.target === selectOverlay) closeSelectPicker();" in BPA_SOURCE
