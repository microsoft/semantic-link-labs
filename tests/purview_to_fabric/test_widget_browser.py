"""The real widget in jsdom against a real controller (optional: needs node and jsdom)."""

import os
import shutil
import subprocess
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))


def _jsdom_available(node: str) -> bool:
    env = dict(os.environ)
    probe = (
        "require(process.env.JSDOM_HOME ? require('path').join(process.env.JSDOM_HOME, "
        "'node_modules', 'jsdom') : 'jsdom')"
    )
    return (
        subprocess.run(
            [node, "-e", probe], capture_output=True, env=env, cwd=ROOT, timeout=60
        ).returncode
        == 0
    )


def _run(script: str, **env) -> None:
    node = shutil.which("node")
    if node is None or not _jsdom_available(node):
        pytest.skip("node with jsdom is not available (set JSDOM_HOME)")
    result = subprocess.run(
        [node, os.path.join(HERE, "js", script)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        cwd=ROOT,
        env=dict(
            os.environ,
            PV2FAB_PYTHON=sys.executable,
            PYTHONPATH=os.pathsep.join([os.path.join(ROOT, "src"), ROOT]),
            **env,
        ),
        timeout=300,
    )
    assert result.returncode == 0, result.stdout + result.stderr[-2000:]


def test_ux_regressions_in_the_real_widget():
    _run("ux_regressions.js")


def test_upgrade_failure_keeps_questions_honest_and_policy_sections_reachable():
    _run(
        "upgrade_recovery.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_approved_decision_flow_policy_links_preview_and_shared_inspector():
    _run(
        "decision_flow.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_explore_inspector_preselects_the_destination_and_records_overrides():
    _run(
        "inspector_destination.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":inspector_destination",
    )


def test_inspector_redraws_do_not_keep_old_pickers_registered():
    _run(
        "inspector_picker_cleanup.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":inspector_destination",
    )


def test_inspector_names_the_connection_and_frees_its_picker():
    _run(
        "inspector_connection.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":inspector_connection",
    )


@pytest.mark.parametrize(
    "factory, proposals",
    [
        ("owner_reopens_with_agent_proposals", "1"),
        ("owner_reopens_with_two_agent_proposals", "2"),
    ],
)
def test_every_entry_point_opens_the_agent_proposals(factory, proposals):
    _run(
        "agent_proposal_entry.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":" + factory,
        PV2FAB_PROPOSALS=proposals,
    )


def test_waiting_for_you_counts_what_requests_lists():
    _run(
        "requests_count.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":ren_with_a_handoff_and_a_review_request",
    )


def test_plan_progress_percentage_matches_its_numbers():
    _run(
        "plan_progress.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_connect_pickers_send_ids_in_a_fresh_notebook():
    _run(
        "connect_pickers.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":fresh_notebook",
    )


def test_connect_pickers_reopen_the_saved_migration_on_connection_review():
    _run(
        "connect_pickers.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":reopening_notebook",
    )


def test_people_and_access_policy_drafts_and_saves_without_granting():
    _run(
        "policy_people.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_four_screen_summary_source_approval_undo_and_stale_closeout():
    _run(
        "four_screens.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_a_low_destination_offers_its_best_guess_first_in_the_real_widget():
    _run(
        "dest_best_guess.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_at_a_glance_decide_in_the_real_widget():
    _run(
        "glance.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_scopes_denied_by_permissions_are_amber_in_the_real_widget():
    _run(
        "access_notice.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":domain_scoped_controller",
    )


def test_asking_someone_from_a_worklist_card_in_the_real_widget():
    _run(
        "ask.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_the_person_asked_confirms_in_the_real_widget():
    _run(
        "ask_assignee.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":ren_controller",
    )


def test_home_loads_what_was_asked_before_the_plan_in_the_real_widget():
    _run(
        "ask_home.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":ren_arrives",
    )


def test_work_adi_cannot_write_is_handed_to_ren_in_the_real_widget():
    _run(
        "run_handoff.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":adi_cannot_write",
    )


def test_any_selection_destination_or_change_can_be_handed_off_in_the_real_widget():
    _run(
        "hand_proactive.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":adi_cannot_write",
    )


def test_ren_approves_and_runs_what_was_asked_in_the_real_widget():
    _run(
        "run_assignee.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":ren_cold_start",
    )


def test_work_with_open_decisions_is_handed_over_in_the_real_widget():
    _run(
        "run_handoff_open.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":adi_leaves_decisions",
    )


def test_the_person_asked_decides_what_was_left_then_runs_it_in_the_real_widget():
    _run(
        "run_decide_assignee.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":ren_asked_to_decide_and_run",
    )


def test_requests_are_never_lost_and_approving_updates_tiles_in_the_real_widget():
    _run(
        "round10_ux.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":needs_sign_in",
    )


def test_after_a_restart_decide_shows_the_saved_plan_with_its_policy():
    _run(
        "restart_policy.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":restarted_with_policy",
    )


def test_policy_first_click_shows_rules_before_the_saved_plan_arrives():
    _run(
        "policy_first_click.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":restarted_with_policy",
    )


def test_home_sign_in_kept_ticks_and_working_marks_in_the_real_widget():
    _run(
        "round9_ux.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":needs_sign_in",
    )


def test_run_counts_undo_result_ready_tile_and_exports_in_the_real_widget():
    _run(
        "round8_ux.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_connect_cta_busy_buttons_and_run_counts_in_the_real_widget():
    _run(
        "round6_ux.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_an_existing_domain_is_reused_and_its_settings_run_in_the_real_widget():
    _run(
        "domain_reuse.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":domains_exist",
    )


def test_undo_is_planned_approved_and_executed_from_history_in_the_real_widget():
    _run(
        "undo_flow.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_a_selection_of_ready_operations_is_approved_in_the_real_widget():
    _run(
        "approve_selected.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_uncurated_assets_are_deferred_from_one_card_in_the_real_widget():
    _run(
        "curate.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":with_uncurated",
    )


def test_domain_settings_are_decisions_in_the_real_widget():
    _run(
        "domain_settings.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_the_migration_closeout_in_the_real_widget():
    _run(
        "closeout.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_the_target_architecture_comes_first_in_the_real_widget():
    _run(
        "template.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_structure_settings_render_before_the_saved_plan_arrives():
    _run(
        "structure_first_click.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":restarted_with_policy",
    )


def test_the_read_only_assessment_in_the_real_widget():
    _run(
        "assessment.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_decide_as_policy_and_the_policy_approve_in_the_real_widget():
    _run(
        "policy.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":policy_first",
    )


def test_explore_lenses_items_and_selections_in_the_real_widget():
    # Plan > Explore: lens, node, expanding items, select all matching, decide and assign.
    _run(
        "explore.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_run_steps_in_the_real_widget():
    # Run: Approve, Run (waves and the pre-run check), Manual tasks and Results.
    _run(
        "run_steps.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_every_pre_redesign_capability_is_reachable():
    # Each capability of the pre-redesign screens stays reachable by navigation.
    _run(
        "reachability.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_create_a_connection_keeps_the_secret_out_of_widget_state():
    _run(
        "conn_create.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":policy_first",
    )


def test_cold_start_loads_and_every_page_counts_the_same_changes():
    # Audit final8: no "unavailable" while the first plan loads; one Needs you count.
    _run(
        "counts_coldstart.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":policy_first",
    )


def test_verify_gates_and_tabs_in_the_real_widget():
    # Verify: the verdict, five gates and Coverage / Outstanding work / Sign-off / Report.
    _run(
        "verify.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_history_activity_and_applied_changes_in_the_real_widget():
    # History: Activity (filters, runs, export) and Applied changes (undo).
    _run(
        "history.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_one_confirm_records_once_and_focus_mode_counts_what_is_open():
    _run(
        "wl_confirm_once.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py") + ":controller",
    )


def test_a_failed_policy_simulation_does_not_keep_simulating():
    _run(
        "policy_sim_fails.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":policy_simulation_fails",
    )


def test_a_failed_policy_read_shows_the_problem_and_retries():
    _run(
        "policy_retry.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":policy_data_fails_once",
    )


def test_plan_shows_saved_decisions_when_pending_approvals_prevent_a_refresh():
    _run(
        "plan_preparation_problem.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":owner_reopens_with_an_agent_review_and_approved_work",
    )


def test_plan_shows_a_retry_after_preparation_fails():
    _run(
        "plan_preparation_problem.js",
        PV2FAB_LIVE_FACTORY=os.path.join(HERE, "happy_path.py")
        + ":plan_preparation_fails",
        PV2FAB_PLAN_READ_FAIL="1",
    )
