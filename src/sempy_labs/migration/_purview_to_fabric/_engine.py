"""Migration engine: connect, preflight, inventory, coverage, planning and execution.

:class:`MigrationSession` wires the injectable pieces together - a Purview
source, a Fabric adapter and a state store - so the same engine runs inside a
Fabric notebook and offline against fakes.
"""

from sempy_labs.migration._purview_to_fabric import _timings as timings
from sempy_labs.migration._purview_to_fabric._timings import phase
from sempy_labs.migration._purview_to_fabric._timings import timed as _timed
import concurrent.futures
import contextlib
import json
import logging
import re
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric import _incremental as incremental
from sempy_labs.migration._purview_to_fabric import _plan_storage as plan_storage
from sempy_labs.migration._purview_to_fabric import _policy as policy_rules
from sempy_labs.migration._purview_to_fabric._coverage import (
    compute_coverage,
    normalize_type,
)
from sempy_labs.migration._purview_to_fabric._delegation import (
    CONTINUITY_CHECKS,
    CONTINUITY_STATUSES,
    continuity_subject,
    is_person,
    principal_label,
    readiness_markdown as render_readiness,
    retirement_readiness as build_readiness,
    wave_summaries,
    work_view as build_work_view,
)
from sempy_labs.migration._purview_to_fabric._effects import (
    applied_target,
    effect_kept,
    effect_present,
    replaced_by_own_change,
)
from sempy_labs.migration._purview_to_fabric._execution import (
    ExecutionControl,
    Executor,
    PersistenceError,
)
from sempy_labs.migration._purview_to_fabric._fabric import (
    CachedReadsFabric,
    FabricAdapter,
    FabricOperationError,
    FabricReadCache,
    run_preflight,
)
from sempy_labs.migration._purview_to_fabric._http import PurviewClient
from sempy_labs.migration._purview_to_fabric._landing import (
    LAKEHOUSE_UNREADABLE,
    SHORTCUTS_UNREADABLE,
    mirror_readiness,
    shortcut_readiness,
    source_identity_server,
)
from sempy_labs.migration._purview_to_fabric._matching import (
    MATCHED,
    UNVERIFIED,
    match_assets,
)
from sempy_labs.migration._purview_to_fabric._planning import (
    generation_aliases,
    open_decisions,
    BLOCKED,
    DONE,
    NOOP,
    PRIORITY_LEVELS,
    READY,
    Decisions,
    Planner,
    approval_key,
    assignee_subject,
    canonical_assets,
    latest_applied,
    organization_fingerprint,
    ready_to_approve,
    split_generation,
)
from sempy_labs.migration._purview_to_fabric._purview import (
    EXPERIENCE_LABELS,
    ExtractionResult,
    PurviewSource,
)
from sempy_labs.migration._purview_to_fabric._redaction import safe_detail
from sempy_labs.migration._purview_to_fabric._report import build_report
from sempy_labs.migration._purview_to_fabric._state import (
    LeaseUnavailableError,
    StateStore,
)
from sempy_labs.migration._purview_to_fabric._undo import UndoPlanner, undo_candidates

# Operations that write into an existing workspace or one of its items: the actor
# needs Contributor or higher there (AC-30.1). A workspace the plan creates is its
# creator's (as Admin), so work in it is not checked here.
WORKSPACE_WRITES = frozenset(
    {
        "create_shortcut",
        "create_lakehouse",
        "create_mirror",
        "start_mirror",
        "update_mirror_tables",
        "set_item_description",
        "set_item_label",
        "apply_item_tags",
        "delete_shortcut",
        "delete_mirror",
        "stop_mirror",
        "restore_item_description",
        "remove_item_tags",
    }
)
# Domain-level writes (domains, their roles, and which workspaces they hold) use the
# Fabric admin APIs: they need Fabric administrator, never a role on a workspace, so
# a Viewer of the workspace can run them (demo dry run, AC-30.1).
_ROLE_TEXT = {"read": "Viewer", None: "no role"}
_NEEDS_WRITE = "Needs Contributor on '"
# Blockers that only say this actor's own access to the workspace falls short.
_OWN_ACCESS = (_NEEDS_WRITE, SHORTCUTS_UNREADABLE, LAKEHOUSE_UNREADABLE)
_WAITING = "Waiting for its prerequisite"
# What the permission check adds for an actor, by text (plans saved before it recorded
# ``actor_marks``).
_PERMISSION_BLOCKERS = (
    _NEEDS_WRITE,
    "Workspace Admin permission must be verified before an access change.",
    "Your identity cannot ",
)
_DECIDE_NOT_RUN = "You can decide it, but running it needs Contributor"


# Operations only a Fabric administrator can perform; a denied administrator
# preflight blocks them for the current actor (AC-30.3).

_ADMIN_ONLY = {
    "create_domain",
    "set_item_label",
    "delete_domain",
    "assign_domain_role",
    "set_domain_default_label",
    "remove_domain_role",
    "restore_domain_default_label",
}

ProgressCallback = Callable[[int, int, str], None]
# Governance concepts per inventory snapshot (the policy counts them on every plan).
_CONCEPT_COUNTS: Dict[Any, Dict[str, Dict[str, Any]]] = {}
_GUID = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)


def _overlay_copy(op: Dict[str, Any]) -> Dict[str, Any]:
    """A copy of an operation that a per-person permission check can change (its
    top-level fields and its blocker and warning lists) without changing the saved
    row it was read from."""

    copied = dict(op)
    for key in ("blockers", "warnings"):
        if isinstance(op.get(key), list):
            copied[key] = list(op[key])
    return copied


def legacy_actor_marks(operations: List[Dict[str, Any]]) -> None:
    """Marks for a plan saved before permission checks were recorded: what the
    check adds is recognised by its text (a prerequisite wait only when that
    prerequisite was blocked by the check)."""

    def permission(b: str) -> bool:
        return b.startswith(_PERMISSION_BLOCKERS)

    by_title = {op.get("title"): op for op in operations}
    checked = {
        op["op_id"]
        for op in operations
        if any(permission(b) for b in op.get("blockers") or [])
    }

    def waits_on_checked(op: Dict[str, Any], b: str) -> bool:
        tail = "' (blocked)."
        if not (b.startswith(_WAITING + " '") and b.endswith(tail)):
            return False
        prerequisite = by_title.get(b[: -len(tail)].split(" '", 1)[-1]) or {}
        return prerequisite.get("op_id") in checked and prerequisite.get("op_id") in (
            op.get("depends_on") or []
        )

    for op in operations:
        if op.get("actor_marks"):
            continue
        blockers = [
            b
            for b in op.get("blockers") or []
            if permission(b) or waits_on_checked(op, b)
        ]
        warnings = [
            w for w in op.get("warnings") or [] if w.startswith(_DECIDE_NOT_RUN)
        ]
        if not blockers and not warnings:
            continue
        rest = [b for b in op["blockers"] if b not in blockers]
        op["actor_marks"] = {
            "status": READY if op["status"] == BLOCKED and not rest else op["status"],
            "blockers": blockers,
            "warnings": warnings,
        }


def undo_actor_marks(operations: List[Dict[str, Any]]) -> None:
    """Undo what a permission check added for an actor (see ``actor_marks``): its
    blockers and warnings go, and a change it blocked is as it was unless something
    else blocks it now."""

    for op in operations:
        op.pop("run_blocked", None)
        marks = op.pop("actor_marks", None)
        if not marks:
            continue
        op["blockers"] = [b for b in op["blockers"] if b not in marks["blockers"]]
        if op.get("warnings"):
            op["warnings"] = [w for w in op["warnings"] if w not in marks["warnings"]]
        if (
            op["status"] == BLOCKED
            and marks.get("status") != BLOCKED
            # A ready change still blocked by something else stays blocked; one that
            # was waiting for a decision keeps its own blockers and is restored.
            and (not op["blockers"] or marks.get("status") != READY)
        ):
            op["status"] = marks["status"]


def _ids_in(values: Any) -> set:
    """Every GUID mentioned in ``values`` (operation IDs, destinations)."""

    return {m.lower() for m in _GUID.findall(json.dumps(values, default=str))}


# A drift check's result when only the tool's own later change explains it.
_REPLACED_BY_TOOL = "replaced_by_tool"


class MigrationBlockedError(Exception):
    """The migration cannot continue until the actor resolves an explained problem."""


class MigrationSession:
    """One actor's session on one Purview-to-Fabric migration.

    Parameters
    ----------
    purview_account : str
        The Purview account name.
    store : StateStore
        Where the migration state is persisted.
    fabric : FabricAdapter
        The Fabric side.
    purview_token_provider : typing.Callable
        ``provider(force_refresh=False) -> str``; may expose ``description``.
    purview_http_session : typing.Any, default=None
        HTTP session for Purview; defaults to ``requests.Session()``.
    workspace : str, default=None
        The migration workspace name or ID.
    migration_id : str, default=None
        Reopen this migration. By default the latest migration of the account
        in the store is reopened, or a new one is created.
    source_options : dict, default=None
        Extra keyword arguments for :class:`PurviewSource`.
    fabric_read_cache : FabricReadCache, default=None
        Reuse planning reads across plans (sessions of the same identity may share
        one). By default every plan reads Fabric again, except a plan only a recorded
        decision caused (a policy, a mapping), which reuses reads up to 30 minutes old
        as an incremental plan does.
    """

    def __init__(
        self,
        purview_account: str,
        store: StateStore,
        fabric: FabricAdapter,
        purview_token_provider: Callable[..., str],
        purview_http_session: Any = None,
        workspace: Optional[str] = None,
        migration_id: Optional[str] = None,
        source_options: Optional[Dict[str, Any]] = None,
        purview_client: Optional[PurviewClient] = None,
        fabric_read_cache: Optional[FabricReadCache] = None,
    ):
        if not purview_account or not str(purview_account).strip():
            raise ValueError("A Purview account name is required.")
        self.purview_account = str(purview_account).strip()
        self.store = store
        self.fabric = fabric
        self.read_cache = fabric_read_cache or FabricReadCache(
            ttl_seconds=0, keep_seconds=incremental.MAX_AGE_SECONDS
        )
        # Planning reads only; execution and undo always read Fabric directly.
        self._planning_fabric = CachedReadsFabric(fabric, self.read_cache)
        self.token_provider = purview_token_provider
        self._share_graph_credential(purview_token_provider)
        if purview_client is None:
            if purview_http_session is None:
                import requests

                purview_http_session = requests.Session()
            purview_client = PurviewClient(purview_http_session, purview_token_provider)
        self.client = purview_client
        self.source = PurviewSource(
            self.client, self.purview_account, **(source_options or {})
        )
        self.workspace = workspace
        self.requested_migration_id = migration_id
        self.state: Optional[contract.MigrationState] = None
        self.connection: Dict[str, Any] = {}
        self.blocked_reason: Optional[str] = None
        self.preflight_result: Optional[Dict[str, Any]] = None
        # Identifies this session's leases; never persisted with credentials.
        self.session_id = contract.new_id()
        self.control = ExecutionControl()
        self.label_calls: List[float] = []
        self.persistence_error: Optional[str] = None
        self.source_available = True
        # The last full plan, to patch after provably local decisions (_incremental.py).
        self._plan_cache: Optional[incremental.PlanCache] = None
        self._held_plan: Optional[tuple] = None
        # "full" or "incremental": how the last plan was made (for tests and reports).
        self.last_plan_mode: Optional[str] = None
        self.last_plan_reason: Optional[str] = None
        # How to connect, in the words of the surface in use (tool or Python API).
        self.connect_hint = "Select Connect on the Connect tab first."
        # How to get a Purview read when this identity has none.
        self.purview_hint = (
            "A notebook's own identity cannot get Purview tokens: on the Connect tab, set "
            "Purview authentication to 'Service principal (Key Vault)' or 'Sign in "
            "(device code)' and connect again, or ask someone with Purview read access "
            "to run it."
        )
        # Plan storage (_plan_storage.py): per plan kind, the order and hashes of the
        # latest revision this session wrote or read, to write the next one as a delta;
        # the plan IDs whose rows this session holds in memory; the last plan read back.
        self._plan_indexes: Dict[str, plan_storage.PlanIndex] = {}
        self._held_plans: set = set()
        self._saved_ops: Optional[Tuple[str, List[Dict[str, Any]]]] = None
        # Inside one_save(): saves are collected into one store save at its end.
        self._saving_later = False
        # (plan_id, future rows) of a plan index read ahead in the background.
        self._index_ahead: Optional[Tuple[str, Any]] = None
        # During an inventory, small scopes are saved together at most this often.
        self.inventory_save_seconds = 30.0
        self._last_inventory_save = 0.0
        # approval_id -> {op_id: fingerprint} of approvals given in this session.
        self._own_approvals: Dict[str, Dict[str, str]] = {}
        # How this session's actor declared it works (e.g. through an AI agent);
        # recorded with every decision and event as audit metadata, never checked.
        self.provenance: Optional[Dict[str, Any]] = None
        # Told each stage of a long step (for the tool's status line); never required.
        self.progress: Optional[Callable[[str], None]] = None

    # ------------------------------------------------------------------
    # FR-01 Connect
    # ------------------------------------------------------------------
    def _actor_name(self) -> Optional[str]:
        return (self.connection.get("actor") or {}).get("name")

    def _find_migration(self) -> Optional[contract.MigrationState]:
        if self.requested_migration_id:
            return self.store.load(self.requested_migration_id)
        candidates = [
            m
            for m in self.store.list_migrations()
            if (m.get("source") or {}).get("purview_account", "").lower()
            == self.purview_account.lower()
        ]
        if not candidates:
            return None
        latest = max(candidates, key=lambda m: m.get("created_at") or "")
        return self.store.load(latest["migration_id"])

    @_timed("connect")
    def connect(
        self, setup_progress: Optional[Callable[[int, int], None]] = None
    ) -> Dict[str, Any]:
        """Establish an explicitly identified source, destination and state scope.

        Returns the connection summary (tenant, source account, workspace,
        actor, migration identifier). When the tenant or source does not match,
        the summary carries ``blocked=True`` and an explanation (AC-01.2).
        """

        self.blocked_reason = None
        self.persistence_error = None
        # A new connection plans in full first (the cache holds the previous state).
        self._plan_cache = None
        self._held_plan = None
        self._policy_overlay, self._policy_eval, self._policy_reads = {}, None, {}
        self._plan_indexes, self._held_plans, self._saved_ops = {}, set(), None
        self._index_ahead = None
        fabric_tenant = self.fabric.tenant_id()
        # The tenant is compared and recorded as a key only (AC-42.10).
        actor = contract.key_tenant_ids(self.fabric.actor() or {})
        workspace_problem = None
        try:
            workspace_name, workspace_id = self.fabric.resolve_workspace(self.workspace)
        except Exception as exc:
            # FR-03: missing access is reported, never a crash.
            workspace_name, workspace_id = (
                str(self.workspace) if self.workspace else None
            ), None
            workspace_problem = (
                f"The migration workspace '{self.workspace or 'of this notebook'}' cannot "
                f"be found or opened with your access ({safe_detail(str(exc), 200)}). "
                "Ask a workspace administrator to add you to it."
            )

        purview_identity: Dict[str, Optional[str]] = {}
        purview_error = None
        purview_failure = None
        try:
            identity = getattr(self.token_provider, "identity", None)
            if callable(identity):
                purview_identity = identity()
            else:
                self.token_provider()
        except Exception as exc:
            purview_error = safe_detail(str(exc), 600)
            purview_failure = getattr(exc, "reason", None)

        problems: List[str] = [workspace_problem] if workspace_problem else []
        purview_tenant = purview_identity.get("tenant_id")
        if (
            fabric_tenant
            and purview_tenant
            and not contract.same_identity_key(purview_tenant, fabric_tenant)
        ):
            problems.append(
                f"The Purview identity belongs to tenant "
                f"{contract.identity_key(purview_tenant)} but Fabric is tenant "
                f"{contract.identity_key(fabric_tenant)}. Cross-tenant migration is not "
                "supported (A-01)."
            )
        purview_user = purview_identity.get("object_id")
        if (
            getattr(self.token_provider, "interactive_user", False)
            and purview_user
            and actor.get("object_id")
            and purview_user != actor.get("object_id")
        ):
            # A person who signs in must be the same user as the Fabric session, so
            # every read and change is attributed to one identity (AC-01.2).
            problems.append(
                f"You signed in to Purview as {purview_identity.get('name') or purview_user}, "
                f"but this Fabric session runs as {actor.get('name') or actor.get('object_id')}. "
                "Sign in to Purview with the same account."
            )

        state = None
        try:
            state = self._find_migration()
        except contract.StateCompatibilityError as exc:
            # AC-13.3 / AC-43.4: history that cannot be trusted blocks everything.
            problems.append(
                f"The saved migration state cannot be used: {exc} Export it for recovery; "
                "nothing will be changed until a compatible state is available."
            )
        except Exception as exc:
            problems.append(self._state_read_problem(exc))
        # AC-45.2: saved work opens without Purview access; only new source reads need it.
        self.source_available = purview_error is None
        token_problem = None
        if purview_error and (state is None or problems):
            token_problem = (
                "A Purview access token could not be obtained "
                f"({getattr(self.token_provider, 'description', 'token provider')}): "
                f"{purview_error}"
            )
            problems.append(token_problem)
        if state is None and self.requested_migration_id:
            problems.append(
                f"Migration '{self.requested_migration_id}' was not found in the "
                f"{self.store.description}."
            )
        if state is not None:
            saved = state.migration or {}
            saved_account = (saved.get("source") or {}).get("purview_account")
            if saved_account and saved_account.lower() != self.purview_account.lower():
                problems.append(
                    f"Migration {saved.get('migration_id')} migrates Purview account "
                    f"'{saved_account}', not '{self.purview_account}'."
                )
            if (
                saved.get("tenant_id")
                and fabric_tenant
                and not contract.same_identity_key(saved["tenant_id"], fabric_tenant)
            ):
                # Keys only (AC-42.10): neither tenant ID is shown in clear.
                problems.append(
                    f"Migration {saved.get('migration_id')} belongs to another tenant "
                    f"({contract.identity_key(saved['tenant_id'])}) than this session "
                    f"({contract.identity_key(fabric_tenant)})."
                )

        created = False
        if problems:
            self.blocked_reason = " ".join(problems)
        elif state is None:
            state = contract.MigrationState()
            state.put(
                "migration",
                contract.make_migration(
                    tenant_id=fabric_tenant,
                    purview_account=self.purview_account,
                    workspace_id=workspace_id,
                    workspace_name=workspace_name,
                    actor=actor.get("name"),
                    owner=actor,
                ),
            )
            try:
                prepare = getattr(self.store, "prepare_tables", None)
                if callable(prepare):
                    prepare(setup_progress or (lambda done, total: None))
                created = True
            except Exception as exc:
                logging.getLogger(__name__).debug(
                    "Could not initialize migration tables: %s", type(exc).__name__
                )
                problems.append(
                    "The migration tables could not be created. Check that you can "
                    "write to this lakehouse, or choose another lakehouse and reconnect."
                )
                self.blocked_reason = " ".join(problems)
        elif self._rekey_tenant_ids(state):
            # Older state kept tenant IDs in clear (the migration record, principals,
            # authors): it still matches (above), and its records are saved again with
            # keys when this identity can save (AC-42.10).
            try:
                self.store.save(state)
            except Exception:
                pass
        self.state = None if problems else state
        if self.state is not None:
            # Rows in memory after loading are complete revisions (version 1 plans
            # converted on load, saved with the next save).
            self._held_plans = {
                r["plan_id"] for r in self.state.records("plan_operations")
            }

        experiences: Dict[str, Any] = {}
        if not problems and self.source_available:
            with timings.phase("connect.purview_detect"):
                experiences = self.source.detect()
        if created and not problems:
            # A new migration is saved once, with the record of this connection
            # (attributed to this actor: the full connection is built below).
            self.connection = dict(self.connection or {}, actor=actor)
            self._event("connected", self._connected_event(experiences, actor))
            try:
                with timings.phase("state.first_save"):
                    self.store.save(state)
            except Exception as exc:
                logging.getLogger(__name__).debug(
                    "Could not save the new migration: %s", type(exc).__name__
                )
                problems.append(
                    "The migration tables could not be created. Check that you can "
                    "write to this lakehouse, or choose another lakehouse and reconnect."
                )
                self.blocked_reason = " ".join(problems)
                self.state = None
        self._new_migration_id = (
            state.migration["migration_id"] if created and self.state else None
        )
        migration = (self.state.migration if self.state else None) or {}
        self.connection = {
            "tenant_id": contract.identity_key(fabric_tenant),
            "purview_account": self.purview_account,
            "purview_auth": getattr(self.token_provider, "description", "custom"),
            "purview_identity": purview_identity.get("name"),
            "purview_auth_failure": purview_failure,
            "source_access": {
                "available": self.source_available,
                "detail": (
                    None
                    if self.source_available
                    else "Purview cannot be read with your identity "
                    f"({purview_error}). Saved work opens from the migration state; source "
                    "freshness is not verified and new source reads are unavailable. "
                    + self.purview_hint
                ),
            },
            "workspace_id": workspace_id,
            "workspace_name": workspace_name,
            "actor": actor,
            "migration_id": migration.get("migration_id"),
            "migration_created_at": migration.get("created_at"),
            "state_store": self.store.description,
            "experiences": {
                key: {
                    "label": EXPERIENCE_LABELS.get(key, key),
                    "state": value.get("state"),
                    "reason": value.get("reason"),
                    "host": value.get("host"),
                }
                for key, value in experiences.items()
            },
            "blocked": bool(problems),
            # Nothing is wrong but the Purview sign-in: shown as a choice, not an error.
            "purview_sign_in_needed": purview_failure == "notebook_identity_unsupported"
            and all(p == token_problem for p in problems),
            "message": self.blocked_reason,
        }
        if self.state is not None:
            if not created:
                self._event("connected", self._connected_event(experiences, actor))
                saved = self._try_save("The connection record")
            else:
                saved = True
            if not saved:
                self.connection["read_only"] = self.persistence_error
            else:
                self._bind_assignee_names(self.state)
        return self.connection

    def _connected_event(
        self, experiences: Dict[str, Any], actor: Dict[str, Any]
    ) -> Dict[str, Any]:
        return {
            "purview_account": self.purview_account,
            "experiences": {k: v.get("state") for k, v in experiences.items()},
            # So other people's sessions show this person by name.
            **(
                {"display_name": actor["display_name"]}
                if actor.get("display_name")
                else {}
            ),
        }

    SCRUB_LEASE = "state|scrub_tenant_ids"

    def scrub_tenant_ids(self, apply: bool = False) -> Dict[str, Any]:
        """Remove tenant IDs kept in clear by earlier releases from the saved state's
        history (AC-42.10): an explicit, opt-in admin step.

        Every new revision already keeps tenant IDs only as ``sha256:`` keys, but
        the state is append-only, so earlier revision rows still hold them. By
        default this is a dry run that counts those rows per collection. With
        ``apply=True`` the rows are rewritten in place (``record_json``, and the
        ``op_hash`` of plan operations, so plans still read back exactly) under the
        migration's exclusive lease; refused while any other lease is held, such as
        a running execution. Source data (snapshots, extractions, source objects and
        relationships) is kept exactly as Purview reported it. Nothing is vacuumed:
        older Delta versions keep the earlier rows until the tables are vacuumed
        under your data-retention policy. Object IDs stay clear for matching.

        Parameters
        ----------
        apply : bool, default=False
            Rewrite the rows; by default only count them.

        Returns
        -------
        dict
            ``applied``, ``rows`` (``{collection: count}``), ``total`` and ``message``.
        """

        import time

        state = self._require_connected()
        migration_id = state.migration["migration_id"]
        if self._rekey_tenant_ids(state):
            if not self._try_save("The re-keyed records"):
                raise MigrationBlockedError(self.persistence_error)
        transform = contract.scrub_tenant_record
        if not apply:
            rows = self.store.rewrite_history(migration_id, transform, apply=False)
            total = sum(rows.values())
            return {
                "applied": False,
                "rows": rows,
                "total": total,
                "message": (
                    f"Dry run: {total:,} saved row(s) hold a tenant ID in clear; "
                    "nothing was changed. Run scrub_tenant_ids(apply=True) to rewrite "
                    "them."
                    if total
                    else "No saved row holds a tenant ID in clear; nothing to do."
                ),
            }
        owner = f"scrub|{self.session_id}"
        now = time.time()
        busy = [
            lease
            for lease in self.store.leases(migration_id)
            if lease.get("owner") != owner and float(lease.get("expires_at") or 0) > now
        ]
        if busy:
            raise MigrationBlockedError(
                "Another session holds the migration's lease (for example a running "
                f"execution by {busy[0].get('actor') or 'someone'}); nothing was "
                "rewritten. Try again when it is done."
            )
        try:
            lease = self.store.claim(
                migration_id, self.SCRUB_LEASE, owner, self._actor_name(), 1800
            )
        except LeaseUnavailableError as exc:
            raise MigrationBlockedError(
                "The migration's exclusive lease could not be established "
                f"({safe_detail(str(exc), 300)}); nothing was rewritten. Run it in a Fabric "
                "notebook that can write to the migration state's lakehouse."
            ) from exc
        if lease.get("owner") != owner:
            raise MigrationBlockedError(
                f"{lease.get('actor') or 'Another session'} is already rewriting the "
                "saved state; nothing was rewritten."
            )
        try:
            rows = self.store.rewrite_history(migration_id, transform, apply=True)
        finally:
            self.store.release(migration_id, self.SCRUB_LEASE, owner)
        # Earlier revisions this session holds are saved with the next save by
        # stores that rewrite whole documents: they are scrubbed too.
        for name, records in state.superseded.items():
            state.superseded[name] = [transform(name, r) or r for r in records]
        total = sum(rows.values())
        self._event("tenant_ids_scrubbed", {"rows": rows, "total": total})
        self._try_save("The scrub record")
        self.read_cache.invalidate()
        self._plan_cache = None
        self._held_plan = None
        self._plan_indexes, self._held_plans, self._saved_ops = {}, set(), None
        return {
            "applied": True,
            "rows": rows,
            "total": total,
            "message": (
                f"{total:,} saved row(s) were rewritten with keys. Older Delta versions "
                "of the tables keep the earlier rows until the tables are vacuumed "
                "(VACUUM) under your data-retention policy; this tool never vacuums."
            ),
        }

    @staticmethod
    def _rekey_tenant_ids(state: contract.MigrationState) -> int:
        """Put again, as a new revision with keys, every loaded record (other than
        source data) that still holds a tenant ID in clear; how many."""

        count = 0
        pending = set(state.pending_collections())
        for name in contract.COLLECTIONS:
            if name in contract.SOURCE_COLLECTIONS or name in pending:
                continue
            for record in list(state.collections[name].values()):
                if contract.has_clear_tenant_id(record):
                    state.put(name, record)
                    count += 1
        if pending:
            # Collections still being read are re-keyed when they arrive (saved with
            # the next save).

            def rekey(name: str) -> None:
                for record in list(state.collections[name].values()):
                    if contract.has_clear_tenant_id(record):
                        state.put(name, record)

            state.on_resolve = rekey
        return count

    def use_purview_token_provider(self, provider: Callable[..., str]) -> None:
        """Read Purview with another token source (kept in memory only); reconnect after."""

        self.token_provider = provider
        self.client.token_provider = provider
        self._share_graph_credential(provider)

    def _share_graph_credential(self, provider: Any) -> None:
        """Entra groups (FR-88) are looked up with the Purview sign-in when Semantic
        Link Labs has no service principal for Microsoft Graph."""

        use = getattr(self.fabric, "use_graph_credential", None)
        if callable(use):
            kind = (
                "notebook identity"
                if getattr(provider, "notebook_identity", False)
                else getattr(provider, "description", None)
            )
            use(getattr(provider, "credential", None), kind)

    def _require_connected(self) -> contract.MigrationState:
        if self.blocked_reason:
            raise MigrationBlockedError(self.blocked_reason)
        if self.state is None:
            raise MigrationBlockedError(
                f"Not connected to a migration yet. {self.connect_hint}"
            )
        if getattr(self.state, "policy_overlay", None) is None:
            # The policy's derived decisions, read by Decisions (AC-92.4).
            self.state.policy_overlay = getattr(self, "_policy_overlay", None) or {}
        return self.state

    def _state_read_problem(self, exc: BaseException) -> str:
        """Why the saved migration state could not be read, and what to do."""

        from sempy_labs.migration._purview_to_fabric._state import classify_read_error

        where = f"The migration state in the {self.store.description}"
        detail = f"({type(exc).__name__}: {safe_detail(str(exc), 200)})"
        kind = classify_read_error(exc)
        if kind == "feature":
            return (
                f"{where} uses a Delta table feature that the reader in this environment "
                f"does not support {detail}. Tables written by Fabric Spark use deletion "
                'vectors: install a current deltalake (pip install -U "deltalake>=1.6") '
                "or open the migration in a Fabric notebook. Your access was not the problem."
            )
        if kind == "package":
            return f"{where} cannot be read: a package is missing {detail}."
        if kind == "access":
            # AC-47.1: the storage itself decides who may read the migration state.
            return (
                f"{where} cannot be read with your access {detail}. Storage permissions "
                "decide who may read it; ask its owner for access."
            )
        return (
            f"{where} could not be read {detail}. Check that the lakehouse is "
            "available and try again."
        )

    def _require_source(self, what: str) -> None:
        """Operations that need a current Purview read stay blocked without it (AC-45.3)."""

        if not self.source_available:
            raise MigrationBlockedError(
                f"{what} needs a current Purview read, which your identity cannot perform. "
                f"{self.purview_hint} Saved work stays available meanwhile."
            )

    def _try_save(self, what: str) -> bool:
        """Save the state; on failure record why later mutations are blocked (AC-47.3).

        Inside :meth:`one_save` the records stay pending and are saved at its end.
        """

        if self._saving_later:
            return True
        try:
            self.store.save(self._require_connected())
            return True
        except MigrationBlockedError:
            raise
        except Exception as exc:
            self.persistence_error = (
                f"{what} could not be saved to the {self.store.description} "
                f"({type(exc).__name__}); your access may not allow updates, so "
                "decisions, approvals and execution are blocked in this session."
            )
            return False

    def _stage(self, text: str) -> None:
        """Tell :attr:`progress` which stage of a step runs now."""

        report = self.progress
        if report is not None:
            try:
                report(text)
            except Exception:
                pass

    @contextlib.contextmanager
    def one_save(self, what: str):
        """Save everything recorded inside the block (decisions, the revised plan, events)
        in one store save at its end.

        Each save of a Delta store commits one or more tables; a decision used to save
        three to five times. The records are saved even when the block raises; when
        they cannot be saved, later mutations are blocked (AC-47.3) and
        :class:`MigrationBlockedError` is raised.
        """

        if self._saving_later:
            yield  # already inside one: saved by the outermost block
            return
        state = self._require_connected()
        self._saving_later = True
        failed = None
        try:
            yield
        finally:
            self._saving_later = False
            try:
                self._stage("Saving to the migration state")
                self.store.save(state)
            except Exception as exc:
                self.persistence_error = (
                    f"{what} could not be saved to the {self.store.description} "
                    f"({type(exc).__name__}); your access may not allow updates, so "
                    "decisions, approvals and execution are blocked in this session."
                )
                failed = exc
        if failed is not None:
            raise MigrationBlockedError(self.persistence_error) from failed

    def _event(self, kind: str, properties: Dict[str, Any]) -> None:
        state = self.state
        if state is None or state.migration is None:
            return
        if self.provenance:
            properties = dict(properties, via=self.provenance)
        state.put(
            "events",
            contract.make_event(
                state.migration["migration_id"], kind, self._actor_name(), properties
            ),
        )

    # ------------------------------------------------------------------
    # FR-02 Preflight
    # ------------------------------------------------------------------
    @_timed("preflight")
    def preflight(self) -> Dict[str, Any]:
        """Report the permissions and prerequisites of each proposed operation."""

        self._require_connected()
        self.preflight_result = run_preflight(
            self.fabric, self.connection.get("workspace_id"), self.source.experiences
        )
        checks = [
            {k: c[k] for k in ("operation", "result")}
            for c in self.preflight_result["checks"]
        ]
        state = self.state
        identity = self._actor_identity()
        subject = (
            contract.key_identity_subject(
                f"visit|{identity.get('tenant_id')}|{identity['object_id']}"
            )
            if state is not None and identity.get("object_id")
            else None
        )
        if subject is not None:
            # This person's last preflight result, kept as a small decision (the
            # history is read in the background when a migration opens): the same
            # result is not recorded again (each save is a Delta commit).
            last = Decisions(state, policy=False).get(subject, "preflight")
            digest = contract.payload_hash(checks)[:16]
            if isinstance(last, dict) and last.get("checks") == digest:
                return self.preflight_result
            state.put(
                "decisions",
                dict(
                    contract.make_decision(
                        state.migration["migration_id"],
                        None,
                        subject,
                        "preflight",
                        {"value": {"checks": digest}},
                        self._actor_name(),
                        reason="Preflight result",
                    ),
                    based_on=None,
                ),
            )
        self._event("preflight", {"checks": checks})
        self._try_save("The preflight result")
        return self.preflight_result

    # ------------------------------------------------------------------
    # FR-04 / FR-05 Inventory
    # ------------------------------------------------------------------
    def inventory(
        self,
        progress: Optional[ProgressCallback] = None,
        activity: Optional[Callable[[Dict[str, Any]], None]] = None,
        resume: bool = True,
    ) -> Dict[str, Any]:
        """Inventory accessible Purview metadata into a new snapshot.

        Progress is checkpointed after every entity, and the asset details of the
        Data Map are saved in steps while they are read, so an interrupted
        inventory reopens as an in-progress snapshot whose completed scopes are
        distinguishable from a completed snapshot (AC-04.3). With ``resume`` (the
        default) the next inventory continues that snapshot: completed scopes and
        saved asset details are not read again.

        ``activity(detail)`` receives what is being done right now: ``phase``,
        ``done``, ``total`` (None while unknown), ``unit``, ``scope`` and
        ``step``/``steps``, plus ``resumed`` (asset details already saved).
        """

        state = self._require_connected()
        self._require_source("An inventory")
        migration_id = state.migration["migration_id"]
        previous = state.latest_snapshot(completed_only=True)
        latest = state.latest_snapshot()

        def report(**detail):
            if activity is not None:
                activity(detail)

        entities = self.source.entities()
        total = len(entities)
        done: Dict[str, Dict[str, Any]] = {}
        in_progress: Optional[Dict[str, Any]] = None
        if (
            resume
            and latest is not None
            and latest.get("status") == contract.SNAPSHOT_IN_PROGRESS
        ):
            snapshot = latest
            snapshot_id = snapshot["snapshot_id"]
            for record in state.records("extractions", snapshot_id=snapshot_id):
                if record.get("status") == contract.EXTRACTION_IN_PROGRESS:
                    in_progress = record
                else:
                    done[record["entity"]] = record
            self._restore_source(state, snapshot_id, done, in_progress)
            snapshot = state.update(
                "snapshots",
                snapshot_id,
                resumed=list(snapshot.get("resumed") or [])
                + [{"at": contract.utc_now(), "actor": self._actor_name()}],
            )
            self._event(
                "inventory_resumed",
                {
                    "snapshot_id": snapshot_id,
                    "scopes_done": sorted(done),
                    "saved_details": len(self.source.resume_ids),
                },
            )
        else:
            snapshot = state.put(
                "snapshots",
                contract.make_snapshot(
                    migration_id,
                    self._actor_name(),
                    {
                        "purview_account": self.purview_account,
                        "experiences": {
                            k: v.get("state")
                            for k, v in self.source.experiences.items()
                        },
                    },
                ),
            )
            snapshot_id = snapshot["snapshot_id"]
        report(
            phase="Saving the new snapshot",
            scope=None,
            step=len(done),
            steps=total,
            resumed=len(self.source.resume_ids),
            scopes_done=len(done),
        )
        self.store.save(state)
        self._last_inventory_save = time.monotonic()

        try:
            self._read_scopes(state, snapshot_id, entities, done, progress, report)
        except BaseException:
            # Interrupted or failed: keep what was read, so the next inventory resumes.
            try:
                self.store.save(state)
            except Exception:
                pass
            raise
        for result in self.source.not_extracted():
            self._record_extraction(state, snapshot_id, result)

        report(phase="Summarizing", scope=None, step=total, steps=total)
        extractions = state.records("extractions", snapshot_id=snapshot_id)
        objects = state.records("source_objects", snapshot_id=snapshot_id)
        complete = all(
            e["status"]
            in contract.COMPLETE_EXTRACTION_STATES
            + (contract.NOT_EXTRACTED, contract.SKIPPED)
            for e in extractions
        )
        counts: Dict[str, int] = {}
        for obj in objects:
            counts[obj["object_type"]] = counts.get(obj["object_type"], 0) + 1
        snapshot = state.update(
            "snapshots",
            snapshot_id,
            status=(
                contract.SNAPSHOT_COMPLETE if complete else contract.SNAPSHOT_INCOMPLETE
            ),
            completed_at=contract.utc_now(),
            counts=counts,
            relationship_count=len(
                state.records("relationships", snapshot_id=snapshot_id)
            ),
            redactions=sum(int(e.get("redactions") or 0) for e in extractions),
            source_revision=contract.payload_hash(
                sorted((o["object_key"], o["payload_hash"]) for o in objects)
            ),
            changes_since_previous=self._changes(state, previous, objects),
        )
        self._event(
            "inventory_completed" if complete else "inventory_partial",
            {"snapshot_id": snapshot_id, "counts": counts, "complete": complete},
        )
        self.store.save(state)
        if progress is not None:
            progress(total, total, "done")
        return snapshot

    def _read_scopes(self, state, snapshot_id, entities, done, progress, report):
        total = len(entities)
        for index, (entity, experience, extractor) in enumerate(entities):
            if entity in done:
                continue
            if progress is not None:
                progress(index, total, entity)
            report(phase="Reading", scope=entity, step=index, steps=total)

            def scope_activity(detail, entity=entity, index=index):
                report(scope=entity, step=index, steps=total, **detail)

            self.source.activity = scope_activity
            self.source.checkpoint = lambda batch, n, of: self._checkpoint(
                state, snapshot_id, batch, n, of
            )
            try:
                result = self.source.run(entity, experience, extractor)
            finally:
                self.source.activity = None
                self.source.checkpoint = None
            self._record_extraction(state, snapshot_id, result)
            # Scopes are saved as they finish, small ones together: each Delta write
            # costs seconds, while a small scope reads in well under one (seen live).
            if (
                result.saved
                or time.monotonic() - self._last_inventory_save
                >= self.inventory_save_seconds
            ):
                report(phase="Saving", scope=entity, step=index + 1, steps=total)
                self.store.save(state)
                self._last_inventory_save = time.monotonic()

    def interrupted_inventory(self) -> Optional[Dict[str, Any]]:
        """The in-progress snapshot an inventory would resume, with what it has saved."""

        state = self._require_connected()
        latest = state.latest_snapshot()
        if latest is None or latest.get("status") != contract.SNAPSHOT_IN_PROGRESS:
            return None
        sid = latest["snapshot_id"]
        extractions = state.records("extractions", snapshot_id=sid)
        partial = [
            e for e in extractions if e.get("status") == contract.EXTRACTION_IN_PROGRESS
        ]
        return {
            "snapshot_id": sid,
            "started_at": latest.get("started_at"),
            "actor": latest.get("actor"),
            "scopes_done": sum(
                1
                for e in extractions
                if e.get("status") != contract.EXTRACTION_IN_PROGRESS
            ),
            "scopes": len(self.source.entities()),
            "details_done": (
                (partial[0].get("progress") or {}).get("done") if partial else None
            ),
            "details_total": (
                (partial[0].get("progress") or {}).get("total") if partial else None
            ),
        }

    def _restore_source(self, state, snapshot_id, done, in_progress) -> None:
        """Give the source what an interrupted inventory already read."""

        objects = state.records("source_objects", snapshot_id=snapshot_id)
        data_assets = None
        if "data_assets" in done:
            data_assets = [
                o["source_id"] for o in objects if o["object_type"] == "data_asset"
            ]
        used = {
            r["to_key"].split(":", 2)[-1]
            for r in state.records("relationships", snapshot_id=snapshot_id)
            if r.get("relation") == "classified_as"
        }
        resume_ids: List[str] = []
        if in_progress is not None:
            resume_ids = [
                str(o["source_id"])
                for o in objects
                if o.get("experience") == in_progress.get("experience")
            ]
        self.source.restore(
            {entity: record.get("status") for entity, record in done.items()},
            data_assets,
            used,
            resume_ids,
        )

    def _checkpoint(
        self, state, snapshot_id: str, batch: ExtractionResult, n: int, of: int
    ) -> None:
        """Save details read so far, marking their scope as in progress."""

        self._record_rows(state, snapshot_id, batch)
        record_id = f"{snapshot_id}|{batch.entity}"
        current = state.get("extractions", record_id) or {}
        saved = int(current.get("row_count") or 0) + len(batch.objects)
        state.put(
            "extractions",
            dict(
                contract.make_extraction(
                    snapshot_id,
                    batch.entity,
                    batch.experience,
                    contract.EXTRACTION_IN_PROGRESS,
                    row_count=saved,
                    detail=f"In progress: {n} of {of} asset details read.",
                ),
                progress={"done": n, "total": of},
                redactions=int(current.get("redactions") or 0) + batch.redactions,
            ),
        )
        self.store.save(state)
        self._last_inventory_save = time.monotonic()

    @staticmethod
    def _record_rows(
        state: contract.MigrationState, snapshot_id: str, result: ExtractionResult
    ) -> None:
        for obj in result.objects:
            parent_key = (
                contract.object_key(result.experience, obj.parent[0], obj.parent[1])
                if obj.parent
                else None
            )
            state.put(
                "source_objects",
                contract.make_source_object(
                    snapshot_id,
                    result.experience,
                    obj.object_type,
                    obj.source_id,
                    obj.name,
                    obj.payload,
                    source_type=obj.source_type,
                    qualified_name=obj.qualified_name,
                    parent_key=parent_key,
                ),
            )
        for rel in result.relationships:
            state.put(
                "relationships",
                contract.make_relationship(
                    snapshot_id,
                    contract.object_key(
                        result.experience, rel.from_ref[0], rel.from_ref[1]
                    ),
                    rel.relation,
                    contract.object_key(
                        rel.to_experience or result.experience,
                        rel.to_ref[0],
                        rel.to_ref[1],
                    ),
                    rel.properties,
                ),
            )

    @classmethod
    def _record_extraction(
        cls,
        state: contract.MigrationState,
        snapshot_id: str,
        result: ExtractionResult,
    ) -> None:
        cls._record_rows(state, snapshot_id, result)
        current = state.get("extractions", f"{snapshot_id}|{result.entity}") or {}
        state.put(
            "extractions",
            dict(
                contract.make_extraction(
                    snapshot_id,
                    result.entity,
                    result.experience,
                    result.status,
                    row_count=(len(result.objects) + result.saved)
                    or (len(result.relationships) + result.saved_relationships),
                    pages=result.pages,
                    error_class=result.error_class,
                    detail=result.detail,
                ),
                redactions=int(current.get("redactions") or 0) + result.redactions,
            ),
        )

    @staticmethod
    def _changes(
        state, previous, objects: Iterable[Dict[str, Any]]
    ) -> Optional[Dict[str, int]]:
        if previous is None:
            return None
        before = {
            o["object_key"]: o["payload_hash"]
            for o in state.records(
                "source_objects", snapshot_id=previous["snapshot_id"]
            )
        }
        after = {o["object_key"]: o["payload_hash"] for o in objects}
        return {
            "new": sum(1 for k in after if k not in before),
            "changed": sum(
                1 for k, h in after.items() if k in before and before[k] != h
            ),
            "not_seen": sum(1 for k in before if k not in after),
            "unchanged": sum(1 for k, h in after.items() if before.get(k) == h),
        }

    # ------------------------------------------------------------------
    # FR-06 Coverage, FR-35 Report
    # ------------------------------------------------------------------
    def _snapshot(self, snapshot_id: Optional[str]) -> Optional[Dict[str, Any]]:
        state = self._require_connected()
        if snapshot_id:
            return state.get("snapshots", snapshot_id)
        return state.latest_snapshot()

    @_timed("publish.coverage")
    def coverage(
        self,
        snapshot_id: Optional[str] = None,
        critical_sources: Optional[Iterable[str]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Coverage of a snapshot (the latest by default)."""

        state = self._require_connected()
        snapshot = self._snapshot(snapshot_id)
        if snapshot is None:
            return None
        sid = snapshot["snapshot_id"]
        versions = getattr(state, "_versions", {}) or {}
        key = (
            id(state),
            sid,
            snapshot.get("status"),
            None if critical_sources is None else tuple(sorted(critical_sources)),
            tuple(
                versions.get(c, 0)
                for c in ("source_objects", "relationships", "extractions", "decisions")
            ),
        )
        kept = getattr(self, "_coverage_kept", None)
        if kept is not None and kept[0] == key:
            # Opening the tool asked twice (the Inventory view and the report).
            return dict(kept[1])
        coverage = self._coverage_now(state, snapshot, sid, critical_sources)
        self._coverage_kept = (key, coverage)
        return dict(coverage)

    def _coverage_now(self, state, snapshot, sid, critical_sources):
        objects = state.records("source_objects", snapshot_id=sid)
        relationships = state.records("relationships", snapshot_id=sid)
        extractions = state.records("extractions", snapshot_id=sid)
        coverage = compute_coverage(
            objects,
            relationships,
            extractions,
            snapshot["status"],
            critical_sources=critical_sources,
        )
        if critical_sources is None:
            # Customer-defined critical priorities mark their sources critical (AC-06.4).
            critical = {
                subject
                for subject, value in Decisions(state).subjects("priority").items()
                if isinstance(value, dict) and value.get("level") == "critical"
            }
            sources = {
                a["source"] for a in coverage["assets"] if a["object_key"] in critical
            }
            if sources:
                coverage = compute_coverage(
                    objects,
                    relationships,
                    extractions,
                    snapshot["status"],
                    critical_sources=sources,
                )
        coverage["snapshot_id"] = sid
        coverage["snapshot_status"] = snapshot["status"]
        return coverage

    @_timed("publish.report")
    def report(self, snapshot_id: Optional[str] = None) -> Dict[str, Any]:
        """A readable report of progress, gaps and recovery actions (FR-35)."""

        state = self._require_connected()
        snapshot = self._snapshot(snapshot_id)
        return build_report(
            state,
            self.connection,
            snapshot,
            self.coverage(snapshot["snapshot_id"]) if snapshot else None,
            self.preflight_result,
        )

    # ------------------------------------------------------------------
    # FR-07 / FR-08 Matching
    # ------------------------------------------------------------------
    def _actor_decisions(self) -> Decisions:
        return Decisions(self._require_connected())

    @_timed("plan.matches")
    def matches(self) -> List[Dict[str, Any]]:
        """Match the latest snapshot's assets to Fabric items (stable identities only)."""

        state = self._require_connected()
        snapshot = state.latest_snapshot()
        if snapshot is None:
            return []
        sid = snapshot["snapshot_id"]
        assets = canonical_assets(
            state.records("source_objects", snapshot_id=sid),
            state.records("relationships", snapshot_id=sid),
        )
        chosen = {
            k: {"value": v}
            for k, v in self._actor_decisions().subjects("match").items()
        }
        results = match_assets(assets, self._planning_fabric, chosen)
        self._apply_landings(results, {a["object_key"]: a for a in assets})
        return results

    def _latest_landing_tasks(self) -> Dict[str, Dict[str, Any]]:
        """The applied generation of each landing operation, by base operation ID.

        An unfinished later generation (for example a blocked table-scope change)
        does not hide the landing that is in place.
        """

        chains: Dict[str, List[Tuple[int, Dict[str, Any]]]] = {}
        for task in self._require_connected().records("tasks"):
            base, generation = split_generation(task["task_id"])
            if base.startswith(("mirror|", "mirror_start|", "shortcut|")):
                chains.setdefault(base, []).append((generation, task))
        result = {}
        for base, chain in chains.items():
            applied = latest_applied([t for _, t in sorted(chain, key=lambda e: e[0])])
            if applied is not None:
                result[base] = applied
        return result

    def _apply_landings(self, results, assets) -> None:
        """Assets a mirror of this migration represents are matched to it once its
        identity is verified; until then dependent work waits (AC-24.2, AC-15.1).

        Tables inside one mirrored database are not item-equivalent, so their
        values are never applied to the database item (AC-08.2).
        """

        landed: Dict[str, Dict[str, Any]] = {}
        for base, task in self._latest_landing_tasks().items():
            target = applied_target(task)
            if (
                not base.startswith("mirror|")
                or task.get("status") != contract.APPLIED
                or target is None
                or not target["destination"].get("item_id")
            ):
                continue
            for key in (task.get("scope") or {}).get("source_keys") or []:
                landed[key] = target["destination"]
        for result in results:
            destination = landed.get(result["source_key"])
            if destination is None or result["status"] == MATCHED:
                continue
            try:
                item = self._planning_fabric.get_item(
                    destination["workspace_id"], destination["item_id"]
                )
            except FabricOperationError:
                item = None
            source_type = normalize_type(
                (assets.get(result["source_key"]) or {}).get("source_type")
            )
            result["landed"] = True
            if item is None:
                result.update(
                    status=UNVERIFIED,
                    detail="Landing in progress: the mirror's identity is not verified "
                    "yet, so associations wait.",
                )
                continue
            result.update(
                status=MATCHED,
                item=dict(item, workspaceId=destination["workspace_id"]),
                item_level=source_type.endswith(("_db", "_database")),
                basis="landed by this migration",
                detail=None,
            )

    # ------------------------------------------------------------------
    # FR-24 Landing readiness
    # ------------------------------------------------------------------
    def landing_readiness(self) -> List[Dict[str, Any]]:
        """Readiness of every landing, reported separately from its creation.

        A created mirror is not ready until its tables replicate, and a Tables
        shortcut is not ready until its table is discovered (AC-24.1, AC-24.2).
        Each result is recorded on its operation so the report shows created
        resources together with failed readiness (AC-24.3).
        """

        state = self._require_connected()
        rows = []
        for base, task in sorted(self._latest_landing_tasks().items()):
            target = applied_target(task)
            if task.get("status") != contract.APPLIED or target is None:
                continue
            destination = target["destination"]
            if base.startswith("mirror|"):
                start = state.get("tasks", "mirror_start|" + base.split("|", 1)[1])
                readiness = mirror_readiness(
                    self.fabric,
                    destination["workspace_id"],
                    destination["item_id"],
                    started=(start or {}).get("status") == contract.APPLIED,
                    source_identity=source_identity_server(base),
                )
            elif base.startswith("shortcut|"):
                readiness = shortcut_readiness(self.fabric, destination)
            else:
                continue
            readiness["checked_at"] = contract.utc_now()
            state.update("tasks", task["task_id"], readiness=readiness)
            rows.append(
                {
                    "task_id": task["task_id"],
                    "title": task.get("title"),
                    "created": (task.get("result") or {}).get("id"),
                    **readiness,
                }
            )
        self._event(
            "landing_readiness",
            {"landings": len(rows), "ready": sum(r["state"] == "ready" for r in rows)},
        )
        self._try_save("The landing readiness")
        return rows

    # ------------------------------------------------------------------
    # FR-09 / FR-10 Plan and edits
    # ------------------------------------------------------------------
    def _plans_of(self, kind: str) -> List[Dict[str, Any]]:
        return [
            p
            for p in self._require_connected().records("plans")
            if p.get("kind", "migration") == kind
        ]

    @staticmethod
    def _newest(plans: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        # Two sessions revising at the same moment can write the same revision
        # number under distinct plan IDs; the later one is the latest.
        return (
            max(
                plans,
                key=lambda p: (p["revision"], p.get("created_at") or "", p["plan_id"]),
            )
            if plans
            else None
        )

    def latest_plan(self) -> Optional[Dict[str, Any]]:
        """The latest plan revision's record (its operations: :meth:`saved_operations`)."""

        return self._newest(self._plans_of("migration"))

    # -- plan storage (contract version 2) ------------------------------------
    def _plan_rows(
        self, chain: List[Dict[str, Any]], op_ids: Optional[List[str]] = None
    ) -> List[Dict[str, Any]]:
        """Rows of the revisions in ``chain``: from memory for revisions this session
        holds, from the store (only those revisions, and operations) otherwise."""

        state = self._require_connected()
        held = {h["plan_id"] for h in chain if h["plan_id"] in self._held_plans}
        wanted = None if op_ids is None else set(op_ids)
        rows = [
            r
            for r in state.records("plan_operations")
            if r["plan_id"] in held and (wanted is None or r["op_id"] in wanted)
        ]
        missing = [h["plan_id"] for h in chain if h["plan_id"] not in held]
        if missing:
            rows += self.store.load_plan_operations(
                state.migration["migration_id"], missing, op_ids
            )
        return rows

    def _chain(self, plan: Dict[str, Any]) -> List[Dict[str, Any]]:
        if plan_storage.storage(plan).get("format") != contract.PLAN_STORAGE_FORMAT:
            raise plan_storage.PlanStorageError(
                f"The operations of plan revision {plan.get('revision')} were kept only "
                "in the state before its upgrade to contract version "
                f"{contract.CONTRACT_VERSION}."
            )
        headers = {p["plan_id"]: p for p in self._require_connected().records("plans")}
        return plan_storage.chain_of(plan, headers)

    def saved_operations(
        self,
        op_ids: Optional[Iterable[str]] = None,
        plan: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """Operations of a saved plan revision, read back without planning.

        Parameters
        ----------
        op_ids : typing.Iterable[str], default=None
            Read only these operations (only their rows are read from the store).
            By default every operation of the revision is read, in plan order.
        plan : dict, default=None
            The plan record (default: the latest plan).

        Returns
        -------
        list | dict
            Every operation in order, or ``{op_id: operation}`` for ``op_ids``
            (operations not in the revision are left out).

        Raises
        ------
        PlanStorageError
            When the saved rows do not make up the revision exactly.
        """

        plan = plan or self.latest_plan()
        if plan is None:
            return [] if op_ids is None else {}
        if op_ids is not None:
            op_ids = list(op_ids)
            if "operations" in plan:
                wanted = set(op_ids)
                return {
                    o["op_id"]: o for o in plan["operations"] if o["op_id"] in wanted
                }
            chain = self._chain(plan)
            return plan_storage.pick(
                plan, chain, self._plan_rows(chain, op_ids), op_ids
            )
        if "operations" in plan:
            operations = plan["operations"]
        elif self._saved_ops is not None and self._saved_ops[0] == plan["plan_id"]:
            operations = self._saved_ops[1]
        else:
            chain = self._chain(plan)
            operations = plan_storage.assemble(plan, chain, self._plan_rows(chain))
            self._saved_ops = (plan["plan_id"], operations)
        self._remember_groups(operations)
        return operations

    def _remember_groups(self, operations: List[Dict[str, Any]]) -> None:
        """Keep the Entra groups a plan resolved for domain roles (see
        CachedReadsFabric.find_groups)."""

        remembered = getattr(self._planning_fabric, "remembered_groups", None)
        if remembered is None:
            return
        for op in operations:
            if op.get("kind") not in (
                "assign_domain_role",
                "assign_workspace_role",
                "set_domain_certifiers",
            ):
                continue
            for principal in (
                (op.get("after") or {}).get("principals")
                if isinstance(op.get("after"), dict)
                else None
            ) or []:
                if (
                    isinstance(principal, dict)
                    and principal.get("type") == "Group"
                    and principal.get("id")
                    and principal.get("name")
                ):
                    remembered[str(principal["name"]).casefold()] = {
                        "id": principal["id"],
                        "name": principal["name"],
                    }

    saved_plan_rejected: Optional[str] = None
    saved_plan_diagnostics: List[str] = []
    saved_plan_facts_unread: List[str] = []

    @_timed("plan.load_saved")
    def _planned_from_another_view(
        self, state: contract.MigrationState, latest: Dict[str, Any]
    ) -> bool:
        """Whether ``latest`` was planned by someone other than this actor while this
        actor owns the migration. What a plan contains depends on what its planner
        could read; a person handed work keeps using the owner's revision (checked
        again for them, see :meth:`_recheck_for_actor`)."""

        by = str(latest.get("created_by") or "")
        me = self._actor_name()
        if not by or not me or by.casefold() == str(me).casefold():
            return False
        from sempy_labs.migration._purview_to_fabric._proposals import is_owner

        try:
            return is_owner(state, self._actor_identity())
        except Exception:  # noqa: BLE001 - unknown actor: use the saved plan
            return False

    def saved_plan(self, hold: bool = False) -> Optional[Dict[str, Any]]:
        """The latest saved plan, read back without planning, when it still describes
        the current inventory and no decision or task changed since; else None.

        With an adopted policy, its derived decisions are not stored: after a kernel
        restart they are evaluated again, in memory, over the saved operations (Fabric
        is read, Purview is not, nothing is written). The saved plan is used only when
        that gives exactly the decisions it was planned with.

        It has no asset matches (planning computes them); reading operations,
        approvals and tasks is what it is for. With ``hold`` it becomes the plan this
        session holds (see :meth:`held_plan`), so views show it without planning.
        """

        state = self._require_connected()
        snapshot = state.latest_snapshot()
        latest = self.latest_plan()
        asked = (
            (latest or {}).get("plan_id"),
            (snapshot or {}).get("snapshot_id"),
            self._plan_inputs(state),
        )

        def rejected(reason: str) -> None:
            # Why the saved plan was not used, for support (see _timings.report()).
            # Asked again for the same revision and inputs (Home, then Decide), the
            # answer is the same: nothing is read or evaluated again.
            self.saved_plan_rejected = reason
            self._saved_rejected = (asked, reason)
            timings.note(f"plan.saved_rejected:{reason}")
            return None

        before = getattr(self, "_saved_rejected", None)
        if before is not None and before[0] == asked:
            return rejected(before[1])
        if snapshot is None:
            return rejected("no_inventory")
        if latest is None:
            return rejected("no_saved_plan")
        if latest.get("snapshot_id") != snapshot["snapshot_id"]:
            return rejected("new_inventory")
        if not plan_storage.is_stored(latest):
            return rejected("not_stored")
        if self._planned_from_another_view(state, latest):
            # Built from another person's reads (a receiver's run re-plans with what
            # they can read: other domains, other connections). The owner's view is
            # planned from the owner's reads, so counts agree with what they saw.
            return rejected("planned_by_another_identity")
        held = self._held_plan
        if (
            held is not None
            and held[0].get("plan_id") == latest["plan_id"]
            and held[1] == self._plan_inputs(state)
            and held[2] == snapshot["snapshot_id"]
        ):
            # Already read and held by this session (Home read it): not read again.
            self.saved_plan_rejected = None
            return held[0]
        restore = (
            latest.get("inputs") != self._plan_inputs(state)
            and not getattr(state, "policy_overlay", None)
            and self.policy_value() is not None
        )
        if latest.get("inputs") != self._plan_inputs(state) and not restore:
            # planned from other decisions or task outcomes
            return rejected("decisions_or_tasks_changed")
        try:
            operations = self.saved_operations(plan=latest)
        except plan_storage.PlanStorageError:
            return rejected("rows_unreadable")
        self._saved_checked = (latest["plan_id"], operations)
        if restore:
            try:
                self._restore_policy(state, operations)
            except Exception:  # noqa: BLE001 - unreadable Fabric: plan as usual
                self._clear_policy_overlay(state)
                return rejected("policy_facts_unreadable")
            failed = {
                k: v
                for k, v in self._policy_read_failures.items()
                if k in (self._policy_reads or {})
            }
            if latest.get("inputs") != self._plan_inputs(state) and failed:
                # Facts the rules need cannot be read now (for example throttled admin
                # reads): the decisions the revision was planned with stand, rather
                # than a plan built from unknown facts replacing it.
                kept = self._overlay_from_saved(latest)
                if kept is not None:
                    self._policy_overlay = kept
                    state.policy_overlay = kept
                    if latest.get("inputs") == self._plan_inputs(state):
                        timings.note(
                            "plan.saved_policy_kept:" + ",".join(sorted(failed))
                        )
                        self.saved_plan_facts_unread = sorted(failed)
            if latest.get("inputs") != self._plan_inputs(state):
                # Fabric (or the policy) changed since it was planned. The rules'
                # decisions over the saved plan are kept: the plan built next starts
                # from them (built once, not built again for them), and from the saved
                # rows as the revision it is written against (not read again).
                self.saved_plan_diagnostics = self._explain_rejection(state, latest)
                for line in self.saved_plan_diagnostics:
                    timings.message(f"saved plan not used: {line}")
                self._keep_saved_index(latest, operations)
                asked = asked[:2] + (self._plan_inputs(state),)
                return rejected(
                    "policy_facts_unreadable"
                    if failed
                    else "policy_decides_differently"
                )
        self.saved_plan_rejected = None
        operations = self._recheck_for_actor(latest, operations)
        if self._policy_eval is not None:
            policy_rules.annotate(
                operations,
                self._policy_eval,
                Decisions(state, policy=False),
                Decisions(state),
            )
        plan = dict(latest)
        plan["permissions_for"] = self._permissions_key()
        plan["operations"] = operations
        plan["deferred"] = latest.get("deferred") or []
        plan["matches"] = []
        plan["tasks"] = {t["task_id"]: t for t in state.records("tasks")}
        plan["approved"], plan["approved_now"] = self._approvals_for(plan)
        plan["source_freshness"] = self.source_freshness(snapshot)
        if hold:
            self._held_plan = (
                plan,
                self._plan_inputs(state),
                snapshot["snapshot_id"],
                state.migration["migration_id"],
            )
        return plan

    def _keep_saved_index(
        self, plan: Dict[str, Any], operations: List[Dict[str, Any]]
    ) -> None:
        """The order and hashes of a saved revision just read (its rows were checked
        against their hashes), so the next revision is written against it without
        reading its index again."""

        try:
            chain = [h["plan_id"] for h in self._chain(plan)]
            self._plan_indexes[plan.get("kind", "migration")] = plan_storage.PlanIndex(
                plan,
                chain,
                [op["op_id"] for op in operations],
                {op["op_id"]: plan_storage.op_hash(op) for op in operations},
            )
        except Exception:  # noqa: BLE001 - read as usual
            pass

    def plan_from_saved(
        self, progress: Optional[Callable[[str], None]] = None
    ) -> Dict[str, Any]:
        """The saved plan when it is current, else a plan built from the reads made
        while checking it (moments ago: Fabric did not change) and from the policy's
        decisions over it. Pending approvals from any actor prevent an automatic
        rebuild; an explicit refresh is required. Automatic revisions retain a
        bounded change summary for Overview and History."""

        plan = self.saved_plan(hold=True)
        if plan is not None:
            return plan
        latest = self.latest_plan()
        checked = getattr(self, "_saved_checked", None)
        previous = (
            checked[1]
            if latest and checked and checked[0] == latest["plan_id"]
            else self.saved_operations(plan=latest) if latest else []
        )
        approvals = {}
        for approval in sorted(
            self.state.records("approvals"), key=lambda a: a.get("approved_at") or ""
        ):
            for op_id, fingerprint in approval["operations"].items():
                key = (approval.get("actor"), op_id)
                if approval.get("revoked"):
                    approvals.pop(key, None)
                else:
                    approvals[key] = fingerprint
        pending = {
            (op["op_id"], approval_key(op))
            for op in previous
            if (self.state.get("tasks", op["op_id"]) or {}).get("status")
            != contract.APPLIED
        }
        if any((op_id, fp) in pending for (_, op_id), fp in approvals.items()):
            raise MigrationBlockedError(
                "The saved plan has approved work. It was not updated automatically. "
                "Review it and use Refresh plan explicitly; changed work will need "
                "approval again. Nothing has been written to Fabric."
            )
        reason = self.saved_plan_rejected
        with self._reusing_reads():
            plan = self.plan(progress=progress)
        if latest and plan["plan_id"] != latest["plan_id"]:
            before = {op["op_id"]: op for op in previous}
            after = {op["op_id"]: op for op in plan["operations"]}
            changed = [
                op_id
                for op_id in sorted(before.keys() | after.keys())
                if op_id not in before
                or op_id not in after
                or plan_storage.op_hash(before[op_id])
                != plan_storage.op_hash(after[op_id])
            ]
            update = {
                "from_revision": latest["revision"],
                "revision": plan["revision"],
                "reason": reason,
                "changed": len(changed),
                "before": len(previous),
                "after": len(after),
                "items": [
                    {
                        "title": (after.get(key) or before[key]).get("title", "Change"),
                        "change": (
                            "Added"
                            if key not in before
                            else "Removed" if key not in after else "Updated"
                        ),
                        "before": (before.get(key) or {}).get("status", "not planned"),
                        "after": (after.get(key) or {}).get("status", "not planned"),
                    }
                    for key in changed[:20]
                ],
            }
            self.state.update("plans", plan["plan_id"], automatic_update=update)
            plan["automatic_update"] = update
            if not self._try_save("The automatic plan update summary"):
                raise MigrationBlockedError(self.persistence_error)
        return plan

    def _restore_policy(
        self, state: contract.MigrationState, operations: List[Dict[str, Any]]
    ) -> None:
        """The policy's derived decisions over saved operations, in memory only. The
        Fabric reads it needs are kept for the session's next plan (a connection
        starts without any)."""

        planner = self._policy_planner(state)
        if self._policy_reads is None:
            self._policy_reads = {}
        evaluation = self._evaluate_policy(state, planner, operations)
        overlay = evaluation.overlay if evaluation is not None else {}
        self._policy_eval = evaluation
        self._policy_overlay = overlay
        state.policy_overlay = overlay

    def _clear_policy_overlay(self, state: contract.MigrationState) -> None:
        self._policy_eval = None
        self._policy_overlay = {}
        state.policy_overlay = {}

    def _plan_basis(self, state: contract.MigrationState) -> Dict[str, Any]:
        """What a plan revision records about what it was planned from: the inputs
        digest, its parts, the policy's decisions and what their facts were read from
        (so a later check that decides differently can say exactly why)."""

        overlay = getattr(state, "policy_overlay", None) or {}
        return {
            "inputs": self._plan_inputs(state),
            # Whose permissions its changes were checked with (see _recheck_for_actor).
            "permissions_for": getattr(self, "permissions_for", None)
            or self._permissions_key(),
            "inputs_parts": self._plan_input_parts(state),
            "policy_decisions": {
                f"{subject}\x1f{aspect}": [
                    r["provenance"]["policy"]["rule"],
                    r["destination"]["value"],
                ]
                for (subject, aspect), r in sorted(overlay.items())
            },
            "policy_reads": self._policy_reads_summary(),
        }

    @staticmethod
    def _plan_input_parts(state: contract.MigrationState) -> Dict[str, Any]:
        decisions = sorted(
            [d["record_id"], d.get("revision")]
            for d in state.records("decisions")
            if d.get("choice") not in incremental.NO_PLAN_EFFECT
            or d.get("choice") in incremental.POLICY_ASPECTS
        )
        return {
            "decisions": contract.payload_hash(decisions)[:16],
            "decision_ids": decisions,
            "tasks": contract.payload_hash(incremental.tasks_key(state))[:16],
            "policy": contract.payload_hash(
                sorted(
                    r["decision_id"]
                    for r in (getattr(state, "policy_overlay", None) or {}).values()
                )
            )[:16],
        }

    def _explain_rejection(
        self, state: contract.MigrationState, plan: Dict[str, Any]
    ) -> List[str]:
        """Why a saved revision's inputs differ now: which part (decisions, task
        outcomes, the policy's decisions), the first operations the policy decides
        differently (before and after, with the facts that matched now), and which
        Fabric reads differ. Logged at INFO and kept in the action's timings."""

        lines: List[str] = []
        before = plan.get("inputs_parts") or {}
        now = self._plan_input_parts(state)
        if not before:
            lines.append(
                "the saved revision predates recorded plan inputs (saved by an earlier "
                "version); it is planned once and then compared exactly"
            )
            return lines
        for part in ("decisions", "tasks", "policy"):
            if before.get(part) != now.get(part):
                timings.note(f"plan.saved_differs:{part}")
                lines.append(f"{part} differ")
        if before.get("decisions") != now.get("decisions"):
            old = {tuple(x) for x in before.get("decision_ids") or []}
            new = {tuple(x) for x in now.get("decision_ids") or []}
            lines.append(
                f"decisions only in the saved revision: {sorted(old - new)[:5]}; "
                f"only now: {sorted(new - old)[:5]}"
            )
        stored = plan.get("policy_decisions")
        if before.get("policy") != now.get("policy") and stored is not None:
            current = {
                f"{subject}\x1f{aspect}": [
                    r["provenance"]["policy"]["rule"],
                    r["destination"]["value"],
                ]
                for (subject, aspect), r in (
                    getattr(state, "policy_overlay", None) or {}
                ).items()
            }
            keys = sorted(set(stored) | set(current))
            differing = [
                k
                for k in keys
                if contract.canonical_json(stored.get(k))
                != contract.canonical_json(current.get(k))
            ]
            lines.append(f"{len(differing):,} policy decision(s) differ")
            outcomes = getattr(self._policy_eval, "outcomes", {}) or {}
            for key in differing[:5]:
                subject, _, aspect = key.partition("\x1f")
                matched = (outcomes.get(subject) or {}).get("matched")
                lines.append(
                    f"  {subject} [{aspect}]: saved {safe_detail(contract.canonical_json(stored.get(key)), 160)}"
                    f" -> now {safe_detail(contract.canonical_json(current.get(key)), 160)}"
                    + (f"; facts now {matched}" if matched else "")
                )
            reads_before = plan.get("policy_reads") or {}
            reads_now = self._policy_reads_summary()
            for name in sorted(set(reads_before) | set(reads_now)):
                if reads_before.get(name) != reads_now.get(name):
                    lines.append(
                        f"  Fabric read '{name}': saved {reads_before.get(name)} -> "
                        f"now {reads_now.get(name)}"
                    )
        return lines

    def _overlay_from_saved(
        self, plan: Dict[str, Any]
    ) -> Optional[Dict[Tuple[str, str], Dict[str, Any]]]:
        """The policy's decisions a saved revision was planned with, as derived
        records (None when a rule they name no longer exists)."""

        stored = plan.get("policy_decisions")
        policy = self.policy()
        if stored is None or policy is None:
            return None
        rules = {r["id"]: r for r in policy.rules}
        overlay = {}
        for key, (rule_id, value) in stored.items():
            subject, _, aspect = key.partition("\x1f")
            rule = rules.get(rule_id)
            if rule is None:
                return None
            overlay[(subject, aspect)] = policy_rules.virtual_record(
                subject, aspect, value, rule, policy
            )
        return overlay

    @staticmethod
    def _plan_inputs(state: contract.MigrationState) -> str:
        """Digest of what a plan is built from besides the inventory and Fabric: the
        decisions planning reads and the task outcomes."""

        return contract.payload_hash(
            {
                "decisions": sorted(
                    [d["record_id"], d.get("revision")]
                    for d in state.records("decisions")
                    if d.get("choice") not in incremental.NO_PLAN_EFFECT
                    or d.get("choice") in incremental.POLICY_ASPECTS
                ),
                "tasks": incremental.tasks_key(state),
                "policy": sorted(
                    r["decision_id"]
                    for r in (getattr(state, "policy_overlay", None) or {}).values()
                ),
            }
        )

    def _parent_index(self, kind: str) -> Optional[plan_storage.PlanIndex]:
        """What the next revision of ``kind`` is written against (None: a base)."""

        latest = self._newest(self._plans_of(kind))
        known = self._plan_indexes.get(kind)
        if known is not None and self._require_connected().get("plans", known.plan_id):
            return known  # this session's own last revision
        if latest is None or "operations" in latest:
            return None
        try:
            chain, rows, missing = self._index_parts(latest)
            if missing:
                ahead = self._index_ahead
                self._index_ahead = None
                if ahead is not None and ahead[0] == latest["plan_id"]:
                    rows += ahead[1].result()
                else:
                    rows += self._read_index(missing)
            return plan_storage.index_of(latest, chain, rows)
        except Exception:
            return None  # write a base

    def _index_parts(self, plan: Dict[str, Any]):
        """``(chain, index rows held in memory, plan IDs whose rows are not held)``."""

        chain = self._chain(plan)
        held = {h["plan_id"] for h in chain if h["plan_id"] in self._held_plans}
        rows = [
            r
            for r in self._require_connected().records("plan_operations")
            if r["plan_id"] in held
        ]
        return chain, rows, [h["plan_id"] for h in chain if h["plan_id"] not in held]

    def _read_index(self, plan_ids: List[str]) -> List[Dict[str, Any]]:
        # Only the operation IDs, positions and hashes are read, not the operations
        # (seen in Fabric: 5.6 s for a whole plan of 8.8k operations).
        return self.store.load_plan_operation_index(
            self._require_connected().migration["migration_id"], plan_ids
        )

    def _read_index_ahead(self, plan: Dict[str, Any]) -> None:
        """Read the index of a saved plan this session did not write in the background,
        so the first decision does not wait for it (seen in Fabric: 5 s)."""

        kind = plan.get("kind", "migration")
        known = self._plan_indexes.get(kind)
        if (known is not None and known.plan_id == plan["plan_id"]) or (
            self._index_ahead is not None and self._index_ahead[0] == plan["plan_id"]
        ):
            return
        try:
            _, _, missing = self._index_parts(plan)
        except Exception:
            return
        if not missing:
            return
        pool = getattr(self, "_index_pool", None)
        if pool is None:
            pool = self._index_pool = concurrent.futures.ThreadPoolExecutor(
                1, thread_name_prefix="pv2fab-plan-index"
            )
        self._index_ahead = (plan["plan_id"], pool.submit(self._read_index, missing))

    def _adopt_plan_records(self, state: contract.MigrationState) -> None:
        """Adopt plan records other sessions saved (small), so a new revision is
        numbered after theirs."""

        try:
            saved = self.store.load_collections(
                state.migration["migration_id"], ["plans"]
            )
            state.merge_from(saved)
        except Exception:
            pass

    @_timed("plan.save")
    def _save_plan(
        self,
        state: contract.MigrationState,
        kind: str,
        record: Dict[str, Any],
        operations: List[Dict[str, Any]],
        event: str,
    ) -> Dict[str, Any]:
        """Save a plan revision: its record and the rows of the operations it changed."""

        parent = self._parent_index(kind)
        saved, index = plan_storage.write_revision(state, record, operations, parent)
        self._plan_indexes[kind] = index
        self._held_plans.add(saved["plan_id"])
        self._event(event, {"plan_id": saved["plan_id"], "operations": len(operations)})
        self._try_save("The revised plan")
        # Rows of revisions no current plan is made of stay in the store only.
        keep = set().union(*(i.chain for i in self._plan_indexes.values()))
        state.discard("plan_operations", lambda r: r["plan_id"] in keep)
        self._held_plans = {p for p in self._held_plans if p in keep} | {
            r["plan_id"] for r in state.records("plan_operations")
        }
        return saved

    @_timed("plan.full")
    def plan(self, progress: Optional[Callable[[str], None]] = None) -> Dict[str, Any]:
        """Build the current plan; a changed plan is saved as a new revision.

        Planning only reads Fabric; it never changes a destination (AC-11.1).

        Parameters
        ----------
        progress : typing.Callable, default=None
            ``progress(stage)`` is called as each planning stage starts.
        """

        def stage(text: str) -> None:
            if progress is not None:
                progress(text)

        state = self._require_connected()
        snapshot = state.latest_snapshot()
        if snapshot is None:
            raise MigrationBlockedError("Run an inventory before planning.")
        stage("Matching assets to Fabric items")
        matches = self.matches()
        stage("Planning operations and reading the destination")
        # Superseding generations read their own decisions; re-plan until the
        # mapping from base operation to generation is stable. It starts from the last
        # plan's (applied and undone work made every plan build twice).
        aliases = self._prior_aliases(snapshot["snapshot_id"])
        planner = Planner(
            state, snapshot["snapshot_id"], self._planning_fabric, matches, aliases
        )
        built = planner.build()
        for _ in range(3):
            found = generation_aliases(built["operations"])
            if found == aliases:
                break
            aliases = found
            with phase("plan.rebuild_for_generations"):
                planner = Planner(
                    state,
                    snapshot["snapshot_id"],
                    self._planning_fabric,
                    matches,
                    aliases,
                )
                built = planner.build()
        if not self._reuse_reads or self._policy_reads is None:
            self._policy_reads = {}
        # Rules decide on what this plan holds; their decisions can change what is
        # planned, so the plan follows until the policy's decisions are stable: patched
        # where the change is provably local, otherwise planned again.
        changed = self._apply_policy(
            state, planner, built["operations"], aliases, stage
        )
        operations, fingerprint = built["operations"], built["fingerprint"]
        for attempt in range(3):
            self._cache_plan(state, snapshot, planner, built, matches, aliases, stage)
            if not changed:
                break
            cache = self._plan_cache
            try:
                if cache is None:
                    raise incremental.NotLocal("no plan to patch")
                with phase("plan.patch_for_policy"):
                    post = self._post_steps(state, snapshot)
                    operations, fingerprint = incremental.patch(cache, state, post)
                    for _ in range(2):
                        if not self._apply_policy(
                            state, cache.planner, operations, aliases, stage
                        ):
                            break
                        operations, fingerprint = incremental.patch(cache, state, post)
                break
            except incremental.NotLocal:
                if attempt == 2:
                    operations, fingerprint = built["operations"], built["fingerprint"]
                    break
            with phase("plan.rebuild_for_policy"):
                planner = Planner(
                    state,
                    snapshot["snapshot_id"],
                    self._planning_fabric,
                    matches,
                    aliases,
                )
                built = planner.build()
            operations, fingerprint = built["operations"], built["fingerprint"]
            changed = self._apply_policy(
                state, planner, built["operations"], aliases, stage
            )
        self.last_plan_mode = "full"
        self.last_plan_reason = "a full plan was requested"
        return self._finish_plan(
            state,
            snapshot,
            operations,
            fingerprint,
            built["deferred"],
            matches,
            stage,
        )

    def _prior_aliases(self, snapshot_id: str) -> Dict[str, str]:
        """The generation aliases of the last plan of this snapshot (a starting point;
        planning corrects them)."""

        cache = getattr(self, "_plan_cache", None)
        if cache is not None and cache.snapshot_id == snapshot_id:
            return dict(cache.aliases or {})
        held = getattr(self, "_held_plan", None)
        if held is not None and held[2] == snapshot_id:
            return generation_aliases(held[0].get("operations") or [])
        return {}

    def _post_steps(self, state, snapshot) -> Callable[..., None]:
        def post_steps(operations, presence):
            self._annotate_permissions(operations)
            self._block_source_dependent(state, snapshot, operations)
            self._annotate_drift(state, operations, cached=presence)

        return post_steps

    def _cache_plan(
        self, state, snapshot, planner, built, matches, aliases, stage
    ) -> None:
        """Annotate a built plan with what Fabric allows and what changed there, and
        keep it as the base of incremental re-planning."""

        stage("Checking permissions and changes in Fabric")
        self._annotate_permissions(built["operations"])
        self._block_source_dependent(state, snapshot, built["operations"])
        presence: Dict[str, Optional[bool]] = {}
        self._annotate_drift(state, built["operations"], record=presence)
        self._plan_cache = None
        try:
            self._plan_cache = incremental.PlanCache(
                planner,
                built["operations"],
                built["deferred"],
                matches,
                aliases,
                presence,
                state,
                snapshot["snapshot_id"],
            )
        except Exception:
            # Incremental re-planning is an optimization; without it every change plans in full.
            self._plan_cache = None

    def _replan(self) -> Dict[str, Any]:
        """The plan after recorded decisions: patched from the last full plan when every
        change is provably local (see _incremental.py), otherwise planned in full. Either
        way a decision changes nothing in Fabric: the last plan's reads are reused."""

        with self._reusing_reads():
            return self._replan_now()

    def _replan_now(self) -> Dict[str, Any]:
        cache = getattr(self, "_plan_cache", None)
        state = self._require_connected()
        snapshot = state.latest_snapshot()
        if cache is None or snapshot is None:
            self._stage("Planning every operation again")
            return self.plan(progress=self.progress)

        post_steps = self._post_steps(state, snapshot)
        self._stage("Updating the plan for what changed")
        evaluated = False
        try:
            operations, fingerprint = incremental.patch(cache, state, post_steps)
            for _ in range(3):
                evaluated = True
                if not self._apply_policy(
                    state, cache.planner, operations, cache.aliases, self._stage
                ):
                    break
                operations, fingerprint = incremental.patch(cache, state, post_steps)
        except incremental.NotLocal as exc:
            if not evaluated and self.policy_value() is not None:
                # The rules decide on the plan held so far, so the full plan below is
                # built with their decisions once, not built again for them. The plan
                # shown is that plan (no private copy of the cache is needed to read it).
                held = getattr(self, "_held_plan", None)
                ops = (
                    held[0]["operations"]
                    if held is not None and held[0].get("operations")
                    else cache.operations()
                )
                self._apply_policy(
                    state, cache.planner, ops, cache.aliases, self._stage
                )
            self._stage(f"Planning every operation again ({exc})")
            plan = self.plan(progress=self.progress)
            self.last_plan_reason = str(exc)
            return plan
        self.last_plan_mode = "incremental"
        self.last_plan_reason = None
        return self._finish_plan(
            state,
            snapshot,
            operations,
            fingerprint,
            cache.deferred,
            cache.matches,
            self._stage,
        )

    _execution_plan: Optional[Tuple[Dict[str, Any], Tuple[Any, ...]]] = None

    def _after_run_key(self) -> Tuple[Any, ...]:
        """What a plan reads that a run can change: the decisions planning reads,
        the task outcomes, the policy's decisions, the destination and the inventory."""

        state = self._require_connected()
        snapshot = state.latest_snapshot() or {}
        return (
            self._plan_inputs(state),
            incremental.destination_key(state),
            snapshot.get("snapshot_id"),
            state.migration["migration_id"],
            self.source_available,
        )

    @_timed("plan.after_run")
    def plan_after_run(
        self, progress: Optional[Callable[[str], None]] = None
    ) -> Dict[str, Any]:
        """The plan to show after :meth:`execute`, without planning everything again
        where the result is provably the same.

        * Nothing the plan reads changed (no task outcome was recorded, no decision
          planning reads, the same destination and inventory): the plan the run was
          checked against is returned, with its tasks and approvals read again
          (``last_plan_mode`` ``"reused"``).
        * Every outcome is applied work that only its own operation's planning reads
          (an existing item's description or label, see
          :func:`_incremental.patch_applied`): those operations are planned again
          from a fresh read of their item and the rest re-derived
          (``"incremental"``).
        * Otherwise, or without a run in this session, a full plan (``"full"``,
          with the reason in ``last_plan_reason``).

        Like any re-plan for a decision, the reused and incremental plans keep the
        run's planning reads of everything the run did not write.

        Parameters
        ----------
        progress : typing.Callable, default=None
            ``progress(stage)`` is called as each planning stage starts.
        """

        def stage(text: str) -> None:
            if progress is not None:
                progress(text)

        stashed, self._execution_plan = self._execution_plan, None
        state = self._require_connected()
        snapshot = state.latest_snapshot()
        held = getattr(self, "_held_plan", None)
        if stashed is None or snapshot is None:
            reason = "no run in this session to start from"
        elif held is None or held[0] is not stashed[0]:
            reason = "another plan was made after the run's"
        else:
            plan, key = stashed
            if key == self._after_run_key() and (self.latest_plan() or {}).get(
                "plan_id"
            ) == plan.get("plan_id"):
                with phase("plan.after_run_reused"):
                    plan["tasks"] = {t["task_id"]: t for t in state.records("tasks")}
                    plan["approved"], plan["approved_now"] = self._approvals_for(plan)
                    plan["source_freshness"] = self.source_freshness(snapshot)
                    self._held_plan = (
                        plan,
                        self._plan_inputs(state),
                        snapshot["snapshot_id"],
                        state.migration["migration_id"],
                    )
                self.last_plan_mode = "reused"
                self.last_plan_reason = "the run changed nothing the plan reads"
                return plan
            cache = getattr(self, "_plan_cache", None)
            try:
                if cache is None:
                    raise incremental.NotLocal("no plan to patch")
                stage("Updating the plan for what was applied")
                with self._reusing_reads():
                    post = self._post_steps(state, snapshot)
                    operations, fingerprint = incremental.patch_applied(
                        cache, state, post
                    )
                    for _ in range(3):
                        if not self._apply_policy(
                            state, cache.planner, operations, cache.aliases, stage
                        ):
                            break
                        operations, fingerprint = incremental.patch(cache, state, post)
                    self.last_plan_mode = "incremental"
                    self.last_plan_reason = (
                        "only work no other planning reads was applied"
                    )
                    return self._finish_plan(
                        state,
                        snapshot,
                        operations,
                        fingerprint,
                        cache.deferred,
                        cache.matches,
                        stage,
                    )
            except incremental.NotLocal as exc:
                reason = str(exc)
        stage(f"Planning every operation again ({reason})")
        plan = self.plan(progress=progress)
        self.last_plan_reason = reason
        return plan

    @contextlib.contextmanager
    def _reusing_reads(self):
        """A re-plan a recorded decision caused: nothing in Fabric changed, so the reads
        of the last plan (destination and the policy's facts) are reused, as an
        incremental re-plan reuses them."""

        self._reuse_reads = True
        try:
            with self.read_cache.reusing():
                yield
        finally:
            self._reuse_reads = False

    _reuse_reads = False

    @_timed("plan.finish")
    def _finish_plan(
        self, state, snapshot, operations, fingerprint, deferred, matches, stage
    ) -> Dict[str, Any]:
        """Save a changed plan as a new revision and return the plan."""

        built = {
            "operations": operations,
            "fingerprint": fingerprint,
            "deferred": deferred,
        }
        if self._policy_eval is not None or any("policy" in op for op in operations):
            policy_rules.annotate(
                operations,
                self._policy_eval,
                Decisions(state, policy=False),
                Decisions(state),
            )
        latest = self.latest_plan()
        signature = contract.plan_signature(built["operations"])
        if latest is None or latest.get("signature") != signature:
            # Number a new revision after those other sessions saved meanwhile.
            self._adopt_plan_records(state)
            latest = self.latest_plan()
        if latest is None or latest.get("signature") != signature:
            stage("Saving the plan revision")
            record = contract.make_plan(
                state.migration["migration_id"],
                snapshot["snapshot_id"],
                (latest or {}).get("revision", 0) + 1,
                built["operations"],
                built["fingerprint"],
                self._actor_name(),
            )
            record["signature"] = signature
            record["deferred"] = built["deferred"]
            record.update(self._plan_basis(state))
            latest = self._save_plan(
                state, "migration", record, built["operations"], "plan_revised"
            )
        else:
            if latest.get("inputs") != self._plan_inputs(state) and state.get(
                "plans", latest["plan_id"]
            ):
                # The same operations, planned from changed decisions (a policy edit
                # that changes no operation): the revision says what it is planned
                # from now, or every restart would reject it and plan again.
                stage("Saving what the plan revision is planned from")
                latest = state.update(
                    "plans", latest["plan_id"], **self._plan_basis(state)
                )
                self._try_save("The plan revision")
            if plan_storage.is_stored(latest) and "operations" not in latest:
                self._read_index_ahead(latest)
        self._remember_groups(built["operations"])
        plan = dict(latest)
        plan["operations"] = built["operations"]
        plan["deferred"] = built["deferred"]
        plan["matches"] = matches
        plan["tasks"] = {t["task_id"]: t for t in state.records("tasks")}
        plan["approved"], plan["approved_now"] = self._approvals_for(plan)
        plan["source_freshness"] = self.source_freshness(snapshot)
        self._held_plan = (
            plan,
            self._plan_inputs(state),
            snapshot["snapshot_id"],
            state.migration["migration_id"],
        )
        return plan

    # ------------------------------------------------------------------
    # FR-92 / FR-93 Policy and profiles
    # ------------------------------------------------------------------
    _policy_overlay: Optional[Dict[Tuple[str, str], Dict[str, Any]]] = None
    _policy_eval: Optional[Any] = None
    _policy_reads: Optional[Dict[str, Any]] = None
    policy_problem: Optional[str] = None

    def policy_value(self) -> Optional[Dict[str, Any]]:
        """The recorded policy (AC-92.1): the adopted profile with the person's edits
        and rules, or None when no profile is adopted."""

        state = self._require_connected()
        value = Decisions(state, policy=False).get(
            policy_rules.SUBJECT, policy_rules.ASPECT
        )
        if isinstance(value, dict) and (
            value.get("profile") or value.get("user_rules")
        ):
            return value
        return None

    def policy(self) -> Optional[policy_rules.Policy]:
        """The effective, compiled policy (None when no profile is adopted)."""

        value = self.policy_value()
        if value is None:
            self.policy_problem = None
            return None
        key = contract.payload_hash(value)
        cached = getattr(self, "_policy_compiled", None)
        if cached is not None and cached[0] == key:
            return cached[1]
        try:
            compiled = policy_rules.Policy(value)
        except policy_rules.PolicyError as exc:
            # A recorded policy that no longer validates (for example a profile this
            # version does not ship) applies no rule, and says why.
            self.policy_problem = str(exc)
            return None
        self.policy_problem = None
        self._policy_compiled = (key, compiled)
        return compiled

    @staticmethod
    def profiles() -> List[Dict[str, Any]]:
        """The shipped profiles (AC-92.15)."""

        return policy_rules.profiles()

    def adopt_profile(self, profile_id: str) -> Dict[str, Any]:
        """Adopt a shipped profile (keeping the person's own rules); returns the plan."""

        previous = self.policy_value()
        value = policy_rules.adopt(profile_id, previous)
        profile = policy_rules.get_profile(profile_id)
        decisions = [(policy_rules.SUBJECT, policy_rules.ASPECT, value)]
        from sempy_labs.migration._purview_to_fabric import _template as template

        known = Decisions(self._require_connected(), policy=False)
        structure = profile.get("structure") or {}
        if (
            structure
            and structure != template.DEFAULTS
            and known.get(template.SUBJECT, template.ASPECT) is None
        ):
            # The profile's Structure, unless the person already edited the template.
            decisions.append(
                (
                    template.SUBJECT,
                    template.ASPECT,
                    {
                        k: v
                        for k, v in structure.items()
                        if template.DEFAULTS.get(k) != v
                    },
                )
            )
        return self.decide_many(
            decisions,
            reason=f"Adopted the profile {profile['name']} {profile['version']}",
        )

    def save_policy(
        self, value: Dict[str, Any], reason: Optional[str] = None
    ) -> Dict[str, Any]:
        """Record an edited policy (validated, AC-92.15); returns the plan."""

        clean = policy_rules.validate_policy(value)
        return self.decide_many(
            [(policy_rules.SUBJECT, policy_rules.ASPECT, clean)],
            reason=reason or "Policy saved",
        )

    def clear_policy(self) -> Dict[str, Any]:
        """Stop applying rules: the plan is built by the recommender alone again."""

        return self.decide_many(
            [(policy_rules.SUBJECT, policy_rules.ASPECT, None)], reason="Policy removed"
        )

    def make_exception(
        self, op_id: str, aspect: Optional[str] = None, value: Any = None
    ) -> Dict[str, Any]:
        """The person's own decision instead of a rule's (AC-92.9). Without ``aspect``
        the operation is taken out of the policy's outcome (an ask or a settle no
        longer applies); with it, ``value`` is recorded on that aspect."""

        base = op_id.split("|", 1)[1] if op_id.startswith("gen") else op_id
        if aspect is None:
            return self.decide_many(
                [(base, policy_rules.EXCEPTION, True)], reason="Exception to the policy"
            )
        subject = base if aspect == "review" else op_id
        return self.decide_many(
            [(subject, aspect, value)], reason="Exception to the policy"
        )

    def reset_to_policy(
        self, op_id: str, aspect: Optional[str] = None
    ) -> Dict[str, Any]:
        """Remove the person's own decision so the policy decides again (AC-92.9)."""

        base = op_id.split("|", 1)[1] if op_id.startswith("gen") else op_id
        if aspect is None:
            return self.decide_many(
                [(base, policy_rules.EXCEPTION, None)], reason="Reset to policy"
            )
        subject = base if aspect == "review" else op_id
        return self.decide_many(
            [(subject, aspect, dict(policy_rules.POLICY_RESET))],
            reason="Reset to policy",
        )

    def _policy_planner(self, state: contract.MigrationState) -> Any:
        cache = getattr(self, "_plan_cache", None)
        if cache is not None and cache.valid_for(state):
            return cache.planner
        snapshot = state.latest_snapshot()
        # Without a plan cache (after a restart) one planner serves every policy step
        # until the inventory, tasks or decisions it reads change.
        versions = getattr(state, "_versions", {}) or {}
        key = (
            id(state),
            snapshot["snapshot_id"],
            tuple(
                versions.get(c, 0)
                for c in ("source_objects", "relationships", "tasks", "decisions")
            ),
            id(getattr(state, "policy_overlay", None)),
        )
        kept = getattr(self, "_policy_planner_kept", None)
        if kept is not None and kept[0] == key:
            return kept[1]
        planner = Planner(state, snapshot["snapshot_id"], self._planning_fabric, [])
        self._policy_planner_kept = (key, planner)
        return planner

    def _policy_index(self, state: contract.MigrationState) -> Any:
        from sempy_labs.migration._purview_to_fabric import _glance as glance

        snapshot = state.latest_snapshot()
        sid = snapshot["snapshot_id"]
        cached = getattr(self, "_policy_curation", None)
        if cached is not None and cached[0] == sid:
            return cached[1], cached[2]
        from sempy_labs.migration._purview_to_fabric import _curation as curation

        index = glance.CurationIndex(
            state.records("source_objects", snapshot_id=sid),
            state.records("relationships", snapshot_id=sid),
        )
        unverified = curation.unverified_signals(
            state.records("extractions", snapshot_id=sid)
        )
        self._policy_curation = (sid, index, unverified)
        return index, unverified

    def _policy_read(self, key: str, read: Callable[[], Any], default: Any) -> Any:
        """A Fabric read the rules' facts need, once per plan. A failure is retried
        once (a second kernel minutes later met throttled admin reads); a read that
        still fails is recorded in ``_policy_read_failures`` and its facts are
        unknown (AC-92.11), never treated as empty."""

        reads = self._policy_reads
        if reads is None:
            reads = self._policy_reads = {}
        if key not in reads:
            for attempt in (1, 2):
                try:
                    reads[key] = read()
                    self._policy_read_failures.pop(key, None)
                    break
                except Exception as exc:  # noqa: BLE001 - unknown facts (AC-92.11)
                    reads[key] = default
                    self._policy_read_failures[key] = (
                        getattr(exc, "kind", None) or type(exc).__name__
                    )
                    if attempt == 1:
                        wait = getattr(exc, "retry_after", None) or 1.0
                        time.sleep(min(float(wait), 10.0))
            if key in self._policy_read_failures:
                timings.note(
                    f"policy.read_failed:{key}:{self._policy_read_failures[key]}"
                )
        return reads[key]

    @property
    def _policy_read_failures(self) -> Dict[str, str]:
        found = self.__dict__.get("_read_failures")
        if found is None:
            found = self.__dict__["_read_failures"] = {}
        return found

    def _policy_reads_summary(self) -> Dict[str, Any]:
        """What the rules' facts were read from (counts and hashes, no content), kept
        with a plan revision: a later check that decides differently names the read
        that changed."""

        reads = self._policy_reads or {}

        def ids(found):
            if not isinstance(found, list):
                return None
            keys = sorted(str(x.get("id")) for x in found if isinstance(x, dict))
            return [len(keys), contract.payload_hash(keys)[:12]]

        summary: Dict[str, Any] = {
            "labels": ids(reads.get("labels")),
            "connections": ids(reads.get("connections")),
            "failed": {
                k: v
                for k, v in sorted(self._policy_read_failures.items())
                if k in reads
            },
        }
        evaluation = self._policy_eval
        destinations = getattr(evaluation, "destinations", None)
        if isinstance(destinations, dict):
            summary["destinations"] = len(destinations)
        return summary

    @_timed("policy.context")
    def _policy_context(
        self,
        state: contract.MigrationState,
        planner: Any,
        ops: List[Dict[str, Any]],
        policy: policy_rules.Policy,
    ) -> policy_rules.FactContext:
        """The facts rules match, read once per plan: labels, curation signals,
        connections, the Fabric directory and destination recommendations."""

        from types import SimpleNamespace

        from sempy_labs.migration._purview_to_fabric import _curation as curation
        from sempy_labs.migration._purview_to_fabric import _glance as glance
        from sempy_labs.migration._purview_to_fabric._dest_ui import (
            EngineDestinations,
        )

        fabric = self._planning_fabric
        labels = self._policy_read("labels", fabric.list_labels, None)
        person = Decisions(
            state, getattr(planner.decisions, "aliases", None), policy=False
        )
        wants = {
            f for rule in policy.active for f in list(rule["when"]) + list(rule["then"])
        }
        recs: Dict[str, Dict[str, Any]] = {}
        dest = None
        needs_directory = "destination" in wants or any(
            r["when"].get("type") == "destination"
            or "destination" in (r["when"].get("type") or [])
            for r in policy.active
        )
        if needs_directory:
            shim = SimpleNamespace(fabric=fabric, state=state)
            dest = EngineDestinations(shim, ops, person, planner.assets)
            dest._dest_cache = self._policy_reads.get("directory")
            try:
                recs = dest.recommendations()
                self._policy_read_failures.pop("directory", None)
            except Exception as exc:  # noqa: BLE001 - no directory: nothing recommended
                recs = {}
                self._policy_read_failures["directory"] = (
                    getattr(exc, "kind", None) or type(exc).__name__
                )
                timings.note(f"policy.read_failed:directory:{type(exc).__name__}")
            self._policy_reads["directory"] = dest._dest_cache
        index, unverified = (None, set())
        if wants & {"curated", "has_owner", "has_description", "has_term"}:
            index, unverified = self._policy_index(state)
        # Curation signals depend only on the inventory: kept per snapshot.
        snapshot_id = (state.latest_snapshot() or {}).get("snapshot_id")
        kept = getattr(self, "_policy_signals", None)
        if kept is None or kept[0] != snapshot_id:
            kept = self._policy_signals = (snapshot_id, {})
        memo: Dict[Any, Dict[str, Any]] = kept[1]

        def curation_of(op: Dict[str, Any]) -> Dict[str, Any]:
            group = tuple(op.get("source_keys") or ())
            if group not in memo:
                memo[group] = signals_of(group)
            return memo[group]

        def signals_of(group) -> Dict[str, Any]:
            keys = [k for k in group if k in index.by_key]
            if not keys:
                return {}
            signals: Dict[str, List[Any]] = {}
            for key in keys:
                for signal, value in curation.asset_signals(
                    index, key, unverified
                ).items():
                    signals.setdefault(signal, []).append(value)

            def one(values):
                if any(v is True for v in values):
                    return True
                if any(v is None for v in values):
                    return None
                return False

            merged = {s: one(v) for s, v in signals.items()}
            values = list(merged.values())
            return {
                "curated": one(values),
                "has_owner": merged.get("owner"),
                "has_description": merged.get("desc"),
                "has_term": merged.get("term"),
            }

        snapshot = state.latest_snapshot() or {}
        ctx = policy_rules.FactContext(
            planner,
            labels,
            curation_of if index is not None else None,
            recs,
            # Ages are as of the inventory, not the clock: the same inventory always
            # gives the same decisions (an asset crossing a threshold while the plan was
            # shown changed a deferral, and kept a restart from using the saved plan).
            now=policy_rules.epoch_of(
                snapshot.get("completed_at") or snapshot.get("started_at")
            ),
        )
        if dest is not None:
            ctx.directory = dest._dest_directory()
            ctx.lakehouses = dest._dest_lakehouses
        if ("accept" in wants or "connection_found" in wants) and (
            self._policy_read("connections", fabric.list_connections, None) is not None
        ):
            # Unreadable connections leave connection facts unknown: no rule matches
            # "no connection found" on a read that failed.
            connections = self._policy_reads["connections"]

            matched: Dict[Any, Any] = {}

            def connection_for(op, facts):
                key = (facts.get("source"), facts.get("account"))
                if key not in matched:
                    found = glance.best_connection(key[0], key[1], connections)
                    matched[key] = found[0] if found and found[1] == "high" else None
                return matched[key]

            ctx.connection_for = connection_for
        ctx.pilot_domain = self._pilot_domain(ops, ctx)
        return ctx

    @staticmethod
    def _pilot_domain(ops: List[Dict[str, Any]], ctx: Any) -> Optional[str]:
        """R10: the pilot wave is the smallest governance domain that has work."""

        counts: Dict[str, int] = {}
        for op in ops:
            asset = ctx.asset_of(op)
            if asset is None or asset.get("object_type") == "governance_domain":
                continue
            name = ctx.domain_of(asset["object_key"])
            if name:
                counts[name] = counts.get(name, 0) + 1
        if not counts:
            return None
        return min(counts, key=lambda n: (counts[n], n.casefold()))

    @staticmethod
    def _concepts(planner: Any) -> Dict[str, Dict[str, Any]]:
        """Governance concepts of the inventory by kind (cached on its object map)."""

        by_key = getattr(planner, "by_key", {}) or {}
        key = (getattr(planner, "snapshot_id", None), len(by_key))
        found = _CONCEPT_COUNTS.get(key) if key[0] else None
        if found is None:
            found = MigrationSession._count_concepts(by_key)
            _CONCEPT_COUNTS.clear()
            _CONCEPT_COUNTS[key] = found
        return {k: dict(v) for k, v in found.items()}

    @staticmethod
    def _count_concepts(by_key: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
        types = {
            "glossary_term": ("term", "glossary_term"),
            "classification": ("classification",),
            "data_product": ("data_product",),
            "cde": ("critical_data_element",),
            "objective": ("objective",),
            "access_policy": ("policy",),
        }
        counts: Dict[str, int] = {}
        for obj in by_key.values():
            for concept, names in types.items():
                if obj.get("object_type") in names:
                    counts[concept] = counts.get(concept, 0) + 1
        return {k: {"count": v} for k, v in counts.items()}

    @_timed("policy.eval")
    def _evaluate_policy(
        self,
        state: contract.MigrationState,
        planner: Any,
        ops: List[Dict[str, Any]],
        policy: Optional[policy_rules.Policy] = None,
    ) -> Optional[Any]:
        policy = policy or self.policy()
        if policy is None:
            return None
        aliases = getattr(planner.decisions, "aliases", None)
        ctx = self._policy_context(state, planner, ops, policy)
        evaluation = policy_rules.evaluate(
            policy,
            ops,
            ctx,
            Decisions(state, aliases, policy=False),
            self._concepts(planner),
        )
        evaluation.checks = policy_rules.checks(
            planner,
            {
                "new_tags": int(
                    (planner.__dict__.get("_tags") or {}).get("creates") or 0
                )
            },
        )
        return evaluation

    def _apply_policy(self, state, planner, ops, aliases, stage) -> bool:
        """Evaluate the policy on ``ops``; True when its derived decisions changed (so
        the plan is built again with them)."""

        if self.policy_value() is None:
            changed = bool(getattr(state, "policy_overlay", None))
            self._policy_eval = None
            self._policy_overlay = {}
            state.policy_overlay = {}
            return changed
        if stage is not None:
            stage("Applying the policy")
        evaluation = self._evaluate_policy(state, planner, ops)
        self._policy_eval = evaluation
        overlay = evaluation.overlay if evaluation is not None else {}
        current = getattr(state, "policy_overlay", None) or {}
        same = {k: r["decision_id"] for k, r in overlay.items()} == {
            k: r["decision_id"] for k, r in current.items()
        }
        self._policy_overlay = overlay
        state.policy_overlay = overlay
        return not same

    def _asset_lookup(self, state: contract.MigrationState, planner: Any = None):
        """``op -> source asset`` (for the source and account of a decision)."""

        try:
            planner = planner or self._policy_planner(state)
        except Exception:  # noqa: BLE001 - no snapshot: decisions are by operation
            return None
        assets = getattr(planner, "assets", None) or {}
        by_key = getattr(planner, "by_key", None) or {}

        def asset_of(op: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            for key in op.get("source_keys") or []:
                found = assets.get(key) or by_key.get(key)
                if found is not None:
                    return found
            return None

        return asset_of

    def _destination_cards(
        self,
        counts: Dict[str, Any],
        state: contract.MigrationState,
        ops: List[Dict[str, Any]],
        decisions: Any,
        overlay: Optional[Dict[Any, Any]] = None,
        planner: Any = None,
    ) -> None:
        """Where it goes: one decision per source group with no destination (its
        Worklist card), whether or not its operations already fall back to a default
        workspace. ``overlay`` (a simulated policy) decides groups too."""

        from types import SimpleNamespace

        from sempy_labs.migration._purview_to_fabric._dest_ui import (
            EngineDestinations,
        )

        try:
            planner = planner or self._policy_planner(state)
        except Exception:  # noqa: BLE001 - no snapshot: the operations' count stands
            return
        hidden = ("noop", "excluded", "deferred")
        shown = [op for op in ops if op.get("status") not in hidden]
        dest = EngineDestinations(
            SimpleNamespace(fabric=self._planning_fabric, state=state),
            shown,
            decisions,
            getattr(planner, "assets", None) or {},
        )
        open_ = [
            g["gid"]
            for g in dest._dest_groups()
            if dest._dest_status(g) != "assigned"
            and (f"destmap:{g['gid']}", "destination_map") not in (overlay or {})
        ]
        cards = len(open_)
        counts["decisions"] = (
            counts.get("decisions", 0) - counts.get("destination_units", 0) + cards
        )
        counts["destination_units"] = cards
        reasons = counts.setdefault("reasons", [])
        entry = next((r for r in reasons if r["code"] == "destination"), None)
        if entry is None and cards:
            entry = {
                "code": "destination",
                "text": policy_rules._left_reason("destination"),
                "rule": None,
                "decisions": 0,
                "ops": 0,
                "kinds": {},
            }
            reasons.append(entry)
        if entry is not None:
            entry["decisions"] = cards
            if not cards:
                reasons.remove(entry)
        reasons.sort(key=lambda r: (-r["decisions"], -r["ops"], r["code"]))

    def _open_concepts(
        self,
        counts: Dict[str, Any],
        state: contract.MigrationState,
        policy: Any,
        evaluation: Any,
        planner: Any = None,
    ) -> None:
        """Count the governance concepts still to decide (keep for later, or map) as
        decisions: one each, like their Worklist card."""

        from sempy_labs.migration._purview_to_fabric import _glance as glance

        try:
            planner = planner or self._policy_planner(state)
        except Exception:  # noqa: BLE001 - no snapshot: no concepts
            return
        kinds = {spec["kind"] for spec in glance.COMING_LATER}
        targets = (
            ((policy.mappings or {}).get("concepts") or {})
            if policy is not None
            else {}
        )
        person = Decisions(state, policy=False)
        overlay = evaluation.overlay if evaluation is not None else {}
        open_ = 0
        for concept in self._concepts(planner):
            kind = policy_rules.CONCEPTS.get(concept)
            if kind not in kinds:
                continue
            if str((targets.get(concept) or {}).get("to") or "defer") != "defer":
                continue
            subject = f"{glance.CONCEPT_PREFIX}{kind}"
            record = person.record(subject, glance.DEFER_ASPECT)
            if record is not None and not policy_rules.is_reset(record):
                value = (record.get("destination") or {}).get("value")
            else:
                value = (
                    (overlay.get((subject, glance.DEFER_ASPECT)) or {}).get(
                        "destination"
                    )
                    or {}
                ).get("value")
            if not (isinstance(value, dict) and value.get("status") == "deferred"):
                open_ += 1
        if open_:
            counts["decisions"] = counts.get("decisions", 0) + open_
            counts.setdefault("reasons", []).append(
                {
                    "code": "concept",
                    "text": "governance concepts to keep for later or map",
                    "rule": None,
                    "decisions": open_,
                    "ops": 0,
                    "kinds": {"concept": open_},
                }
            )

    @staticmethod
    def _suggest(counts: Dict[str, Any], policy: Any) -> None:
        """Add "Make a rule from this" to each reason work is left (FR-94)."""

        for reason in counts.get("reasons") or []:
            found = policy_rules.suggestions(reason, policy)
            if found:
                reason["suggest"] = found[0]
                reason["suggestions"] = found

    def policy_evaluation(self) -> Optional[Any]:
        """The evaluation of the policy on the last plan (None without a policy)."""

        return self._policy_eval

    @_timed("policy.buckets")
    def outcome_buckets(self, operations: List[Dict[str, Any]]) -> Dict[str, str]:
        """Each operation's bucket, exactly as :meth:`policy_summary` counts it."""

        decisions = Decisions(self._require_connected())

        def hidden(op):
            review = decisions.get(op.get("base_op") or op["op_id"], "review")
            return review.get("status") if isinstance(review, dict) else None

        return {
            op["op_id"]: policy_rules.op_bucket(op, hidden(op)) for op in operations
        }

    @_timed("policy.summary")
    def policy_summary(self, plan: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """What the Policy view shows (AC-94.2): the profile, its rules with their
        reach, the counts settled / to approve / deferred / hidden / left, conflicts,
        checks, and whether an update of the profile is available."""

        state = self._require_connected()
        plan = plan or self.held_plan() or self.plan()
        policy = self.policy()
        evaluation = self._policy_eval
        decisions = Decisions(state)

        def hidden(op):
            review = decisions.get(op.get("base_op") or op["op_id"], "review")
            return review.get("status") if isinstance(review, dict) else None

        counts = policy_rules.partition(
            plan["operations"], hidden, self._asset_lookup(state)
        )
        self._destination_cards(counts, state, plan["operations"], decisions)
        self._open_concepts(counts, state, policy, evaluation)
        self._suggest(counts, policy)
        value = self.policy_value() or {}
        ref = value.get("profile") or {}
        update = None
        retired = None
        if ref.get("id"):
            try:
                update = policy_rules.update_of(ref)
            except policy_rules.PolicyError:
                update = None
                if policy is not None:
                    # The pinned snapshot keeps applying (AC-92.16); say so.
                    retired = (
                        f"This migration uses the {ref.get('name') or ref['id']} "
                        "profile, which is no longer shipped; its rules are kept as "
                        "your own."
                    )
        tags = [
            op
            for op in plan["operations"]
            if op.get("kind") == "create_tag"
            and op.get("status") not in ("applied", "noop")
        ]
        names = sorted(
            {
                str(
                    (op.get("after") or {}).get("name")
                    or op.get("destination_label")
                    or ""
                )
                for op in tags
            },
            key=lambda n: -len(n),
        )
        budget = {
            "creates": len(tags),
            "longest": [[n, len(n)] for n in names[:3]],
            "over_items": sum(
                1
                for op in plan["operations"]
                if op.get("kind") == "apply_item_tags"
                and any("10-per-item limit" in str(w) for w in op.get("warnings") or [])
            ),
            "too_long": sum(
                1
                for op in tags
                if any(
                    "not a valid Fabric tag name" in str(b)
                    for b in op.get("blockers") or []
                )
            ),
            "per_item": 10,
            "name_limit": 40,
            "tenant_limit": 10000,
        }
        return {
            "adopted": policy is not None,
            "problem": self.policy_problem,
            "exceptions": self._policy_exceptions(plan["operations"], evaluation),
            "tag_budget": budget,
            "profile": {k: v for k, v in ref.items() if k != "snapshot"} or None,
            "label": policy.label if policy else None,
            "edits": len(value.get("edits") or {}),
            "mine": len(value.get("user_rules") or []),
            "imported": value.get("imported"),
            "update": update,
            "retired": retired,
            "counts": counts,
            "rules": policy_rules.rules_view(policy, evaluation) if policy else [],
            "conflicts": (evaluation.conflicts[:50] if evaluation else []),
            "conflict_count": len(evaluation.conflicts) if evaluation else 0,
            "checks": (evaluation.checks if evaluation else []),
            "seconds": round(evaluation.seconds, 3) if evaluation else None,
            "concepts": dict(evaluation.concepts) if evaluation else {},
            "mappings": policy.mappings if policy else None,
        }

    @staticmethod
    def _policy_exceptions(
        ops: List[Dict[str, Any]], evaluation: Any
    ) -> Dict[str, Any]:
        """The person's exceptions to the policy (AC-92.9): their own decision where a
        rule would decide, and "Make exception" on an operation a rule settles or asks
        about. Each can be handed back with Reset to policy."""

        by_id = {op["op_id"]: op for op in ops}
        rows: List[Dict[str, Any]] = []
        seen = set()
        for entry in evaluation.exceptions.values() if evaluation else []:
            op = by_id.get(entry.get("op_id") or "") or {}
            key = (entry["subject"], entry["aspect"])
            seen.add(op.get("op_id"))
            rows.append(
                dict(
                    entry,
                    label=op.get("title") or entry["subject"],
                    kind=op.get("kind"),
                    key="|".join(key),
                )
            )
        for op in ops:
            note = op.get("policy") or {}
            if note.get("exception") == "mine" and op["op_id"] not in seen:
                rows.append(
                    {
                        "subject": op.get("base_op") or op["op_id"],
                        "aspect": None,
                        "rule": note.get("rule"),
                        "title": note.get("title"),
                        "op_id": op["op_id"],
                        "label": op.get("title") or op["op_id"],
                        "kind": op.get("kind"),
                        "key": op["op_id"],
                    }
                )
        return {"count": len(rows), "rows": rows[:200]}

    @_timed("policy.simulate")
    def simulate_policy(
        self, value: Dict[str, Any], plan: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """Evaluate a draft policy over the current plan with no write and no change
        to the plan (AC-92.8): counts per outcome and rule, and a diff against the
        current policy."""

        state = self._require_connected()
        plan = plan or self.held_plan() or self.plan()
        draft = policy_rules.Policy(policy_rules.validate_policy(value))
        planner = self._policy_planner(state)
        evaluation = self._evaluate_policy(state, planner, plan["operations"], draft)
        person = Decisions(
            state, getattr(planner.decisions, "aliases", None), policy=False
        )

        def estimate(policy: Any, result: Any) -> Dict[str, Any]:
            counts = policy_rules.simulate_counts(
                plan["operations"], result, person, self._asset_lookup(state, planner)
            )
            self._destination_cards(
                counts, state, plan["operations"], person, result.overlay, planner
            )
            self._open_concepts(counts, state, policy, result, planner)
            return counts

        counts = estimate(draft, evaluation)
        self._suggest(counts, draft)
        current = self._policy_eval or policy_rules.Evaluation(draft)
        saved = self.policy()
        # The saved policy estimated the same way: what the draft changes is the
        # difference of two estimates, never an estimate against an actual count.
        baseline = estimate(
            saved,
            (
                self._policy_eval
                if saved is not None and self._policy_eval is not None
                else policy_rules.Evaluation(saved or draft)
            ),
        )
        from sempy_labs.migration._purview_to_fabric._decision_flow import draft_changes

        planned = sum(
            1
            for r in evaluation.overlay.values()
            if r["choice"] == "destination_map"
            and ((r["destination"]["value"] or {}).get("workspace") or {}).get("new")
        )
        return {
            "counts": counts,
            "baseline": baseline,
            "rules": policy_rules.rules_view(draft, evaluation),
            "diff": policy_rules.diff(current, evaluation),
            "changes": draft_changes(plan["operations"], current, evaluation),
            "conflicts": evaluation.conflicts[:50],
            "conflict_count": len(evaluation.conflicts),
            "new_workspaces": planned,
            "seconds": round(evaluation.seconds, 3),
        }

    def profile_update_diff(
        self, plan: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """How adopting the shipped version of the adopted profile would change the
        plan (AC-92.16), or None when there is no update."""

        value = self.policy_value() or {}
        ref = value.get("profile") or {}
        if not ref.get("id"):
            return None
        try:
            update = policy_rules.update_of(ref)
        except policy_rules.PolicyError:
            return None  # no longer shipped: there is no update to offer
        if update is None:
            return None
        draft = policy_rules.adopt(ref["id"], value)
        result = self.simulate_policy(draft, plan)
        result["version"] = update["version"]
        result["same_version"] = bool(update.get("same_version"))
        return result

    def settled_by_policy(
        self, plan: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """The digest of "Approve settled by policy (N)" (AC-92.6)."""

        plan = plan or self.held_plan() or self.plan()
        return policy_rules.settled_digest(plan["operations"])

    def approve_settled(
        self,
        plan: Optional[Dict[str, Any]] = None,
        expected_digest: Optional[str] = None,
        confirm: bool = False,
    ) -> Dict[str, Any]:
        """Approve exactly the operations settled by policy, as shown (AC-92.6): the
        set must be the one shown (``expected_digest``), above 500 it needs
        ``confirm``. The ready operations they depend on are added (AC-46.7)."""

        plan = plan or self.held_plan() or self.plan()
        digest = policy_rules.settled_digest(plan["operations"])
        if expected_digest is not None and expected_digest != digest["digest"]:
            raise MigrationBlockedError(
                "The operations settled by policy changed since they were shown; "
                "nothing was approved. Review them again."
            )
        if digest["confirm"] and not confirm:
            raise MigrationBlockedError(
                f"Approving {digest['count']:,} operations settled by policy needs an "
                "explicit confirmation."
            )
        if not digest["op_ids"]:
            return {"approved": [], "policy": digest}
        result = self.approve(
            op_ids=digest["op_ids"], fingerprints=digest["fingerprints"], plan=plan
        )
        result = dict(result)
        result["policy"] = {k: v for k, v in digest.items() if k != "fingerprints"}
        self._event(
            "policy_approved",
            {
                "operations": digest["count"],
                "digest": digest["digest"],
                "rules": {e["rule"]: e["count"] for e in digest["by_rule"]},
            },
        )
        return result

    def held_plan(self) -> Optional[Dict[str, Any]]:
        """The plan this session built last, when no decision, task outcome or
        inventory changed since (approving changes none of them), with its approvals
        read again; else None. Execution still plans from fresh Fabric reads and
        refuses what changed since approval (FR-11)."""

        held = getattr(self, "_held_plan", None)
        state = self.state
        if held is None or state is None or state.migration is None:
            return None
        plan, inputs, snapshot_id, migration_id = held
        snapshot = state.latest_snapshot()
        if (
            migration_id != state.migration["migration_id"]
            or snapshot is None
            or snapshot["snapshot_id"] != snapshot_id
            or inputs != self._plan_inputs(state)
        ):
            return None
        plan = dict(plan)
        plan["approved"], plan["approved_now"] = self._approvals_for(plan)
        return plan

    def source_freshness(
        self, snapshot: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """When the saved source context was read and whether it is verified now (AC-45.2)."""

        snapshot = snapshot or self._require_connected().latest_snapshot()
        if snapshot is None:
            return None
        return {
            "snapshot_id": snapshot["snapshot_id"],
            "inventoried_at": snapshot.get("completed_at")
            or snapshot.get("started_at"),
            "inventoried_by": snapshot.get("actor"),
            "snapshot_status": snapshot.get("status"),
            "verified": self.source_available,
            "detail": (
                None
                if self.source_available
                else "Purview cannot be read in this session; the saved inventory is shown "
                "and its freshness is unverified."
            ),
        }

    @_timed("plan.drift")
    def _annotate_drift(self, state, operations, record=None, cached=None) -> None:
        """Applied work is re-read in Fabric on every plan; a change made outside the
        tool since is reported on the operation and kept, never rewritten (AC-31.3).

        ``record`` collects each check's result; an incremental plan passes them back
        as ``cached`` and needs a full plan for a check that was not made.
        """

        applied = {
            t["task_id"]: t
            for t in state.records("tasks")
            if t.get("status") == contract.APPLIED
        }
        for op in operations:
            task = applied.get(op["op_id"])
            if op["status"] in (NOOP, BLOCKED) or task is None:
                continue
            if cached is not None:
                if op["op_id"] not in cached:
                    raise incremental.NotLocal(
                        "an applied operation needs a Fabric read"
                    )
                present = cached[op["op_id"]]
            else:
                try:
                    present = effect_present(self._planning_fabric, task)
                    if present is False and replaced_by_own_change(
                        self._planning_fabric, task, applied.values()
                    ):
                        present = _REPLACED_BY_TOOL
                except Exception:
                    present = None
                if record is not None:
                    record[op["op_id"]] = present
            if present == _REPLACED_BY_TOOL:
                # Compared with what the tool itself wrote: its own later change, not
                # one made in Fabric, is what Fabric shows now.
                op["warnings"].append(
                    "A later change by this migration gave the same people another role "
                    "on this domain, which Fabric shows instead; nothing was changed "
                    "outside the migration."
                )
                continue
            if present is False:
                op["drifted"] = True
                op["warnings"].append(
                    "Changed in Fabric after the migration applied it; the current Fabric "
                    "value is kept. Reassess to review it, or undo the operation."
                )

    def _block_source_dependent(self, state, snapshot, operations) -> None:
        """Without a current Purview read, work whose saved source context is
        incomplete stays blocked; completing it needs a source read (AC-45.3)."""

        if self.source_available:
            return
        sid = snapshot["snapshot_id"]
        incomplete = {
            e.get("experience")
            for e in state.records("extractions", snapshot_id=sid)
            if e.get("status")
            not in contract.COMPLETE_EXTRACTION_STATES
            + (contract.SKIPPED, contract.NOT_EXTRACTED)
        }
        unfinished = snapshot.get("status") == contract.SNAPSHOT_IN_PROGRESS
        if not incomplete and not unfinished:
            return
        experience = {
            o["object_key"]: o.get("experience")
            for o in state.records("source_objects", snapshot_id=sid)
        }
        for op in operations:
            keys = op.get("source_keys") or []
            if op["status"] in (DONE, NOOP) or not keys:
                continue
            if unfinished or any(experience.get(k) in incomplete for k in keys):
                op["status"] = BLOCKED
                op["blockers"].append(
                    "Needs a current Purview read: the saved inventory of its source is "
                    "incomplete and Purview cannot be read in this session. An actor with "
                    "Purview access must complete the inventory first."
                )

    def decide(
        self, subject: str, aspect: str, value: Any, reason: Optional[str] = None
    ) -> Dict[str, Any]:
        """Record an actor's plan edit or decision and return the revised plan (FR-10).

        Aspects: ``include`` (bool), ``value`` (edited name or description),
        ``description`` (domain description override, "" to defer it), ``reuse``
        (existing domain or tag ID, or "defer"), ``hierarchy`` ("flatten" /
        "defer"), ``domain`` (workspace target), ``overwrite`` (bool), ``attest``
        (bool, an authorized review of unverifiable effects) and ``match``
        (``{"workspace_id", "item_id"}`` or None).
        """

        return self.decide_many([(subject, aspect, value)], reason=reason)

    @_timed("decide")
    def decide_many(
        self,
        decisions: Iterable[Tuple[str, str, Any]],
        reason: Optional[str] = None,
        suggested: Optional[List[Optional[Dict[str, Any]]]] = None,
        rule: Optional[Dict[str, Any]] = None,
        replan: bool = True,
    ) -> Dict[str, Any]:
        """Record several ``(subject, aspect, value)`` decisions at once (see :meth:`decide`).

        Each decision records the decision it was based on, so two actors changing
        the same thing from the same earlier state are detected as a conflict
        instead of one silently overwriting the other (AC-48.2). A decision that
        cannot be saved blocks further work in this session (AC-47.3).
        """

        state = self._require_connected()
        if self.persistence_error:
            raise MigrationBlockedError(
                f"{self.persistence_error} Decisions cannot be recorded until it is."
            )
        with self.one_save("The decision"):
            return self._decide_many(state, decisions, reason, suggested, rule, replan)

    def _decide_many(self, state, decisions, reason, suggested, rule, replan):
        # Adopt others' recent decisions first, so these are based on the latest
        # known values and a true concurrent conflict is detectable.
        self._stage("Reading changes others recorded")
        self._adopt_recent(state)
        # A rule's derived decision is not what a person's decision is based on.
        known = Decisions(state, policy=False)
        identity = self._actor_identity()
        actor_id = (
            {"tenant_id": identity["tenant_id"], "object_id": identity["object_id"]}
            if identity.get("object_id")
            else None
        )
        for index, (subject, aspect, value) in enumerate(decisions):
            previous = known.record(subject, aspect)
            decision = contract.make_decision(
                state.migration["migration_id"],
                None,
                subject,
                aspect,
                {"value": value},
                self._actor_name(),
                reason=reason,
            )
            decision["based_on"] = (previous or {}).get("decision_id")
            if actor_id:
                # Who decided, by tenant and object ID: names change, people do not.
                decision["provenance"]["actor_id"] = actor_id
            if self.provenance:
                decision["provenance"]["via"] = self.provenance
            if suggested and index < len(suggested) and suggested[index]:
                # A person accepted a suggestion: who suggested it, how, and where.
                decision["provenance"]["suggested"] = suggested[index]
            if rule:
                # Recorded by a group rule; an individual decision is an exception to it.
                decision["provenance"]["rule"] = rule
            state.put("decisions", decision)
        # Saved with the revised plan when one_save() ends.
        # Before the first inventory there is nothing to plan (e.g. readiness evidence).
        if not replan or state.latest_snapshot() is None:
            return {}
        return self._replan()

    # Collections other sessions change while this one works; the inventory, the plan
    # revisions (large, and written only with a plan) and the append-only event log
    # are not needed to record a decision.
    _ADOPTED = tuple(
        c
        for c in contract.COLLECTIONS
        if c
        not in ("source_objects", "relationships", "plans", "events", "plan_operations")
    )

    def _adopt_recent(self, state: contract.MigrationState) -> None:
        """Adopt other sessions' recent decisions, tasks and reviews before recording.

        Reads only the small collections. A new inventory saved by another session
        needs its source objects, so the whole state is read then.
        """

        migration_id = state.migration["migration_id"]
        if migration_id == getattr(self, "_new_migration_id", None):
            # Created by this Connect a moment ago: nobody else has recorded anything
            # yet, and reading every collection again costs seconds per table.
            return
        try:
            recent = self.store.load_collections(migration_id, list(self._ADOPTED))
            known = {s["snapshot_id"] for s in state.records("snapshots")}
            if any(
                s.get("snapshot_id") not in known for s in recent.get("snapshots") or []
            ):
                stored = self.store.load(migration_id)
                recent = stored.to_document() if stored is not None else {}
            if recent:
                state.merge_from(recent)
        except Exception:
            pass

    # ------------------------------------------------------------------
    # FR-44, FR-52, FR-53 Assignment, priorities and waves
    # ------------------------------------------------------------------
    def _current_operations(self) -> List[Dict[str, Any]]:
        """The operations of the current plan, without planning again when the last
        plan still describes this inventory and these tasks."""

        cache = getattr(self, "_plan_cache", None)
        state = self._require_connected()
        if cache is not None and cache.valid_for(state):
            return cache.operations()
        return self.plan()["operations"]

    def _bases(self, op_ids: Iterable[str]) -> List[str]:
        by_id = {op["op_id"]: op for op in self._current_operations()}
        return [
            (by_id.get(op_id) or {}).get("base_op") or split_generation(op_id)[0]
            for op_id in op_ids
        ]

    def assign(
        self,
        op_ids: Iterable[str],
        actor: Optional[str] = None,
        scope: Optional[str] = None,
        reason: Optional[str] = None,
        principal: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Assign operations to an actor and/or scope; both ``None`` withdraws it.

        An assignment organizes work; it grants no access and is not an approval
        (AC-44.4). Changing it keeps the earlier assignments in its history and
        makes affected approvals stale (AC-44.3).

        Parameters
        ----------
        op_ids : typing.Iterable[str]
            The operations to assign.
        actor : str, default=None
            A name for a person who is not in the people list; it is matched by
            name until that person connects, and then bound to their identity.
        scope : str, default=None
            A workspace ID the work belongs to.
        reason : str, default=None
            Why the assignment was made.
        principal : dict, default=None
            The assignee picked from :meth:`people`: ``{"object_id", "tenant_id",
            "type", "name", "upn"}``. The identity (tenant and object ID) is what
            is matched; the name and user principal name are kept for display.
        """

        identity = None
        if principal:
            if not principal.get("object_id"):
                raise ValueError("A picked assignee needs its object ID.")
            identity = {
                "tenant_id": principal.get("tenant_id")
                or self.connection.get("tenant_id"),
                "object_id": str(principal["object_id"]),
                "type": principal.get("type") or "User",
                "name": principal.get("name"),
                "upn": principal.get("upn"),
            }
            actor = actor or principal_label(identity)
        value = (
            {
                k: v
                for k, v in {
                    "actor": actor,
                    "scope": scope,
                    "principal": identity,
                }.items()
                if v or k != "principal"
            }
            if (actor or scope)
            else None
        )
        return self.decide_many(
            [(base, "assign", value) for base in self._bases(op_ids)], reason=reason
        )

    def people(self) -> Dict[str, Any]:
        """People who can be assigned work: the role holders of the migration-state
        workspace (a delegate must be able to read the migration state).

        Returns ``{"people": [...], "problem": str | None}``. Each entry has
        ``object_id``, ``tenant_id``, ``type`` (User or Group: service principals and
        managed identities are nobody to assign work to),
        ``name``, ``upn``, ``role`` and ``can_update_state``. Listing people grants
        nothing; Fabric and the state storage still decide what each can do.
        """

        connection = self.connection or {}
        workspace_id = connection.get("workspace_id")
        if not workspace_id:
            return {"people": [], "problem": "Connect first."}
        try:
            rows = self.fabric.list_workspace_principals(workspace_id)
        except Exception as exc:
            return {
                "people": [],
                "problem": "The people with access to the migration workspace cannot be "
                f"listed with your access ({safe_detail(str(exc), 200)}). Type the "
                "person's user principal name instead; it is bound to their identity "
                "when they connect.",
            }
        tenant = connection.get("tenant_id")
        people = [
            dict(
                row,
                tenant_id=tenant,
                can_update_state=row.get("role") in ("Admin", "Member", "Contributor"),
            )
            for row in self.entra_named(rows)
            if row.get("object_id") and is_person(row)
        ]
        people.sort(
            key=lambda p: (p.get("type") != "User", principal_label(p).casefold())
        )
        return {"people": people, "problem": None}

    def entra_named(self, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Workspace principals named as Microsoft Entra names them (Graph
        ``displayName``, read in one batch), not by the name Fabric's role assignment
        shows; ``fabric_name`` keeps that one. Unchanged when Graph cannot read them."""

        ids = [str(r.get("object_id")) for r in rows if r.get("object_id")]
        if not ids:
            return rows
        try:
            found = self.fabric.resolve_directory_names(ids) or {}
        except Exception:
            return rows
        found = {str(k).casefold(): v for k, v in found.items()}
        named = []
        for row in rows:
            entry = found.get(str(row.get("object_id") or "").casefold()) or {}
            if entry.get("name") and entry["name"] != row.get("name"):
                row = dict(
                    row,
                    name=entry["name"],
                    fabric_name=row.get("name"),
                    upn=row.get("upn") or entry.get("upn"),
                )
            named.append(row)
        return named

    def _actor_identity(self) -> Dict[str, Any]:
        actor = self.connection.get("actor") or {}
        return {
            "tenant_id": actor.get("tenant_id") or self.connection.get("tenant_id"),
            "object_id": actor.get("object_id"),
            "name": actor.get("name"),
        }

    def _bind_assignee_names(self, state: contract.MigrationState) -> None:
        """Bind name-only assignments of this actor's name to the actor's identity.

        Earlier and typed-in assignments only have a name. When the person with that
        name connects, the name is bound to their tenant and object ID (recorded as
        a decision and an event), so a later rename does not lose their work. The
        assignments themselves are unchanged, so no approval is affected.
        """

        identity = self._actor_identity()
        name = identity.get("name")
        if not name or not identity.get("object_id"):
            return
        known = Decisions(state)
        subject = assignee_subject(name)
        if known.record(subject, "bind") is not None:
            return
        named = False
        for value in known.subjects("assign").values():
            if isinstance(value, dict):
                principal = value.get("principal")
                if isinstance(principal, dict) and principal.get("object_id"):
                    continue
                value = value.get("actor")
            if isinstance(value, str) and value.strip().casefold() == name.casefold():
                named = True
                break
        if not named:
            return
        binding = {
            "tenant_id": identity["tenant_id"],
            "object_id": identity["object_id"],
            "type": "User",
            "name": name,
        }
        decision = contract.make_decision(
            state.migration["migration_id"],
            None,
            subject,
            "bind",
            {"value": binding},
            name,
            reason="The assignee connected; the assigned name is bound to their identity.",
        )
        decision["based_on"] = None
        state.put("decisions", decision)
        self._event(
            "assignee_bound",
            {
                "name": name,
                "tenant_id": binding["tenant_id"],
                "object_id": binding["object_id"],
            },
        )
        self._try_save("The assignee binding")

    def set_wave(
        self, op_ids: Iterable[str], wave: Optional[str], reason: Optional[str] = None
    ) -> Dict[str, Any]:
        """Place operations in a named wave (``None`` removes them from any wave).

        Moving approved work between waves requires a fresh review and approval;
        completed outcomes keep their history (AC-53.5).
        """

        return self.decide_many(
            [(base, "wave", wave or None) for base in self._bases(op_ids)],
            reason=reason,
        )

    def set_priority(
        self,
        subjects: Iterable[str],
        level: Optional[str],
        rationale: Optional[str] = None,
        evidence: Optional[str] = None,
        evidence_source: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Record a customer priority on source assets or operations (FR-52).

        Parameters
        ----------
        subjects : typing.Iterable[str]
            Source object keys or operation IDs.
        level : str
            One of ``critical``, ``high``, ``medium``, ``low``; ``None`` clears it.
        rationale, evidence, evidence_source : str, default=None
            Customer-provided rationale or usage evidence and where it came from;
            they stay attached to the work (AC-52.2). Nothing is inferred.
        """

        if level is not None and level not in PRIORITY_LEVELS:
            raise ValueError(f"Priority must be one of {', '.join(PRIORITY_LEVELS)}.")
        value = (
            {
                "level": level,
                "rationale": rationale,
                "evidence": evidence,
                "evidence_source": evidence_source,
            }
            if level
            else None
        )
        by_id = {op["op_id"]: op for op in self._current_operations()}
        entries = [
            ((by_id[s].get("base_op") or s) if s in by_id else s, "priority", value)
            for s in subjects
        ]
        return self.decide_many(entries)

    def record_continuity(
        self,
        check: str,
        status: str,
        evidence: Optional[str] = None,
        source: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Record customer evidence for a retirement continuity check (AC-51.2).

        ``status`` is ``confirmed``, ``not_confirmed``, ``unverified`` or
        ``unavailable``. The notebook never checks or changes Purview for this.
        """

        if check not in {c["key"] for c in CONTINUITY_CHECKS}:
            raise ValueError(f"Unknown continuity check '{check}'.")
        if status not in CONTINUITY_STATUSES:
            raise ValueError(f"Status must be one of {', '.join(CONTINUITY_STATUSES)}.")
        self.decide_many(
            [
                (
                    continuity_subject(check),
                    "evidence",
                    {"status": status, "evidence": evidence, "source": source},
                )
            ]
        )
        return self.retirement_readiness()

    def work_view(
        self,
        actor: Optional[str] = None,
        scope: Optional[str] = None,
        wave: Optional[str] = None,
        mine: bool = False,
    ) -> Dict[str, Any]:
        """The selected work, its dependencies, prior outcomes and readiness (FR-45).

        Filtering is a convenience, not a confidentiality boundary (AC-45.4).
        """

        plan = self.plan()
        return build_work_view(
            plan,
            actor=self._actor_identity() if mine else actor,
            scope=scope,
            wave=wave,
            source_freshness=plan.get("source_freshness"),
        )

    def waves(self) -> List[Dict[str, Any]]:
        """Each wave's operations, priority, prerequisites and status (FR-53)."""

        plan = self.plan()
        return wave_summaries(plan, plan["approved_now"])

    def retirement_readiness(
        self, plan: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """The retirement-readiness checklist (FR-51).

        It reports known outcomes and outstanding customer checks; it never
        declares Purview safe to retire and changes nothing in Purview.

        Parameters
        ----------
        plan : dict, default=None
            A plan already built (see :meth:`held_plan`); by default the plan is built.
        """

        state = self._require_connected()
        known = Decisions(state)
        continuity = {
            c["key"]: known.record(continuity_subject(c["key"]), "evidence")
            for c in CONTINUITY_CHECKS
        }
        conflicts = {
            c["key"]: known.conflict(continuity_subject(c["key"]), "evidence")
            for c in CONTINUITY_CHECKS
        }
        critical = [
            subject
            for subject, value in known.subjects("priority").items()
            if isinstance(value, dict) and value.get("level") == "critical"
        ]
        if plan is None and state.latest_snapshot() is not None:
            plan = self.plan()
        try:
            landing = self.landing_readiness()
        except Exception:
            landing = []
        return build_readiness(
            plan,
            self.coverage(),
            continuity,
            landing,
            self.source_freshness(),
            critical_assets=critical,
            continuity_conflicts=conflicts,
        )

    def readiness_markdown(self) -> str:
        """The retirement-readiness checklist as an exportable Markdown document."""

        return render_readiness(self.retirement_readiness(), self.purview_account)

    # ------------------------------------------------------------------
    # FR-90 Migration closeout, FR-91 Read-only assessment
    # ------------------------------------------------------------------
    def _latest_event(self, kind: str) -> Optional[Dict[str, Any]]:
        events = [
            e for e in self._require_connected().records("events") if e["kind"] == kind
        ]
        return max(events, key=lambda e: e.get("at") or "") if events else None

    def closeout(self) -> Dict[str, Any]:
        """Generate the migration closeout: every populated source field's outcome (FR-90).

        Fabric is re-read for this closeout (applied work is checked again); nothing is
        written to Fabric or Purview. The account is recorded with the reviewed plan's
        fingerprint, so a later plan, inventory or decision change shows it STALE.

        Returns
        -------
        dict
            Counts by outcome, the rows (one per field), scopes not read completely,
            the fingerprint and the 'migration complete' gate.
        """

        from sempy_labs.migration._purview_to_fabric import _closeout as closeout

        state = self._require_connected()
        snapshot = state.latest_snapshot()
        if snapshot is None:
            raise MigrationBlockedError("Run an inventory before the closeout.")
        self.refresh_fabric_reads()
        plan = self.plan()
        sid = snapshot["snapshot_id"]
        tasks = {t["task_id"]: t for t in state.records("tasks")}
        presence: Dict[str, Optional[bool]] = {}
        failures = 0
        for op in plan["operations"]:
            task = tasks.get(op["op_id"]) or tasks.get(op.get("supersedes") or "")
            if task is None or task.get("status") != contract.APPLIED:
                continue
            try:
                presence[op["op_id"]] = effect_kept(
                    self._planning_fabric, task, tasks.values()
                )
            except Exception:
                presence[op["op_id"]] = None
            if presence[op["op_id"]] is None and op.get("status") != NOOP:
                failures += 1
        known = Decisions(state)
        overrides = [
            op["op_id"]
            for op in plan["operations"]
            if known.get(op["op_id"], "value") is not None
        ]
        rows, unread = self._closeout_rows(
            snapshot, plan["operations"], tasks, presence, overrides
        )
        tallies = closeout.counts(rows)
        record = {
            "fingerprint": closeout.fingerprint(rows, plan.get("fingerprint"), sid),
            "plan_id": plan.get("plan_id"),
            "plan_revision": plan.get("revision"),
            "plan_fingerprint": plan.get("fingerprint"),
            "snapshot_id": sid,
            "inputs": self._plan_inputs(state),
            "counts": tallies,
            "total": len(rows),
            "reads_complete": not unread,
            "generated_at": contract.utc_now(),
            "fabric_checked_at": contract.utc_now(),
            "fabric_check_failures": failures,
        }
        # The summary counts travel with the record, so a summary export after a
        # restart needs no new closeout (no Fabric re-read); the Fabric checks and the
        # edited values let every field be listed again without re-reading Fabric.
        record["summary"] = closeout.summary(rows)
        record["presence"] = presence
        record["overrides"] = overrides
        self._event("closeout_generated", record)
        self._try_save("The closeout record")
        self._closeout = {"record": record, "rows": rows, "unread": unread}
        return self._closeout_view(record, rows, unread)

    def _closeout_rows(self, snapshot, operations, tasks, presence, overrides):
        """``(rows, unread scopes)`` of a closeout."""

        from sempy_labs.migration._purview_to_fabric import _closeout as closeout

        state = self._require_connected()
        sid = snapshot["snapshot_id"]
        extractions = state.records("extractions", snapshot_id=sid)
        rows = closeout.build_rows(
            state.records("source_objects", snapshot_id=sid),
            state.records("relationships", snapshot_id=sid),
            extractions,
            operations,
            tasks,
            presence,
            overrides,
        )
        unread = closeout.unread_scopes(extractions)
        in_progress = snapshot.get("status") == contract.SNAPSHOT_IN_PROGRESS
        if in_progress:
            unread.append(
                {
                    "entity": "inventory",
                    "experience": None,
                    "status": contract.PARTIAL,
                    "error_class": None,
                    "detail": None,
                    "next_action": "Finish the inventory, then generate the closeout again.",
                    "message": "The inventory is still in progress. Finish the inventory, "
                    "then generate the closeout again.",
                    "note": None,
                }
            )
        return rows, unread

    def _closeout_from_record(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """The rows of a saved closeout, rebuilt from its own Fabric checks and the
        plan revision it was made from (no Fabric read, no planning), when they give
        exactly its fingerprint; else None."""

        from sempy_labs.migration._purview_to_fabric import _closeout as closeout

        if record.get("presence") is None or record.get("overrides") is None:
            return None  # recorded by an earlier release
        state = self._require_connected()
        snapshot = state.latest_snapshot()
        if snapshot is None or snapshot["snapshot_id"] != record.get("snapshot_id"):
            return None
        try:
            held = self.held_plan()
            if held is not None and held.get("plan_id") == record.get("plan_id"):
                operations = held["operations"]
            else:
                saved = state.get("plans", record.get("plan_id"))
                if saved is None:
                    return None
                operations = self.saved_operations(plan=saved)
            tasks = {t["task_id"]: t for t in state.records("tasks")}
            rows, unread = self._closeout_rows(
                snapshot, operations, tasks, record["presence"], record["overrides"]
            )
        except Exception:
            return None
        found = closeout.fingerprint(
            rows, record.get("plan_fingerprint"), record.get("snapshot_id")
        )
        if found != record.get("fingerprint"):
            return None
        return {"record": record, "rows": rows, "unread": unread}

    def _closeout_view(self, record, rows, unread) -> Dict[str, Any]:
        from sempy_labs.migration._purview_to_fabric import _closeout as closeout

        view = dict(record)
        view.update(
            {
                "generated_at": record.get("generated_at"),
                "generated_by": self._actor_name(),
                "rows": rows,
                "summary": closeout.summary(rows),
                "unread_scopes": unread,
                "gate": self.closeout_gate(),
            }
        )
        return view

    def _closeout_stale(
        self, record: Dict[str, Any], plan: Optional[Dict[str, Any]] = None
    ) -> List[str]:
        from sempy_labs.migration._purview_to_fabric import _closeout as closeout

        state = self._require_connected()
        return closeout.stale_reasons(
            record,
            plan if plan is not None else self.latest_plan(),
            state.latest_snapshot(),
            self._plan_inputs(state),
        )

    def closeout_gate(self, plan: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """The 'migration complete' gate (AC-90.3) for the latest closeout.

        Complete only with complete reads, a fresh Fabric check, no unverifiable field
        and a person's recorded acceptance of the fields kept in Purview. It is never a
        verdict that Purview can be retired, and checking it changes nothing.
        """

        from sempy_labs.migration._purview_to_fabric import _closeout as closeout

        event = self._latest_event("closeout_generated")
        if event is None:
            return closeout.gate(None, ["no closeout was generated"], None, False)
        record = event["properties"]
        stale = self._closeout_stale(record, plan)
        accepted = self._latest_event("closeout_kept_accepted")
        acceptance = None
        if accepted and (accepted.get("properties") or {}).get(
            "fingerprint"
        ) == record.get("fingerprint"):
            acceptance = dict(
                accepted["properties"], actor=accepted.get("actor"), at=accepted["at"]
            )
        result = closeout.gate(
            record, stale, acceptance, bool(record.get("fabric_checked_at"))
        )
        result["fingerprint"] = record.get("fingerprint")
        result["counts"] = record.get("counts")
        result["total"] = record.get("total")
        result["generated_at"] = event.get("at")
        result["generated_by"] = event.get("actor")
        return result

    def accept_kept(
        self, fingerprint: str, note: Optional[str] = None
    ) -> Dict[str, Any]:
        """Record a person's acceptance of the fields the closeout keeps in Purview.

        Only a person can accept (AC-54.3); the acceptance is bound to the closeout's
        fingerprint and lapses when the closeout is STALE. It changes nothing in Fabric
        or Purview.

        Parameters
        ----------
        fingerprint : str
            The fingerprint of the closeout being accepted (the latest one).
        note : str, default=None
            Why the kept fields are acceptable.
        """

        if (self.provenance or {}).get("via") == "agent":
            raise MigrationBlockedError(
                "Only a person can accept the fields kept in Purview; an agent cannot."
            )
        event = self._latest_event("closeout_generated")
        if event is None:
            raise MigrationBlockedError("Generate the closeout before accepting it.")
        record = event["properties"]
        if fingerprint != record.get("fingerprint"):
            raise MigrationBlockedError(
                "That is not the latest closeout; review the latest one and accept it."
            )
        stale = self._closeout_stale(record)
        if stale:
            raise MigrationBlockedError(
                f"The closeout is STALE ({', '.join(stale)}); generate it again first."
            )
        self._event(
            "closeout_kept_accepted",
            {
                "fingerprint": fingerprint,
                "kept": (record.get("counts") or {}).get("kept", 0),
                "note": safe_detail(str(note), 500) if note else None,
            },
        )
        self._try_save("The acceptance of the kept fields")
        return self.closeout_gate()

    def _closeout_for_export(self) -> Dict[str, Any]:
        held = getattr(self, "_closeout", None)
        event = self._latest_event("closeout_generated")
        if (
            held is None
            or event is None
            or held["record"].get("fingerprint")
            != event["properties"].get("fingerprint")
        ):
            held = self._closeout_from_record(event["properties"]) if event else None
            if held is None:
                self.closeout()
                held = self._closeout
            else:
                self._closeout = held
        return self._closeout_view(held["record"], held["rows"], held["unread"])

    def closeout_csv(self, full: bool = False) -> str:
        """The closeout as CSV: counts by source kind, field and outcome; every field
        (keys, outcomes and value hashes, never values) with ``full=True``."""

        from sempy_labs.migration._purview_to_fabric import _closeout as closeout

        if not full:
            event = self._latest_event("closeout_generated")
            record = (event or {}).get("properties") or {}
            held = getattr(self, "_closeout", None)
            if record.get("summary") is not None and (
                held is None
                or held["record"].get("fingerprint") == record.get("fingerprint")
            ):
                return closeout.summary_csv(record["summary"])
        return closeout.to_csv(self._closeout_for_export()["rows"], full=full)

    def closeout_html(self) -> str:
        """The closeout as a small, shareable HTML summary."""

        from sempy_labs.migration._purview_to_fabric import _closeout as closeout

        return closeout.to_html(self._closeout_for_export(), self.purview_account)

    def assessment(self) -> Dict[str, Any]:
        """The read-only assessment of the latest inventory snapshot (FR-91).

        It reads the saved inventory and plans from it (planning only reads Fabric):
        nothing is written to Fabric or Purview, and it makes no schedule or cost claim.
        """

        from sempy_labs.migration._purview_to_fabric import _assessment as assessment

        state = self._require_connected()
        snapshot = state.latest_snapshot()
        if snapshot is None:
            raise MigrationBlockedError("Run an inventory before the assessment.")
        sid = snapshot["snapshot_id"]
        # Planning reads Fabric and never writes to it (AC-11.1); the saved plan is
        # reused when it still describes this snapshot.
        plan = self.saved_plan()
        if plan is None:
            plan = self.plan()
        operations = (plan or {}).get("operations") or []
        prerequisites = {
            str(b)
            for op in operations
            if op.get("included") is not False
            for b in op.get("blockers") or []
        }
        return assessment.build(
            snapshot,
            state.records("extractions", snapshot_id=sid),
            state.records("source_objects", snapshot_id=sid),
            state.records("relationships", snapshot_id=sid),
            plan,
            sum(1 for op in operations if op.get("status") == "needs_decision"),
            len(prerequisites),
            self.purview_account,
        )

    def assessment_export(self, fmt: str = "html") -> str:
        """The assessment as ``html``, ``json`` or ``csv`` text, without secrets."""

        from sempy_labs.migration._purview_to_fabric import _assessment as assessment

        report = self.assessment()
        render = {
            "html": assessment.to_html,
            "json": assessment.to_json,
            "csv": assessment.to_csv,
        }.get(fmt)
        if render is None:
            raise ValueError("fmt must be 'html', 'json' or 'csv'.")
        return render(report)

    # ------------------------------------------------------------------
    # FR-11, FR-46 Approval
    # ------------------------------------------------------------------
    def _approvals(self, current_session: bool) -> Dict[str, Dict[str, Any]]:
        state = self._require_connected()
        actor = self._actor_name()
        result: Dict[str, Dict[str, Any]] = {}
        for approval in sorted(
            state.records("approvals"), key=lambda a: a.get("approved_at") or ""
        ):
            if approval.get("actor") != actor:
                continue
            if approval.get("revoked"):
                for op_id in approval["operations"]:
                    result.pop(op_id, None)
                continue
            operations = approval["operations"]
            if current_session:
                # Only approvals this session object created authorize execution; no
                # stored field (a session ID can be copied) is trusted for that (AC-46.5).
                operations = self._own_approvals.get(approval["approval_id"])
                if operations is None:
                    continue
            for op_id, fp in operations.items():
                result[op_id] = {
                    "fingerprint": fp,
                    "approval_id": approval["approval_id"],
                }
                if "organizations" in approval:
                    result[op_id]["organization"] = approval["organizations"].get(op_id)
        return result

    def _approvals_for(
        self, plan: Dict[str, Any]
    ) -> Tuple[Dict[str, str], Dict[str, str]]:
        """``(approved, approved_now)`` for ``plan``: as :meth:`approved_operations`,
        but an approval whose operation was reassigned, moved to another wave or
        re-prioritized since (AC-44.3, AC-52.5, AC-53.5) is shown stale. Its
        fingerprint, what the change does, is unchanged."""

        ops = {op["op_id"]: op for op in plan.get("operations") or []}

        def shown(current_session: bool) -> Dict[str, str]:
            result = {}
            for op_id, entry in self._approvals(current_session).items():
                op = ops.get(op_id)
                stale = (
                    op is not None
                    and "organization" in entry
                    and entry["organization"] != organization_fingerprint(op)
                )
                result[op_id] = (
                    "reorganized:" + entry["fingerprint"]
                    if stale
                    else entry["fingerprint"]
                )
            return result

        return shown(False), shown(True)

    def approved_operations(self, current_session: bool = False) -> Dict[str, str]:
        """``{op_id: fingerprint}`` approved by the current actor (latest approval wins).

        Only approvals given in this session authorize execution (AC-46.5): a
        recorded approval alone, possibly forged or replayed, never does.
        """

        return {
            op_id: entry["fingerprint"]
            for op_id, entry in self._approvals(current_session).items()
        }

    def approve(
        self,
        op_ids: Optional[Iterable[str]] = None,
        fingerprints: Optional[Dict[str, str]] = None,
        wave: Optional[str] = None,
        plan: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Explicitly approve ready operations of the current plan.

        Parameters
        ----------
        op_ids : typing.Iterable[str], default=None
            Approve only these operations; by default every ready operation.
        fingerprints : dict, default=None
            ``{op_id: fingerprint}`` of the operations as the reviewer saw them.
            An operation whose fingerprint changed since is not approved, so an
            approval never covers something that was not reviewed (FR-11).
        wave : str, default=None
            Approve only operations of this wave (AC-53.2).
        plan : dict, default=None
            The plan the reviewer was shown (see :meth:`held_plan`); by default the
            plan is built again. Execution still plans from fresh Fabric reads and
            refuses what changed since approval (FR-11).

        Returns
        -------
        dict
            The approval record plus ``not_approved``: requested operations that
            were not ready or had changed since they were reviewed.
        """

        if plan is None:
            plan = self.plan()
        if wave is not None:
            plan = dict(
                plan,
                operations=[op for op in plan["operations"] if op.get("wave") == wave],
            )
        return self._approve(plan, op_ids, fingerprints, "plan_approved")

    def _approve(
        self,
        plan: Dict[str, Any],
        op_ids: Optional[Iterable[str]],
        fingerprints: Optional[Dict[str, str]],
        event: str,
    ) -> Dict[str, Any]:
        state = self._require_connected()
        if self.persistence_error:
            raise MigrationBlockedError(self.persistence_error)
        wanted = set(op_ids) if op_ids is not None else None
        if fingerprints is not None:
            wanted = set(fingerprints) if wanted is None else wanted & set(fingerprints)
        decisions = Decisions(state)
        chosen = [
            op
            for op in plan["operations"]
            if ready_to_approve(op, decisions)
            and (wanted is None or op["op_id"] in wanted)
            and (
                fingerprints is None
                or fingerprints.get(op["op_id"]) == op["fingerprint"]
            )
        ]
        # Content only (never who planned or views it); organization apart.
        selected = {op["op_id"]: approval_key(op) for op in chosen}
        organizations = {
            op["op_id"]: organization_fingerprint(op)
            for op in chosen
            if organization_fingerprint(op)
        }
        if op_ids is not None and fingerprints is None:
            refused = sorted(set(op_ids) - set(selected))
            if refused:
                raise MigrationBlockedError(
                    "Only ready, included operations can be approved; not ready: "
                    + ", ".join(refused)
                )
        record = contract.make_approval(
            state.migration["migration_id"],
            plan,
            selected,
            self._actor_name(),
            organizations=organizations,
        )
        record["session_id"] = self.session_id
        approval = state.put("approvals", record)
        self._event(event, {"plan_id": plan["plan_id"], "operations": len(selected)})
        if not self._try_save("The approval"):
            raise MigrationBlockedError(self.persistence_error)
        self._own_approvals[approval["approval_id"]] = dict(selected)
        result = dict(approval)
        result["not_approved"] = sorted((wanted or set()) - set(selected))
        return result

    # ------------------------------------------------------------------
    # FR-13..FR-18, FR-37 Execution
    # ------------------------------------------------------------------
    def execute(
        self,
        max_ops: Optional[int] = None,
        wave: Optional[str] = None,
        progress: Optional[Callable[[str], None]] = None,
    ) -> Dict[str, Any]:
        """Apply approved operations in dependency order; resumable and batchable.

        Parameters
        ----------
        max_ops : int, default=None
            Stop after this many writes (the rest stays approved for the next call).
        wave : str, default=None
            Run only this wave's operations; other and unassigned work is left as
            it is (AC-53.7).
        progress : typing.Callable, default=None
            ``progress(stage)`` is called as each step of the run starts.
        """

        def stage(text: str) -> None:
            if progress is not None:
                progress(text)

        stage("Reading what other sessions recorded")
        self._execution_plan = None
        self._refresh_for_execution()
        # Approved work is re-planned from fresh reads of what it touches (FR-11).
        targets = self._approved_targets()
        self.read_cache.invalidate(targets)
        held = getattr(self, "_held_plan", None)
        total = len(held[0].get("operations") or []) if held else 0
        stage(
            "Re-checking the approved changes against Fabric"
            + (f" (re-planning {total:,} changes)" if total else "")
        )
        plan = self.plan(
            progress=lambda text: stage(
                f"Re-checking the approved changes against Fabric: {text}"
            )
        )
        # The plan to show after the run starts from this one (plan_after_run).
        self._execution_plan = (plan, self._after_run_key())
        stage("Applying the approved changes in Fabric")
        operations = plan["operations"]
        if wave is not None:
            operations = [op for op in operations if op.get("wave") == wave]
        try:
            return self._run_operations(
                operations,
                max_ops,
                "execution",
                plan_revision=plan.get("revision"),
                progress=progress,
            )
        finally:
            self.read_cache.invalidate(
                targets | _ids_in([op.get("destination") for op in operations])
            )

    def _approved_targets(self) -> set:
        """IDs named by approved operations that have not been applied yet."""

        state = self._require_connected()
        applied = {
            t["task_id"]
            for t in state.records("tasks")
            if t.get("status") == contract.APPLIED
        }
        return _ids_in(
            [
                op_id
                for a in state.records("approvals")
                if not a.get("revoked")
                for op_id in a.get("operations") or {}
                if op_id not in applied
            ]
        )

    def refresh_fabric_reads(self) -> None:
        """Re-read Fabric on the next plan instead of reusing recent planning reads."""

        self.read_cache.invalidate()

    def _refresh_for_execution(self) -> None:
        state = self._require_connected()
        if self.persistence_error:
            raise MigrationBlockedError(
                f"{self.persistence_error} Reconnect once the migration state is available; "
                "the last operation is reconciled before anything is retried."
            )
        self.control.pause_requested = False
        # Adopt what other sessions recorded since this session last read the state.
        try:
            stored = self.store.load(state.migration["migration_id"])
        except Exception as exc:
            raise MigrationBlockedError(
                f"The migration state cannot be read ({safe_detail(str(exc))}); nothing was changed."
            ) from exc
        if stored is not None:
            state.merge_from(stored.to_document())

    def _run_operations(
        self,
        operations: List[Dict[str, Any]],
        max_ops: Optional[int],
        event: str,
        plan_revision: Optional[int] = None,
        progress: Optional[Callable[[str], None]] = None,
    ) -> Dict[str, Any]:
        state = self._require_connected()
        conflicts = [
            lease
            for lease in self.store.leases(state.migration["migration_id"])
            if lease.get("actor") == self._actor_name()
            and lease.get("owner") != self.session_id
            and lease.get("expires_at", 0) > time.time()
        ]
        approvals = self._approvals(current_session=True)
        executor = Executor(
            state,
            self.store,
            self.fabric,
            self.session_id,
            self._actor_name(),
            self.control,
            self.label_calls,
            plan_revision=plan_revision,
            approval_ids={k: v["approval_id"] for k, v in approvals.items()},
            approved_organizations={
                k: v["organization"]
                for k, v in approvals.items()
                if "organization" in v
            },
            progress=progress,
        )
        try:
            summary = executor.run(
                operations,
                {k: v["fingerprint"] for k, v in approvals.items()},
                max_ops=max_ops,
            )
        except PersistenceError as exc:
            self.persistence_error = str(exc)
            return {
                "stopped": "persistence_failure",
                "message": str(exc),
                "last_operation": exc.last_operation,
            }
        summary["conflicting_sessions"] = conflicts
        self._event(
            event,
            {k: len(v) if isinstance(v, list) else v for k, v in summary.items()},
        )
        try:
            self.store.save(state)
        except Exception as exc:
            self.persistence_error = (
                f"The migration state could not be saved ({type(exc).__name__})."
            )
            summary["stopped"] = "persistence_failure"
        return summary

    def pause(self) -> None:
        """Stop scheduling further operations after the current one (FR-18)."""

        self.control.pause_requested = True

    def cancel(self) -> Dict[str, Any]:
        """Cancel remaining approved work; completed results stay recorded (FR-18).

        Cancelling revokes the actor's approvals, so nothing else runs without a
        new approval. Nothing is reversed.
        """

        state = self._require_connected()
        self.control.pause_requested = True
        approved = self.approved_operations()
        if approved:
            revoke = contract.make_approval(
                state.migration["migration_id"],
                self.latest_plan()
                or {"plan_id": None, "revision": None, "fingerprint": None},
                approved,
                self._actor_name(),
            )
            revoke["revoked"] = True
            state.put("approvals", revoke)
        tasks = state.records("tasks")
        result = {
            "applied": sorted(
                t["task_id"] for t in tasks if t.get("status") == contract.APPLIED
            ),
            "uncertain": sorted(
                t["task_id"] for t in tasks if t.get("status") == contract.UNCERTAIN
            ),
            "cancelled": sorted(
                op
                for op in approved
                if (state.get("tasks", op) or {}).get("status") != contract.APPLIED
            ),
            "message": "Cancelled. Completed changes stay recorded and are not reversed; no remote "
            "action is in flight between operations. Uncertain operations may have completed "
            "and are checked before any retry.",
        }
        self._event(
            "execution_cancelled",
            {k: len(v) for k, v in result.items() if isinstance(v, list)},
        )
        if not self._try_save("The cancellation"):
            # Execution in this session stops anyway; others' sessions still see the approvals.
            result["warning"] = (
                f"{self.persistence_error} The approvals were not revoked in the shared "
                "state, so another session could still run them."
            )
        return result

    # ------------------------------------------------------------------
    # FR-30 Resume and handoff
    # ------------------------------------------------------------------
    @_timed("plan.permissions")
    def _annotate_permissions(self, operations: List[Dict[str, Any]]) -> None:
        """Mark what the current actor's preflight shows it cannot do (AC-30.1, AC-30.3).

        What this adds for the actor (blockers, warnings, a ready change blocked) is
        recorded on each operation (``actor_marks``) and the plan is marked with whom
        it was evaluated for, so a saved plan opened by someone else is checked again
        for them (see :meth:`_recheck_for_actor`) rather than shown with another
        person's permissions. Marks from an earlier evaluation are undone first.
        """

        undo_actor_marks(operations)
        before = {
            id(op): (op["status"], list(op["blockers"]), list(op.get("warnings") or []))
            for op in operations
        }
        self._annotate_actor_permissions(operations)
        for op in operations:
            status, blockers, warnings = before[id(op)]
            added = [b for b in op["blockers"] if b not in blockers]
            warned = [w for w in op.get("warnings") or [] if w not in warnings]
            if op["status"] != status or added or warned:
                op["actor_marks"] = {
                    "status": status,
                    "blockers": added,
                    "warnings": warned,
                }
        self.permissions_for = self._permissions_key()

    def _permissions_key(self) -> str:
        """Who a plan's permissions were evaluated for (the actor's identity key)."""

        try:
            identity = self._actor_identity()
        except Exception:  # noqa: BLE001 - unknown actor
            return ""
        who = identity.get("object_id") or str(identity.get("name") or "").casefold()
        # Opaque: plan records keep no tenant or object ID (AC-42.10).
        return (
            contract.payload_hash([identity.get("tenant_id") or "", who]) if who else ""
        )

    def _recheck_for_actor(
        self, plan: Dict[str, Any], operations: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """A saved plan evaluated for someone else is checked again for this actor
        (their own, fresh role reads): who can run what is per person. What each
        change does, its fingerprint and approvals are unchanged.

        A view-time overlay: the re-check works on copies, so the saved rows (and the
        operations read back from them, which are checked against their hashes) are
        never changed."""

        me = self._permissions_key()
        if not me or plan.get("permissions_for") == me:
            return operations
        operations = [_overlay_copy(op) for op in operations]
        if "permissions_for" not in plan:
            legacy_actor_marks(operations)
        if self.preflight_result is None:
            try:
                with timings.phase("permissions.recheck_preflight"):
                    self.preflight()
            except Exception:  # noqa: BLE001 - unknown permissions block nothing
                pass
        with timings.phase("permissions.recheck_annotate"):
            self._annotate_permissions(operations)
        timings.note("plan.saved_permissions_rechecked")
        return operations

    def _annotate_actor_permissions(self, operations: List[Dict[str, Any]]) -> None:
        """Work another actor completed stays recorded and is reused; remaining work
        this actor is not permitted to run stays blocked for someone who is."""

        checks = {
            c["operation"]: c["result"]
            for c in (self.preflight_result or {}).get("checks", [])
        }
        admin = checks.get("Create or update Fabric domains")
        make_workspace = checks.get("Create Fabric workspaces")
        for op in operations:
            if op["kind"] in ("assign_workspace_role", "remove_workspace_role"):
                from sempy_labs.migration._purview_to_fabric._access import (
                    workspace_grant_permission,
                )

                workspace_id = (op.get("destination") or {}).get("workspace_id")
                permission = (
                    workspace_grant_permission(self._planning_fabric, workspace_id)
                    if isinstance(workspace_id, str)
                    else contract.UNKNOWN
                )
                op["actor_permission"] = permission
                if permission != contract.AUTHORIZED and op["status"] == READY:
                    op["status"] = BLOCKED
                    op["blockers"].append(
                        "Workspace Admin permission must be verified before an access change."
                    )
                continue
            if op["kind"] == "create_workspace" and (
                make_workspace == contract.DENIED_PERMISSION
            ):
                op["actor_permission"] = make_workspace
                if op["status"] == READY:
                    op["status"] = BLOCKED
                    op["blockers"].append(
                        "Your identity cannot create workspaces on an assignable capacity; "
                        "it stays available for someone who can."
                    )
                continue
            admin_only = op["kind"] in _ADMIN_ONLY or (
                op["kind"] == "create_tag"
                and (op["destination"].get("scope") or {}).get("type") == "Tenant"
            )
            op["actor_permission"] = admin if admin_only else None
            if (
                admin_only
                and admin == contract.DENIED_PERMISSION
                and op["status"] == READY
            ):
                op["status"] = BLOCKED
                op["blockers"].append(
                    f"Your identity cannot do this (needs {op.get('requires') or 'Fabric administrator'}); "
                    "it stays available for someone who can."
                )
        self._annotate_workspace_writes(operations)
        self._annotate_connection_use(operations)
        # Work that waits for something this actor cannot do is not ready either (AC-44.2).
        by_id = {op["op_id"]: op for op in operations}
        changed = True
        while changed:
            changed = False
            for op in operations:
                if op["status"] != READY:
                    continue
                waiting = [
                    by_id[d]
                    for d in op.get("depends_on") or []
                    if d in by_id and by_id[d]["status"] == BLOCKED
                ]
                if waiting:
                    op["status"] = BLOCKED
                    op["blockers"].append(
                        f"Waiting for its prerequisite '{waiting[0]['title']}' (blocked)."
                    )
                    changed = True

    def _annotate_connection_use(self, operations: List[Dict[str, Any]]) -> None:
        """Work that reads through a Fabric connection this actor cannot use is blocked
        for them (AC-21.1). Connections are per person: a saved plan someone else made
        is checked with this actor's own read, so it is never shown ready and then
        blocked only when it runs."""

        usable: Dict[str, Optional[str]] = {}
        for op in operations:
            if op["status"] in (DONE, NOOP):
                continue
            connection_id = next(
                (
                    i.get("value")
                    for i in op.get("inputs") or []
                    if i.get("aspect") == "connection"
                ),
                None,
            )
            if not connection_id:
                continue
            if connection_id not in usable:
                try:
                    self._planning_fabric.get_connection(connection_id)
                    usable[connection_id] = None
                except Exception as exc:  # noqa: BLE001 - any refusal blocks the use
                    usable[connection_id] = getattr(exc, "kind", None) or "unverifiable"
            kind = usable[connection_id]
            if kind is None:
                continue
            named = next(
                (
                    m.group(1)
                    for w in op.get("warnings") or []
                    for m in [re.match(r"Uses connection '(.+)' \(", str(w))]
                    if m
                ),
                None,
            )
            op["status"] = BLOCKED
            op["blockers"].insert(
                0,
                f"Connection {f'{named!r}' if named else connection_id} cannot be used "
                f"by your identity ({kind}); nothing is retried under other credentials. "
                "Ask its owner to share it with you, or choose another.",
            )

    def _annotate_workspace_writes(self, operations: List[Dict[str, Any]]) -> None:
        """Work in a workspace this actor cannot write to is blocked for them and stays
        for someone who can (AC-30.1); work still to decide only says so.

        "Needs write" leads the blockers, as it also explains reads that fail for this
        actor there (a Viewer cannot list a lakehouse's shortcuts). Work blocked only
        by such reads, or by prerequisites in the same situation, is ready for someone
        who can write (``run_blocked.ready``), so it can be asked of them.

        One cached read of the actor's workspace roles; when they cannot be read,
        nothing is blocked here and Fabric refuses the write when it is run.
        """

        fabric = getattr(self, "_planning_fabric", None) or self.fabric
        try:
            roles = fabric.workspace_roles()
        except Exception:
            roles = None
        for op in operations:
            op.pop("run_blocked", None)
        if roles is None:
            return
        lacking: Dict[str, str] = {}
        for op in operations:
            workspace = (op.get("destination") or {}).get("workspace_id")
            if (
                op["kind"] in WORKSPACE_WRITES
                and isinstance(workspace, str)
                and roles.get(workspace) != "write"
                and op["status"] not in (DONE, NOOP)
                and op.get("included", True)
            ):
                lacking[op["op_id"]] = workspace
        if not lacking:
            return
        by_id = {op["op_id"]: op for op in operations}

        def own_only(op):
            return all(
                b.startswith(_OWN_ACCESS) or b.startswith(_WAITING)
                for b in op["blockers"]
            )

        def deps_in(op, group):
            return all(
                d in group or by_id[d]["status"] in (DONE, NOOP, READY)
                for d in op.get("depends_on") or []
                if d in by_id
            )

        def fixpoint(group, admits):
            changed = True
            while changed:
                changed = False
                for i in lacking:
                    if i not in group and admits(by_id[i], group):
                        group.add(i)
                        changed = True
            return group

        # Ready for someone who can write there: nothing else is in the way.
        runnable = fixpoint(
            {i for i in lacking if by_id[i]["status"] == READY},
            lambda op, g: op["status"] == BLOCKED
            and not open_decisions(op)
            and own_only(op)
            and deps_in(op, g),
        )
        # What someone with write can finish: decide what is open, then run.
        handable = fixpoint(
            set(runnable) | {i for i in lacking if open_decisions(by_id[i])},
            lambda op, g: own_only(op) and deps_in(op, g),
        )
        names: Dict[str, Optional[str]] = {}
        recorded: Optional[Dict[str, str]] = None
        for i, workspace in lacking.items():
            op = by_id[i]
            if workspace not in names:
                try:
                    names[workspace] = fabric.workspace_name(workspace)
                except Exception:
                    names[workspace] = None
                if not names[workspace]:
                    if recorded is None:
                        from sempy_labs.migration._purview_to_fabric import (
                            _destinations as destinations,
                        )

                        try:
                            recorded = destinations.workspace_names(
                                Decisions(self.state)
                            )
                        except Exception:
                            recorded = {}
                    names[workspace] = recorded.get(workspace.lower())
            name = names[workspace] or workspace
            role = _ROLE_TEXT.get(roles.get(workspace), roles.get(workspace))
            opened = open_decisions(op)
            op["run_blocked"] = {
                "workspace_id": workspace,
                "workspace_name": name,
                "role": role,
                # Ready for someone who can write there (as opposed to still open).
                "ready": i in runnable,
                # run: only write is missing; decide: decisions are open too (listed);
                # waits: for work that is; other: blocked for another reason as well.
                "need": (
                    "run"
                    if i in runnable
                    else (
                        "decide"
                        if opened and i in handable
                        else "waits" if i in handable else "other"
                    )
                ),
                "open": opened,
            }
            if op["status"] in (READY, BLOCKED):
                reason = (
                    f"{_NEEDS_WRITE}{name}'; you have {role}. "
                    "Ask someone who can to run it."
                )
                op["status"] = BLOCKED
                op["actor_permission"] = contract.DENIED_PERMISSION
                op["blockers"] = [reason] + [
                    b for b in op["blockers"] if not b.startswith(_NEEDS_WRITE)
                ]
            else:
                warning = (
                    f"You can decide it, but running it needs Contributor on '{name}' "
                    f"(you have {role})."
                )
                if warning not in op["warnings"]:
                    op["warnings"].append(warning)

    # ------------------------------------------------------------------
    # FR-31 Incremental reassessment
    # ------------------------------------------------------------------
    def reassess(self, progress: Optional[ProgressCallback] = None) -> Dict[str, Any]:
        """Re-inventory the source and report deltas against earlier outcomes.

        Nothing is changed: new and changed source objects appear as new,
        unapproved work; deletions and destination edits are reported, never
        deleted or overwritten (FR-31).
        """

        state = self._require_connected()
        previous = state.latest_snapshot(completed_only=True)
        previous_plan = self.latest_plan() or {}
        try:
            previous_operations = (
                self.saved_operations(plan=previous_plan) if previous_plan else []
            )
        except plan_storage.PlanStorageError:
            previous_operations = []
        known = {
            op.get("base_op") or split_generation(op["op_id"])[0]
            for op in previous_operations
        }
        snapshot = self.inventory(progress)
        plan = self.plan()
        approved = self.approved_operations()
        by_id = {op["op_id"]: op for op in plan["operations"]}
        bases = {op.get("base_op", op["op_id"]) for op in plan["operations"]}

        def names(keys):
            objects = {
                o["object_key"]: o
                for o in state.records("source_objects")
                if o["object_key"] in keys
            }
            return sorted(
                str(objects[k].get("name") or k) for k in keys if k in objects
            )[:50]

        source = {"new": [], "changed": [], "removed": []}
        if previous is not None:
            before = {
                o["object_key"]: o["payload_hash"]
                for o in state.records(
                    "source_objects", snapshot_id=previous["snapshot_id"]
                )
            }
            after = {
                o["object_key"]: o["payload_hash"]
                for o in state.records(
                    "source_objects", snapshot_id=snapshot["snapshot_id"]
                )
            }
            source = {
                "new": names([k for k in after if k not in before]),
                "changed": names(
                    [k for k, h in after.items() if k in before and before[k] != h]
                ),
                "removed": names([k for k in before if k not in after]),
            }
        applied = [
            t for t in undo_candidates(state) if t.get("status") == contract.APPLIED
        ]
        drifted, removed = [], []
        for task in applied:
            base = split_generation(task["task_id"])[0]
            if base not in bases:
                removed.append(task["task_id"])
            if effect_kept(self.fabric, task, applied) is False:
                drifted.append(task["task_id"])
        tasks = plan["tasks"]
        new_work = sorted(
            op["op_id"]
            for op in plan["operations"]
            if op["status"] not in (NOOP, DONE)
            and op["included"]
            and op["op_id"] not in tasks
            and op["op_id"] not in approved
            and (op.get("supersedes") or op.get("base_op", op["op_id"]) not in known)
        )
        proposed = sorted(
            op["op_id"]
            for op in plan["operations"]
            if op["status"] == READY
            and op["included"]
            and (tasks.get(op["op_id"]) or {}).get("status") != contract.APPLIED
        )
        report = {
            "snapshot_id": snapshot["snapshot_id"],
            "previous_snapshot_id": (previous or {}).get("snapshot_id"),
            "snapshot_status": snapshot["status"],
            "source": source,
            "new_work": new_work,
            "superseding": sorted(o for o, op in by_id.items() if op.get("supersedes")),
            "proposed_changes": proposed,
            "drifted": sorted(drifted),
            "source_removed": sorted(removed),
            "capability_changes": self._capability_changes(previous, snapshot),
            "titles": {
                **{t["task_id"]: t.get("title") for t in applied},
                **{o: op["title"] for o, op in by_id.items()},
            },
            "message": (
                "Nothing new to change."
                if not proposed
                else f"{len(proposed)} proposed change(s) await review and approval; nothing was changed."
            ),
        }
        self._event(
            "reassessed",
            {
                k: len(v) if isinstance(v, list) else v
                for k, v in report.items()
                if k not in ("source", "titles")
            },
        )
        self.store.save(state)
        return report

    def _capability_changes(self, previous, snapshot) -> List[Dict[str, Any]]:
        """Coverage dispositions that changed; proposed, never activated (AC-31.4, AC-12.3)."""

        if previous is None:
            return []

        def by_capability(snap):
            coverage = self.coverage(snap["snapshot_id"]) or {}
            return {
                c["capability"]: dict(c.get("dispositions") or {})
                for c in coverage.get("by_capability") or []
            }

        old, new = by_capability(previous), by_capability(snapshot)
        changes = []
        for capability in sorted(set(old) | set(new)):
            if old.get(capability) != new.get(capability):
                changes.append(
                    {
                        "capability": capability,
                        "previous": old.get(capability) or {},
                        "current": new.get(capability) or {},
                        "note": "Proposed for review only; earlier mappings stay in place until a "
                        "replacement is explicitly approved.",
                    }
                )
        return changes

    # ------------------------------------------------------------------
    # FR-32..FR-34, FR-50 Undo
    # ------------------------------------------------------------------
    def undo_candidates(self) -> List[Dict[str, Any]]:
        """Completed (or already reversed) changes that can be selected for undo."""

        return undo_candidates(self._require_connected())

    def latest_undo_plan(self) -> Optional[Dict[str, Any]]:
        return self._newest(self._plans_of("undo"))

    def plan_undo(
        self,
        task_ids: Optional[Iterable[str]] = None,
        progress: Optional[Callable[[str], None]] = None,
    ) -> Dict[str, Any]:
        """Plan the reversal of selected completed changes (FR-32).

        Parameters
        ----------
        task_ids : typing.Iterable[str], default=None
            The completed operations to reverse; by default the latest undo selection.
        progress : typing.Callable, default=None
            ``progress(stage)`` is called as each step of planning starts.

        Returns
        -------
        dict
            The undo plan: one reverse operation per selected change, each
            ``ready`` (reversible), ``blocked``, ``manual`` or ``noop``, plus the
            effects that are never reversed. Nothing is changed.
        """

        def stage(text: str) -> None:
            if progress is not None:
                progress(text)

        state = self._require_connected()
        latest = self.latest_undo_plan()
        if task_ids is None:
            task_ids = (latest or {}).get("selection") or []
        task_ids = list(task_ids)
        stage(
            f"Checking {len(task_ids):,} applied change"
            f"{'' if len(task_ids) == 1 else 's'} against Fabric"
        )
        built = UndoPlanner(state, self._planning_fabric, task_ids).build()
        stage("Checking your permissions for each reversal")
        self._annotate_permissions(built["operations"])
        signature = contract.payload_hash(
            [built["selection"]]
            + [
                (op["op_id"], op["fingerprint"], op["status"], op["blockers"])
                for op in built["operations"]
            ]
        )
        if latest is None or latest.get("signature") != signature:
            self._adopt_plan_records(state)
            latest = self.latest_undo_plan()
        if latest is None or latest.get("signature") != signature:
            stage("Saving the undo plan")
            record = contract.make_plan(
                state.migration["migration_id"],
                None,
                (latest or {}).get("revision", 0) + 1,
                built["operations"],
                built["fingerprint"],
                self._actor_name(),
                kind="undo",
            )
            record.update(
                kind="undo", selection=built["selection"], signature=signature
            )
            latest = self._save_plan(
                state, "undo", record, built["operations"], "undo_planned"
            )
        plan = dict(latest)
        plan.update(
            operations=built["operations"],
            not_reversed=built["not_reversed"],
            unknown=built["unknown"],
            tasks={t["task_id"]: t for t in state.records("tasks")},
            approved=self.approved_operations(),
        )
        return plan

    def approve_undo(
        self,
        op_ids: Optional[Iterable[str]] = None,
        fingerprints: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Explicitly approve reversible operations of the current undo plan (AC-32.3)."""

        return self._approve(self.plan_undo(), op_ids, fingerprints, "undo_approved")

    def execute_undo(
        self,
        max_ops: Optional[int] = None,
        progress: Optional[Callable[[str], None]] = None,
    ) -> Dict[str, Any]:
        """Run approved reversals in dependency order (FR-33); unapproved ones never run.

        ``progress(stage)``, when given, is called as each step starts.
        """

        def stage(text: str) -> None:
            if progress is not None:
                progress(text)

        stage("Reading what other sessions recorded")
        self._refresh_for_execution()
        targets = self._approved_targets()
        self.read_cache.invalidate(targets)
        stage("Re-checking the approved reversals against Fabric")
        operations = self.plan_undo(
            progress=lambda text: stage(
                f"Re-checking the approved reversals against Fabric: {text}"
            )
        )["operations"]
        stage("Reversing the approved changes in Fabric")
        try:
            return self._run_operations(operations, max_ops, "undo_execution")
        finally:
            self.read_cache.invalidate(
                targets | _ids_in([op.get("destination") for op in operations])
            )


def _holding_maintenance(method: Callable) -> Callable:
    """Run a long step with the store's background maintenance deferred until it ends."""

    import functools

    @functools.wraps(method)
    def run(self, *args, **kwargs):
        hold = getattr(self.store, "hold_maintenance", None)
        with hold() if callable(hold) else contextlib.nullcontext():
            return method(self, *args, **kwargs)

    return run


for _name in ("connect", "inventory", "plan", "execute"):
    setattr(
        MigrationSession, _name, _holding_maintenance(getattr(MigrationSession, _name))
    )
