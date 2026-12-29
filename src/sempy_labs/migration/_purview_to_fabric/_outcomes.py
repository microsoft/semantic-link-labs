"""The outcomes the tool shows for every operation, mapped in one place.

The engine sorts each operation into a bucket (see ``_policy.BUCKETS``). The UI shows
those buckets as display outcomes, including a separate outcome for write access.
The mapping is shipped to the browser as data, so the widget, the
policy impact bar and the overview always agree.
"""

from typing import Any, Dict, List, Mapping

# Each outcome: its key, label, SLL tone (sllsKit chip colors), a one-line meaning,
# and the engine buckets it covers. "Needs you" also counts its questions apart (the
# open Worklist cards), which is the single "decisions left" number.
OUTCOMES: List[Dict[str, Any]] = [
    {
        "key": "automatic",
        "label": "Automatic",
        "tone": "ready",
        "text": "Planned by a rule or ready; runs after you approve it",
        "buckets": ["settled", "approve", "review", "waiting", "done"],
    },
    {
        "key": "needs",
        "label": "Needs you",
        "tone": "needs",
        "text": "A decision is still open",
        "buckets": ["left"],
    },
    {
        "key": "write",
        "label": "Needs someone with write",
        "tone": "blocked",
        "text": "Hand off to someone who can write to the destination workspace",
        "buckets": ["write"],
    },
    {
        "key": "blocked",
        "label": "Blocked",
        "tone": "blocked",
        "text": "Review what is preventing the change from running",
        "buckets": ["blocked"],
    },
    {
        "key": "manual",
        "label": "Manual",
        "tone": "guided",
        "text": "A task someone does manually in Fabric",
        "buckets": ["guided"],
    },
    {
        "key": "later",
        "label": "Later",
        "tone": "deferred",
        "text": "Kept in the migration record for later",
        "buckets": ["deferred"],
    },
    {
        "key": "skipped",
        "label": "Skipped",
        "tone": "excluded",
        "text": "Out of scope or nothing to change",
        "buckets": ["hidden"],
    },
]

# Notes shown under an outcome for the buckets worth naming separately.
SUB_NOTES: Dict[str, str] = {
    "approve": "recommended, ready",
    "review": "you answered, ready",
    "waiting": "waiting on other work",
    "done": "done",
    "blocked": "blocked",
}


# The operation's display outcome when policy buckets are unavailable.
STATUS_OUTCOME: Dict[str, str] = {
    "needs_decision": "needs",
    "blocked": "blocked",
    "guided": "manual",
    "manual": "manual",
    "deferred": "later",
    "excluded": "skipped",
}


def outcome_of_status(status: Any) -> str:
    """The outcome of an operation status; anything else planned is Automatic."""

    return STATUS_OUTCOME.get(str(status or ""), "automatic")


def outcome_of_bucket(bucket: Any) -> str:
    """The outcome of a policy bucket (``settled``, ``left``, ``guided`` ...)."""

    return next(
        (o["key"] for o in OUTCOMES if str(bucket or "") in o["buckets"]), "automatic"
    )


def five_outcomes(counts: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Display outcomes for a dict of policy bucket counts."""

    result = []
    for outcome in OUTCOMES:
        parts = {b: int(counts.get(b) or 0) for b in outcome["buckets"]}
        result.append(
            {
                "key": outcome["key"],
                "label": outcome["label"],
                "tone": outcome["tone"],
                "count": sum(parts.values()),
                "parts": parts,
            }
        )
    return result
