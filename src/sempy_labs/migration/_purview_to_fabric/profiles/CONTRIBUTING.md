# Contributing a PV2Fab policy profile

A **profile** is a named, versioned set of rules, mappings and a target-architecture
structure that a Purview-to-Fabric migration can adopt in one click (Decide > Policy).
Profiles are **data, never code**: YAML or JSON, validated on load and on import, and
treated as untrusted (FR-92, AC-92.15). This folder ships with the package; each file
here is a shipped profile.

| Profile | Id | For |
|---|---|---|
| Microsoft default | `microsoft-default` | Today's built-in recommendations, made explicit (AC-92.17) |
| Conservative / regulated | `conservative` | Nothing settled; a person decides every change (AC-92.19) |
| Fast lift-and-shift | `fast-lift-and-shift` | Fewer stops, reversible mistakes accepted |

## File format

```yaml
schema: p2f-policy/1          # versioned wire identifier; unchanged for saved policies
id: my-org-profile            # lowercase letters, digits, hyphens (2-80)
name: My organization          # shown on the profile card
version: 1.0.0                 # semantic version: any change bumps it
publisher: Contoso Data Office
description: One paragraph: who it is for and what it does differently.
extends: microsoft-default@1.0.0   # optional: inherit rules, mappings and structure
refs: [https://...]            # optional sources
structure: {...}               # optional: the target architecture template (FR-86)
mappings: {...}                # optional: concept and landing mappings (FR-93)
overrides:                     # optional: change inherited rules by id
  defer-stale: {params: {days: 730}}
  ask-medium-low: {outcome: decide}
rules: [...]                   # new rules, or a full replacement of an inherited id
```

Limits: at most 500 rules and 256 KB. Text is bounded and escaped when shown. An
invalid profile is refused with every reason listed; nothing is adopted.

## Rules

```yaml
- id: defer-sandbox-collections        # stable; never reuse an id for another meaning
  title: Defer everything in sandbox collections    # a sentence; {param} shows a chip
  outcome: defer          # settle | decide | ask | defer | hide
  stage: triage           # structure | landing | content | triage (evaluated in order)
  priority: 40            # higher wins inside a layer
  safety: false           # a safety ask/defer/hide beats any settle (except the person's own decision)
  enabled: true
  confidence: high        # the rule's confidence, shown next to the recommender's
  params: {words: [sandbox, personal]}
  when:                   # all must hold; a list means any of
    type: [shortcut, mirror]
    collection_path: {glob: "*sandbox*"}
  then: {}                # actions; defer and hide need none
  rationale: Why this is a good default.
  refs: [R21, https://...]
```

**Outcomes.** *settle* records the decision and marks ready work *settled by policy*
(approved in Run with one action, never automatically); *decide* records it for normal
approval; *ask* records nothing and keeps the work for a person; *defer* records a
review status *deferred* (optionally `until` a wave, date or `capability:<name>`);
*hide* records *excluded* (always counted, showable, and counted as intentionally
excluded in the closeout).

**Facts** (`when` keys): `type`, `kind`, `aspect`, `status` (not on deciding rules),
`disposition`, `recommended`, `confidence`, `source`, `source_family`, `source_type`,
`account`, `collection`, `collection_path`, `domain`, `domain_level`, `domain_status`,
`name`, `qualified_name`, `exists_in_fabric`, `fabric_value_empty`, `on_mirror`,
`label`, `label_priority`, `highly_confidential`, `curated`, `has_owner`,
`has_description`, `has_term`, `certified`, `age_days`, `deleted`, `empty`,
`system_object`, `duplicate`, `group_size`, `creates_workspace`, `concept`,
`item_count`. A fact that cannot be read is *unknown*: no condition on it holds, not even
a negation (AC-92.11).

**Operators:** a value (equality, case-insensitive), a list (any of), `not`, `glob`,
`contains`, `tokens` (any word of the value), `min`, `max`, `in`. There is no regular
expression and no code.

**Actions** (`then` keys): `accept: recommendation` (the built-in recommender's answer),
`accept: connection` (the connection whose endpoint names the account), `choice:
{aspect, value}`, `value: {transform: clean, truncate: true}` (descriptions),
`destination: {workspace, lakehouse}` (name patterns with `{domain}`, `{source}`,
`{source_family}`, `{account}`, `{collection}`, `{stage}`, `{name}`), `review`,
`assign`, `wave` (`pilot`, `by_label` or a name), `priority`, `confidence`, `note`.

## Precedence (AC-92.4)

1. The person's own per-item decision (Make exception).
2. The person's own rules (and their edits of profile rules).
3. The profile's rules.
4. The built-in recommender (a recommendation only).

Inside a layer: priority, then the rule with more conditions, then file order. Two rules
of the same rank that give different values for one aspect are a reported conflict.

## What a profile can never do

Rule outcomes are inputs to planning. They cannot relax any safety requirement: approval
before writes, fingerprints and digests, never overwriting or truncating, labels never
weakened, connections never created, the source never written, agents never approving or
executing (AC-92.7). Shipped profiles never settle a domain admin grant, a default label
or certifiers (FR-88), and always defer data products (AC-92.20).

## Versioning (AC-92.16)

Change the `version` whenever anything changes. A migration pins the profile it adopted
(id, version, hash and the profile itself); a new version shows as *Update available*
with a diff ("+12 settled, -25 deferred") and changes nothing until the person adopts it.
Their edits and own rules are kept.

## Checklist for a pull request

- [ ] The file validates: `python -c "from sempy_labs.migration._purview_to_fabric import _policy; print(_policy.profiles())"`.
- [ ] Every rule has a sentence title, a rationale and at least one reference.
- [ ] `pytest tests/purview_to_fabric/test_policy.py` passes (it checks every shipped profile).
- [ ] The simulation on a test estate looks right (Decide > Policy, before saving).
