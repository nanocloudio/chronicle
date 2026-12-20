# Multi-version pipelines

This document describes how a pipeline runs several versions of its program at
once, how a version is named and loaded, and how a release reaches a fleet.

A single pipeline instance can hold several versions of its program at once and
choose one per record: the default, or the version the record's selector names.
A version is a tag bound to a content digest (an 8-byte sha256 prefix of its
program), and a tag is bound once, so the same tag runs the same bytecode on
every instance in a fleet. A fleet can run mixed versions during a rollout
without a separate deployment per version. A record that names a version is
never served under another. One that names none runs its instance's default,
which can differ between instances mid-rollout.

## Version selection

Each record carries its version selector in field `255` of the [record
frame](engines.md#the-typed-record-frame). Whatever produces the record sets it;
an HTTP front end, for example, would fill it from a request header. For each
record, the pipeline resolves the selector against its loaded [version
table](../../modules/common/version_core.rs):

- an empty selector takes the default version;
- a tag takes the version bound to that tag;
- anything else fails closed. The record is refused rather than run under
  another version, and counted in the `unavailable` metric (a split of
  `inputs_failed`). Nothing goes downstream. If the record belongs to an
  exchange, that exchange is answered `503`, the canonical status of the
  exchange contract's BUSY outcome: the request may be repeated, here once the
  version arrives or at another instance.

Selection is per pipeline instance: each instance reads field 255 of the record
it is given and resolves it against its own table.

Source: `modules/common/version_core.rs`.

## Tags are immutable

A tag names one program for good, so a pinned tag means the same thing on every
instance. Two checks hold it:

- On the device, an add that names a tag already held with a different digest is
  refused (`TagRebound`) and the table is left untouched. The same tag with the
  same digest changes nothing, the default included.
- The platform that commits a release calls `ManifestRef::validate_successor`
  first, which refuses a manifest that rebinds a tag its predecessor bound, and
  the `Reconciler` refuses a manifest that rebinds a tag the instance holds,
  before it writes any control message.

Changed code ships under a new tag. The table holds `MAX_VERSIONS` (8) entries,
and the reconciler only adds, so drained versions are removed explicitly. It is
bounded in bytes too: `VBIN_BUF` for every version's programs together, and
4096 for one control message. `validate()` checks neither; the
device refuses what does not fit and keeps the table it has.

The device does not recompute a version's digest: the digest is computed by the
control plane and carried in the add message. A tag dropped from a release and
later reintroduced with new content is caught on every instance that still holds
it; keeping a write-once record of every tag ever bound is the replicated
store's job.

Source: `modules/common/version_core.rs`, `modules/common/release_core.rs`.

## Hot reload

The version table changes at run time through the module's `control` port (a
`ctrl_input`). There are four control ops (`version_core::vctl`):

- `ADD_VERSION` loads a version from bytecode, and `ADD_VERSION_IR` from checked
  IR that the device lowers itself. Neither disrupts traffic: a record in flight
  keeps the version it already resolved. A held tag must arrive with the digest
  it holds.
- `SET_DEFAULT` repoints the default: a blue-green flip.
- `REMOVE_VERSION` drops a drained version and frees its table entry. The
  default is never removed (`RemovesDefault`); flip it first.

None of these needs a restart or drops a request. `ADD_VERSION` followed by
`SET_DEFAULT` is a cutover, and a later `SET_DEFAULT` back is a rollback. A
control message the table refuses is counted in `rejected` and never touches the
active table.

Source: `modules/common/version_core.rs` (`vctl`),
`modules/common/pipeline_reload_core.rs`.

## Release manifests

The control-plane unit is a release manifest
([`release_core.rs`](../../modules/common/release_core.rs) `ManifestRef`): the
set of versions and which tag is the default.

- `validate()` checks that the manifest can be represented before it is used: a
  bounded count, tag and program lengths, digest width, unique tags, and a
  default that names a version. A bad manifest can never produce a param that
  serves the wrong version.
- `validate_successor()` checks it against the release before it: no tag
  rebound.
- `chronicle release <default_tag> <tag>:<prog_hex>…` validates a manifest and
  builds the `versions` param a pipeline loads at startup
  (`version_core::build_versions_param`).
- `Reconciler::reconcile` turns a manifest into the control messages that
  converge a running instance (`add_version_msg`, `set_default_msg`).
- `chronicle release-ctl add|default|remove <tag> [prog_hex]` builds one control
  message by hand, for an operator acting on a single instance.

The version-table byte layout has one writer,
`version_core::write_version_entry`, shared by the param builder and the
device's in-place reload.

Source: `modules/common/release_core.rs`.

## Fleet propagation

A release is committed once to a replicated key/value store at a monotonically
increasing revision, and every instance that takes its messages converges on it:

<p align="center">
  <img src="../diagrams/fleet.svg"
       alt="A controller validates a release against its predecessor and commits it to a replicated store at a revision. Every instance fetches it; its reconciler diffs it against the version table and sends the pipeline's control port the missing versions, then the default flip."
       width="920">
</p>

`release_core::Reconciler` is the instance side of that loop. The controller,
the store, and the loop that fetches a snapshot and hands it to the reconciler
belong to the deploying platform; no graph in this repository runs them. Given a
snapshot, the reconciler diffs it against the instance's version table and
returns the control messages that converge it: the versions it lacks, then the
default flip. A revision no newer than the last one applied changes nothing, so
a late or repeated snapshot cannot undo a newer one.

The reconciler counts a revision as applied once it has written the messages. It
does not hear whether the pipeline took them: a pipeline that refuses one (a
full table) counts it in its `rejected` instrument and stays behind until a
newer revision. The platform watches that count.

## Consistency during a rollout

Because a tag is bound to one digest, the same committed manifest yields
identical bytecode on every instance. Mid-rollout, instances may hold different
sets of loaded versions, but:

- a pinned tag resolves to the same digest everywhere, and runs only where it is
  loaded;
- an instance behind the current revision fails closed for a version it has not
  yet loaded, answering `503`, so the requester can retry an instance that has
  caught up;
- a default flips only after the versions it needs are added.

A request that names a version gets that version or a `503`. A request that
names none may get the old default from one instance and the new one from
another until the rollout ends; pin the version where that matters.

## Related documentation

- [engines.md](engines.md): the pipeline module that runs the version table
- [model.md](model.md): content-digest identity
- [../guides/running.md](../guides/running.md): the toolchain applet
