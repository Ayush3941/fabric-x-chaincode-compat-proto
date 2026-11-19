# Chaincode Deployment

The compatibility CLI exposes one lifecycle operation: `install`. It prepares an
unsigned native Fabric-X deployment transaction. The existing `fxconfig` tool
handles administrator endorsement, signature merging, submission and finality.
No lifecycle RPC service, package database, organizational approval store or
initialization-marker transaction is used.

## Deployment workflow

Run these commands from the repository root after creating the namespaces and
building `compatibility_service/bin/orchestrator` and `bin/fxconfig`:

```bash
export FABRIC_LOGGING_SPEC=error

./compatibility_service/bin/orchestrator lifecycle install -c fxconfig/admin-org0.yaml -n sample -v 1.0 --sequence 1 --output artifacts/deployments/sample/unsigned.json

./bin/fxconfig tx endorse artifacts/deployments/sample/unsigned.json --config fxconfig/admin-org0.yaml --output artifacts/deployments/sample/org0.json
./bin/fxconfig tx endorse artifacts/deployments/sample/unsigned.json --config fxconfig/admin-org1.yaml --output artifacts/deployments/sample/org1.json
./bin/fxconfig tx merge artifacts/deployments/sample/org0.json artifacts/deployments/sample/org1.json --output artifacts/deployments/sample/merged.json
./bin/fxconfig tx submit artifacts/deployments/sample/merged.json --config fxconfig/admin-org0.yaml --wait
```

Both administrators endorse the **same unsigned file**. Generating an independent
file for each organization produces different transaction IDs and cannot be
merged. Expect `Transaction status: COMMITTED` before invoking the chaincode.
Preparing or endorsing the file does not activate the definition.

## Install

`install` accepts `--name` (`-n`), `--version` (`-v`), `--sequence`, `--output`,
`--config` (`-c`) and optional `--deployment-namespace` (default `0`). The
Orchestrator's `lifecycle-namespace` setting must point to that same namespace. Its config
uses the same native YAML as `fxconfig`, including `orderer.channel`, `queries`
and inherited TLS settings. Run from the repository root so relative certificate
paths resolve consistently. Only Query Service reads are performed; the
administrator's enrollment private key is not used during preparation.

The builder verifies that the deployment namespace exists, opens a repeatable
read view, validates the current definition and next sequence, and exports the
native transaction using the `{"txID": "...", "tx": {...}}` JSON envelope.
It prints `unsigned: true` and `submitted: false`. Output directories are created
as needed. Failed validation leaves an existing output file unchanged.

The artifact contains no endorsements, runtime addresses or SDK transaction
metadata. Its authoritative definition is a ledger write. Keeping metadata empty
also matches the pinned `fxconfig` namespace-signing implementation.

## Administrator authorization

The sample deployment namespace policy is:

```text
AND('org-0.admin','org-1.admin')
```

Fabric-X verifies these signatures when validating the deployment transaction.
A single administrator, ordinary organization members, or a transaction modified
after endorsement cannot satisfy that policy. Preparation is unsigned and does
not grant permission to deploy. The channel's `LifecycleEndorsement` policy
separately governs native namespace creation and policy updates.

An existing namespace retains its existing policy; `create-namespace.sh` skips
namespaces already present. Update that policy through `fxconfig`, or use a fresh
demo ledger, before relying on administrator-only deployment.

## Committed definition and MVCC

A logical chaincode is identified by **channel + name**. Version is descriptive;
sequence starts at `1` and increases by one for every definition update, including
updates across versions. The application namespace and its state are unchanged.

Within the deployment namespace the transaction writes:

| Key | Value | Dependency |
|---|---|---|
| `_lifecycle/channels/<channel>/chaincodes/<name>` | Current definition: schema, channel, name, version, sequence | Existing row version or absence |
| `_lifecycle/channels/<channel>/index/high_watermark` | Next deployment index number | Existing row version or absence |
| `_lifecycle/channels/<channel>/index/<20-digit-number>` | Definition identity and revision | Key must be absent |

Channel/name path components are escaped. The namespace policy version is also
included in the native transaction. Concurrent deployments generated from the
same watermark can conflict; regenerate the losing artifact from current ledger
state and repeat endorsement. Never edit an already endorsed artifact.

Sequence checks are performed by the builder. Fabric-X enforces the namespace
policy and native MVCC dependencies; it does not interpret this compatibility
layer's definition JSON as a built-in chaincode lifecycle.

## Startup and lazy refresh

At startup each Orchestrator reconstructs active definitions using the committed
index. Before selecting a definition for a request, it checks the watermark and
loads any new records under one Query Service view. It caches only active
revisions and current runtime bindings; there is no background watcher.
Gateway Submit also refreshes the definition before validating a prepared
transaction, so an endorsement from a superseded revision must be obtained again.

Runtime endpoints remain in static YAML or the user-owned resolver. Resolution
uses channel, organization, name, active version and sequence. Configure each
organization's new runtime mapping before using an upgrade. Changed definitions
invalidate cached runtime bindings. No local install, package ID or approval is
needed when another instance starts.

## Upgrades

Generate the next artifact with the same name and incremented sequence, for
example `-n sample -v 2.0 --sequence 2`, then repeat endorsement, merge and submit.
The old revision remains active until the new deployment commits. Existing
Orchestrators learn the update lazily; new instances load it at startup. Business
state remains in the application's existing namespace.

## Application initialization

The deployment definition has no `init_required` or `initialized` fields. Normal
invocation and evaluation are available immediately after deployment. Functions
such as `Initialize` and `InitLedger` are ordinary application calls, and the
chaincode owns their authorization and repeat-initialization behavior.

For chaincodes that specifically use the shim `Init()` entry point, custom
`invoke --is-init` and Gateway `endorse --is-init` still set the signed proposal's
`IsInit` flag. This is dispatch only: it creates no lifecycle marker and provides
no once-per-sequence guard. Evaluate does not dispatch Init. A submitted call
still needs valid Fabric-X writes to commit.

## Migration

This workflow uses deployment schema `3`. Earlier definitions containing package
approvals or initialization markers are rejected with a redeployment error.
Use a fresh prototype ledger and deploy through the new workflow. Old lifecycle
commands and the lifecycle gRPC service have been removed; use Query Service or
block tools to inspect the committed deployment records.
