# Compatibility Service

This module contains the client CLI, orchestrator server, embedded helper path,
shim bridge, deployment cache, and resolver clients used by the repository-root
demo.

Use the root [README.md](../README.md) for the full end-to-end runbook.

## Binaries

```text
cmd/client         custom ProcessProposal query/invoke
cmd/gateway_client official Go Gateway SDK evaluate/endorse/submit/commitstatus
cmd/orchestrator   serves ProcessProposal and Gateway APIs; exports unsigned deployments
```

Build:

Run this module's commands from `compatibility_service`.

```bash
go build -o bin/client ./cmd/client
go build -o bin/gateway_client ./cmd/gateway_client
go build -o bin/orchestrator ./cmd/orchestrator
```

## Packages

```text
pkg/orchestrator   coordinates execution, lifecycle, policy, submit, finality
pkg/client         shared CLI configuration, arguments, identity, and TLS setup
pkg/auth           shared enrollment MSP verification and policy evaluation
pkg/helper         runs one chaincode execution and builds Fabric-X endorsement material
pkg/shim           speaks Fabric CCAAS shim messages to the external chaincode
pkg/lifecycle      native deployment artifact builder and active-definition cache
pkg/ccresolver     JSON-over-gRPC resolver API shared with sample resolvers
pkg/config         YAML config structs and TLS/client helpers
```

## Execution Path

```text
client CLI
  -> orchestrator ProcessProposal
  -> verify original client proposal and authorize chaincode/namespace
  -> local helper
  -> shim adapter
  -> external chaincode service
  -> Fabric-X endorsement material
  -> remote orchestrators when namespace policy requires them
  -> canonical result comparison
  -> endorsement merge
  -> Fabric-X orderer submit
  -> Notification Service finality
```

The helper does not write committed state directly. It reads committed values
through the Fabric-X Query Service and records local read/write effects in the
execution context. Those effects are converted into Fabric-X endorsement
material after chaincode returns.

`gateway_client evaluate` reuses the existing client configuration and transaction JSON
while calling the official Go Gateway SDK. It constructs contract name
`<name>:<namespace>` from the usual flags, prints the raw chaincode response,
and accepts `--target-orgs` for explicit organization selection. `Evaluate` and
custom Query share execution logic in the existing Orchestrator files.
`gateway_client endorse` writes an SDK `PreparedTransaction` to `--output`.
Use `endorse --is-init` only when the application needs shim `Init()` dispatch.
There is no lifecycle initialization gate or marker. The CLI sets
`ChaincodeInput.IsInit` before the SDK signs the proposal; Evaluate cannot use it.
`gateway_client submit transaction.pb` checks the original identity and channel,
then lets the SDK sign and submit it without re-executing chaincode or waiting
for finality. `gateway_client commitstatus --tx-id ID` uses an independently
signed SDK status request; its reader can differ from the submitting client.
All SDK commands support `--timeout` and use the existing client YAML format.
The custom binary exposes only `query` and `invoke`.
Gateway `Endorse` and custom Invoke also share their execution and endorsement
stage. Endorse returns an unsigned prepared envelope understood by the SDK;
Invoke continues into submission and finality. Gateway `Submit` verifies the
client-signed prepared envelope and native namespace policy, then uses the same
ordering stage as Invoke. It returns an ordering acknowledgment without waiting
for finality. `CommitStatus` verifies the signed status request and returns a
recorded outcome or waits for finality within that request. Notification recovery
queries stop when the status request ends. Gateway `ChaincodeEvents` reuses
event decoding with custom Invoke and reads committed blocks for live delivery,
replay, and checkpoints. It authenticates subscribers independently of execution
and stops its backend cursor when a subscriber disconnects. See
[Gateway evaluation](../docs/architecture.md#gateway-evaluate) and
[Gateway endorsement](../docs/architecture.md#gateway-endorse), followed by
[Gateway submission](../docs/architecture.md#gateway-submit) and
[Gateway commit status](../docs/architecture.md#gateway-commitstatus), and
[Gateway events](../docs/architecture.md#gateway-chaincodeevents) for the protocol,
and the root runbook for runnable commands.

The transaction store retains pending requests only. Confirmed final outcomes
and definite failures are removed; historical Invoke/Submit responses are not
cached. Clients can read old outcomes through `CommitStatus`. Later submissions
can trigger one bounded asynchronous maintenance pass without waiting for it.
See [Finality](../docs/architecture.md#finality). Deployment transactions are
submitted and observed by `fxconfig`, separately from this application store.

## Deployment Model

`orchestrator lifecycle install` is the only lifecycle command. From the root,
it reads the native `fxconfig/admin-org0.yaml`, validates channel/name/version/
sequence against committed state, and exports one unsigned deployment artifact.
Administrators endorse that same artifact with `fxconfig tx endorse`, combine
signatures using `tx merge`, then use `tx submit --wait`.

The deployment namespace's admin policy enforces authorization. There are no
lifecycle RPCs, installed packages, local approvals or initialized markers.
Committed definitions are loaded at startup and refreshed lazily during use.
Version is descriptive; sequence advances across versions for one channel/name.
Runtime addresses remain in static/dynamic resolver configuration.
See [deployment workflow and ledger records](../docs/lifecycle.md).

## Resolver Model

CCAAS and remote orchestrator endpoints can be configured statically or resolved
lazily through the resolver API.

Remote orchestrator resolution is MSP-based:

```text
namespace policy says: need org-0
resolver returns: ordered org-0 orchestrator candidates
orchestrator verifies: distinct signer identities until the policy is satisfied
```

Returned certificates are validated against `proposal-auth.msps`; namespace
policies determine which roles and identities must endorse. Multiple signers
from the same MSP can be collected when needed, and the final signature set is
verified locally before submission. Each instance uses its configured signing
identity, so multiple endpoints sharing a certificate count as one signer.

The resolver request includes `requester_msp_id`, `target_msp_id`, channel,
namespace, chaincode name, version, and sequence. A user-owned resolver can use
those fields for health checks, locality, routing, load preference, or failover.

## Config Files

```text
sampleconfig/client.yaml          org0 client CLI config
sampleconfig/client-org1.yaml     org1 client CLI config
sampleconfig/orchestrator.yaml    org0 orchestrator on 127.0.0.1:9102
sampleconfig/orchestrator0B.yaml  second org0 orchestrator on 127.0.0.1:9103
sampleconfig/orchestrator1.yaml   org1 orchestrator on 127.0.0.1:9202
../fxconfig/admin-org0.yaml       native org0 admin config, used from the root
../fxconfig/admin-org1.yaml       native org1 admin config, used from the root
```

`install` and `fxconfig` share the native root-level admin YAML. Preparation reads
the Query Service directly; it does not connect to an Orchestrator endpoint.

Orchestrator configs require `proposal-auth.msps` and `proposal-auth.rules`.
These configure enrollment MSP trust and invocation permissions, independently
of connection TLS. See [proposal authentication](../docs/architecture.md#proposal-authentication)
for the configuration and rejection behavior.

## Tests

```bash
go test ./pkg/... ./cmd/...
go test -tags=e2e ./integration/e2e -count=1 -timeout=30m -v
```

Run the e2e tests after the Fabric-X network is up. The test harness starts its
own orchestrators and CCAAS processes. `TestClientProposalAuthentication` checks
both admission paths over mTLS and writes its committed transaction result to
`../runtime/compatibility_service/e2e/proposal-auth-result.json` for block inspection.
