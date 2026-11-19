# Fabric-X Chaincode Compatibility Prototype

This repository runs Go Fabric chaincode using supported shim APIs as an external
chaincode service, preserving its business logic and committing state changes
through Fabric-X.

The default demo starts two application organizations, deploys
a chaincode definition, and collects endorsements from both organizations.
It submits through the custom client and Go Gateway SDK, waits for finality,
and dumps their committed blocks.

```text
client
  -> org0 orchestrator -> org0 CCAAS
  -> org1 orchestrator -> org1 CCAAS
  -> merge matching endorsements
  -> Fabric-X orderer -> committer -> finality
```

Committed blocks are stored under `runtime/committer/ledger` and can be
inspected with `bin/block-dump`.

## Capabilities

- External Go chaincode through `shim.ChaincodeServer`
- MSP namespace policies and Fabric-X threshold-rule namespace policies
- Policy-aware selection of distinct signing identities and signature verification before submission
- Two-organization endorsement for namespace `1`
- Original client proposal signature/MSP verification and invocation permissions
- Go Fabric Gateway SDK Evaluate, Endorse, Submit, CommitStatus, and ChaincodeEvents using `<name>:<namespace>` routing
- Unsigned chaincode deployment export with native fxconfig administrator endorsement and submission
- Ledger-backed active definitions, startup reconstruction and lazy upgrade refresh
- Static or resolver-based CCAAS endpoint lookup
- Static or resolver-based remote orchestrator lookup
- Multiple orchestrator candidates per organization
- `GetState`, `PutState`, and `DelState` with committed-state reads
- `GetArgs`, `GetStringArgs`, `GetFunctionAndParameters`
- `GetTxID`, `GetChannelID`, `GetCreator`, `GetBinding`, `GetDecorations`
- `GetSignedProposal`, `GetTransient`, `GetTxTimestamp`
- `CreateCompositeKey`, `SplitCompositeKey`
- `shim.Success`, `shim.Error`, `shim.OK`, `shim.ERROR`
- Named chaincode event through `SetEvent`
- Fabric Samples Asset Transfer Events through the Fabric Contract API and CCAAS

Range, rich, and history queries, private data, key-level endorsement, and
chaincode-to-chaincode invocation are outside the current implementation. The
CCaaS connector currently uses unencrypted local connections; client, resolver,
and inter-Orchestrator connections in the demo use mTLS.

## Layout

```text
compatibility_service/       orchestrator, embedded helper path, lifecycle, client CLI
sample_external_chaincode/   sample external Go chaincode service
sample_external_resolver/    sample user-owned resolver service
cmd/block-dump/              readable committed block dump
cmd/rws-smoke/               low-level Fabric-X RW-set smoke client
scripts/                     build, setup, start, stop, reset helpers
fxconfig/                    namespace and chaincode deployment configs for fxconfig
networkconfig/               crypto and channel config inputs
committerconfig/             Fabric-X committer configs
ordererconfig/               Arma orderer configs
artifacts/                   generated crypto/config artifacts, ignored
runtime/                     logs and committer ledger, ignored
storage/                     Arma runtime storage, ignored
bin/                         generated Fabric-X tools, ignored
```

## Requirements

The commands below use Bash on Linux with standard Unix tools (`awk`, `sed`,
`tar`, and `pkill`). Install these prerequisites and make sure your user can run
`docker ps` without `sudo`:

```text
docker with the Compose plugin and a running daemon
go 1.26.8 or later
git
make
nc
openssl
python3
bash
```

By default, `scripts/build-images.sh` clones pinned Fabric-X sources into
`third_party/.build`. Set `USE_LOCAL_REPOS=1` only when using sibling local
checkouts.

The first build downloads dependencies and compiles the tools and both Docker
images, so it can take several minutes. Ledger resets reuse these built tools
and images.

The default local Docker images are
`hyperledger/arma-4p1s:v1.0.3-project` and
`hyperledger/committer-test-node:v1.0.4-project`, matching the pinned Orderer
and Committer releases. The `cryptogen`, `configtxgen`, and `fxconfig` tools are
built from Fabric-X `v1.0.1`. The image versions are visible in `docker ps`; `-project`
identifies locally built images. If you override the source refs, also set
`ORDERER_IMAGE` and `COMMITTER_IMAGE` to matching image tags when building and
starting the network.

## 1. Start Fabric-X

Run from the repository root:

```bash
./scripts/build-images.sh
./scripts/generate-artifacts.sh
./scripts/start-network.sh
./scripts/create-namespace.sh
```

`create-namespace.sh` creates:

```text
namespace 0: AND('org-0.admin','org-1.admin') (deployment records)
namespace 1: AND('org-0.member','org-1.member')
namespace 2: threshold policy bound to the org0 client certificate
```

Namespace setup uses the administrator signing identities from
[`fxconfig/admin-org0.yaml`](fxconfig/admin-org0.yaml) and
[`fxconfig/admin-org1.yaml`](fxconfig/admin-org1.yaml). Their paths are relative
to the repository root. The script and manual commands use these files directly:

```bash
export FABRIC_LOGGING_SPEC=error
./bin/fxconfig namespace list --config fxconfig/admin-org0.yaml
./bin/fxconfig namespace list --config fxconfig/admin-org1.yaml
```

The channel's `LifecycleEndorsement` policy requires administrator endorsements
from both organizations for namespace creation and policy updates. Existing
networks need a channel configuration update or regeneration to adopt this rule.

If the namespaces already exist, the script skips them. It also rechecks after
a confirmed MVCC conflict during ledger replay, and proceeds only when that
namespace is present in committed state.

Each new namespace reports `Transaction status: COMMITTED` and
`Namespace N is ready`. The upstream `fxconfig` client can also log a notification
stream's `context canceled` during shutdown after confirming commitment; the
script checks the submission exit code and committed status before reporting
success.

## 2. Build Binaries

Run from the repository root:

```bash
cd compatibility_service
go build -o bin/client ./cmd/client
go build -o bin/gateway_client ./cmd/gateway_client
go build -o bin/orchestrator ./cmd/orchestrator
cd ../sample_external_chaincode
go build -o bin/sample-chaincode ./cmd/server
go build -o bin/asset-transfer-chaincode ./cmd/asset-transfer-server
cd ../sample_external_resolver
go build -o bin/sample-resolver ./cmd/server
cd ..
go build -o bin/block-dump ./cmd/block-dump
```

## 3. Start Services

The sample orchestrators require `proposal-auth` configuration. Both trust the
public MSP directories for org0 and org1 and grant their members access to the
demo chaincodes/namespaces. Each remote endorser verifies the original client
independently. See [proposal authentication](docs/architecture.md#proposal-authentication)
for narrower permissions and the distinction from mTLS.

Deployment authorization is enforced by namespace `0`'s administrator policy.
The same root-level `fxconfig/admin-org*.yaml` configurations are used for
unsigned preparation, endorsement and submission. See
[deployment authorization](docs/lifecycle.md#administrator-authorization).

Use five service terminals and one client terminal. Run each service block from
the repository root.

### Terminal 1: org0 CCAAS

```bash
cd sample_external_chaincode
./bin/sample-chaincode -ccid sample -address 127.0.0.1:9999
```

### Terminal 2: org1 CCAAS

```bash
cd sample_external_chaincode
./bin/sample-chaincode -ccid sample -address 127.0.0.1:10000
```

### Terminal 3: sample resolver

```bash
cd sample_external_resolver
./bin/sample-resolver -listen 127.0.0.1:9300 -tls-mode mtls -tls-cert ../artifacts/peerOrganizations/peer-org-0/peers/helper.peer-org-0/tls/server.crt -tls-key ../artifacts/peerOrganizations/peer-org-0/peers/helper.peer-org-0/tls/server.key -client-ca ../artifacts/peerOrganizations/peer-org-0/tlsca/tlsca.peer-org-0-cert.pem,../artifacts/peerOrganizations/peer-org-1/tlsca/tlsca.peer-org-1-cert.pem
```

### Terminal 4: org0 orchestrator

```bash
cd compatibility_service
./bin/orchestrator -c sampleconfig/orchestrator.yaml --log-level info:grpc=error
```

### Terminal 5: org1 orchestrator

```bash
cd compatibility_service
./bin/orchestrator -c sampleconfig/orchestrator1.yaml --log-level info:grpc=error
```

Useful ports:

```text
9999   org0 CCAAS
10000  org1 CCAAS
10001  org0 asset-transfer CCAAS (optional)
10002  org1 asset-transfer CCAAS (optional)
9300   sample resolver
9102   org0 orchestrator
9103   optional second org0 orchestrator
9202   org1 orchestrator
4001   Notification Service / block query
7001   Query Service
6022   Arma router
```

## 4. Deploy The Chaincode

Open Terminal 6 at the repository root. Prepare one unsigned artifact and let
both administrators endorse that same file:

```bash
export FABRIC_LOGGING_SPEC=error

# 1. Generate one unsigned deployment artifact
./compatibility_service/bin/orchestrator lifecycle install -c fxconfig/admin-org0.yaml -n sample -v 1.0 --sequence 1 --output artifacts/deployments/sample/unsigned.json

# 2. Org0 endorses it
./bin/fxconfig tx endorse artifacts/deployments/sample/unsigned.json --config fxconfig/admin-org0.yaml --output artifacts/deployments/sample/org0.json

# 3. Org1 endorses the same unsigned artifact
./bin/fxconfig tx endorse artifacts/deployments/sample/unsigned.json --config fxconfig/admin-org1.yaml --output artifacts/deployments/sample/org1.json

# 4. Merge both endorsements
./bin/fxconfig tx merge artifacts/deployments/sample/org0.json artifacts/deployments/sample/org1.json --output artifacts/deployments/sample/merged.json

# 5. Submit and wait for COMMITTED
./bin/fxconfig tx submit artifacts/deployments/sample/merged.json --config fxconfig/admin-org0.yaml --wait

cd compatibility_service
```

The Orchestrator is not contacted during `install`; it only reads the Query
Service. Expect `Transaction status: COMMITTED` from `fxconfig` before invoking.
Definitions load at startup and refresh lazily, so the running Orchestrators
need no separate approval, commit RPC or Init transaction. This example assumes
a fresh ledger. For an existing definition use the next sequence instead.
See [deployment details](docs/lifecycle.md) for policies, ledger keys and migration.

## 5. Invoke Compat-v3

Run from `compatibility_service` in Terminal 6:

```bash
mkdir -p ../runtime/compatibility_service
./bin/client invoke -c sampleconfig/client.yaml --namespace 1 -n sample '{"Function":"compat-v3","Args":["asset-multiorg-v3","value-multiorg-v3","asset-multiorg-v3-delete"]}' | tee ../runtime/compatibility_service/compatv3-result.json
```

The client prints a larger JSON response. Check these fields:

```json
{
  "status": 200,
  "submitted": true,
  "commit_status": "COMMITTED",
  "chaincode_event": {
    "event_name": "compat-v3-event"
  }
}
```

## 6. Query State

Run from `compatibility_service`:

```bash
./bin/client query -c sampleconfig/client.yaml --namespace 1 -n sample '{"Function":"get","Args":["asset-multiorg-v3"]}'
```

Expected:

```text
value-multiorg-v3
```

Run:

```bash
./bin/client query -c sampleconfig/client.yaml --namespace 1 -n sample '{"Function":"get","Args":["asset-multiorg-v3-delete"]}'
```

Expected: empty output.

Use the dedicated `gateway_client` binary for the official Fabric Gateway SDK.
It accepts the existing client configuration and transaction JSON:

```bash
./bin/gateway_client evaluate -c sampleconfig/client.yaml --namespace 1 -n sample '{"Function":"get","Args":["asset-multiorg-v3"]}'
./bin/gateway_client evaluate -c sampleconfig/client.yaml --namespace 1 -n sample --target-orgs org-1 '{"Function":"get","Args":["asset-multiorg-v3"]}'
```

The Go SDK is covered by the integration suite. Node and Java SDK interoperability
are outside the current verification scope. Fabric peer Deliver APIs for block
and private-data events are not exposed; chaincode events use Gateway's separate
`ChaincodeEvents` subscription below.

The custom `bin/client` exposes `query` and `invoke` through ProcessProposal.
The SDK binary exposes these commands:

| Command | Behavior |
|---|---|
| `evaluate` | Execute a proposal and print the raw result without submission |
| `endorse` | Execute and endorse, then save an unsigned SDK prepared transaction |
| `submit` | Load that file, sign as its original client, and return an ordering acknowledgment |
| `commitstatus` | Query or wait for a final outcome using the transaction ID |
| `events` | Stream committed chaincode events, with optional block replay and checkpoint resume |

From `compatibility_service`, run the write stages separately:

```bash
mkdir -p ../runtime/compatibility_service/gateway-client

./bin/gateway_client endorse -c sampleconfig/client.yaml --namespace 1 -n sample --output ../runtime/compatibility_service/gateway-client/tx.pb '{"Function":"put","Args":["asset-gateway-cli-demo","value-from-gateway"]}'

./bin/gateway_client submit -c sampleconfig/client.yaml ../runtime/compatibility_service/gateway-client/tx.pb | tee ../runtime/compatibility_service/gateway-client/submission.json

SDK_TX_ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["tx_id"])' < ../runtime/compatibility_service/gateway-client/submission.json)

./bin/gateway_client commitstatus -c sampleconfig/client.yaml --tx-id "$SDK_TX_ID"
```

Endorsement leaves committed state unchanged. The file is the official SDK's
serialized `PreparedTransaction`, saved with owner-only permissions. Submission
uses the same enrollment identity and channel as endorsement, checks the file's
identity/channel/transaction ID, and calls only the SDK submission stage. It
does not endorse again or wait for finality. Keep the file and transaction ID if
an acknowledgment is lost; use `commitstatus` to check the outcome. An explicit
status request can use another authorized reader's configuration.

`--host` overrides the configured endpoint. `--timeout` bounds each SDK command
(default 60 seconds); a status timeout reports an unknown outcome. A known
invalid transaction prints its validation code with `successful: false` and a
nonzero exit code. `-n`, `--namespace`, and `--target-orgs` apply to Evaluate and
Endorse; the active definition supplies the version.
`endorse --is-init` optionally dispatches to the shim `Init()` method. The
application owns initialization rules; there is no lifecycle Init gate or marker.

The SDK CLI constructs Gateway contract name `sample:1` and returns the original
chaincode payload. In an application using the Go Gateway SDK:

```go
network := gateway.GetNetwork("channelqc4")
contract := network.GetContract("sample:1")
result, err := contract.EvaluateTransaction("get", "asset-multiorg-v3")
```

Evaluate executes locally by default. `--target-orgs` selects an organization
through the existing resolver. Evaluation never submits a transaction; any
simulated writes or events are discarded.

Gateway `Endorse` executes the same endorsement stage as custom Invoke and
returns a prepared transaction for the SDK to sign. For example, with the
Gateway SDK's `client` package imported:

```go
proposal, err := contract.NewProposal("put", client.WithArguments("asset-gateway-demo", "prepared-value"))
if err != nil {
    return err
}
transaction, err := proposal.Endorse()
if err != nil {
    return err
}
result := transaction.Result()
prepared, err := transaction.Bytes()
if err != nil {
    return err
}
commit, err := transaction.Submit()
if err != nil {
    return err
}
txID := commit.TransactionID()
status, err := commit.Status()
if err != nil {
    return err
}
// Inspect status.Successful, status.Code, and status.BlockNumber.
```

Endorsement does not submit the simulated writes. `Submit` verifies the
client-signed envelope and native endorsements, sends the transaction, and
returns after ordering acknowledges it. It does not wait for commitment.
`CommitStatus` returns a recorded validation result immediately, or waits for
finality within the request deadline. The combined SDK
`contract.SubmitTransaction("put", "asset-gateway-demo", "committed-value")`
now runs endorsement, submission, and commit-status checking. A finality
timeout reports an unknown outcome; it does not reject or resubmit the
transaction. `ChaincodeEvents` delivers committed events through a separate
subscription. The existing custom `client invoke` also waits for finality. See
[Gateway evaluation](docs/architecture.md#gateway-evaluate) and
[Gateway endorsement](docs/architecture.md#gateway-endorse), followed by
[Gateway submission](docs/architecture.md#gateway-submit) and
[Gateway commit status](docs/architecture.md#gateway-commitstatus).

An independent application can listen for events without submitting transactions:

```go
events, err := network.ChaincodeEvents(ctx, "sample:1")
if err != nil {
    return err
}
for event := range events {
    // Process event.EventName, event.Payload, and event.TransactionID.
}
```

The default starts at the next committed block. Use `client.WithStartBlock(n)`
for replay or `client.WithCheckpoint(checkpointer)` to resume. Each subscription
ends with its context; it does not create an idle transaction tracker. Event
filtering uses signed logical chaincode identity metadata written by updated
Orchestrators. Earlier records without that identity are skipped because a
namespace alone cannot identify the emitting chaincode. See
[Gateway events](docs/architecture.md#gateway-chaincodeevents).

## 7. Inspect The Block

Use a separate terminal at the repository root, leaving Terminal 6 in
`compatibility_service`:

```bash
export FABRIC_LOGGING_SPEC=error
txid=$(python3 -c 'import json; print(json.load(open("runtime/compatibility_service/compatv3-result.json"))["tx_id"])')
./bin/block-dump -artifacts ./artifacts -txid "$txid"
```

Expected shape:

```text
Envelope type=MESSAGE/0 channel=channelqc4
data: applicationpb.Tx namespaces=1 endorsements=1
endorsements[0] signers=2
signer[0] msp_id=org-0
signer[1] msp_id=org-1
event ... name=compat-v3-event
read_write key="asset-multiorg-v3" value="value-multiorg-v3"
read_write key="asset-multiorg-v3-delete" value=<nil>
```

Inspect the Gateway CLI transaction from the same root terminal:

```bash
sdk_txid=$(python3 -c 'import json; print(json.load(open("runtime/compatibility_service/gateway-client/submission.json"))["tx_id"])')
./bin/block-dump -artifacts ./artifacts -txid "$sdk_txid"
```

It also has both organization signatures and contains the write
`asset-gateway-cli-demo` = `value-from-gateway`.

## Optional: Upgrade The Compat-v3 Definition

Keep the same name and application namespace. Configure the sample resolver to
serve version `2.0` (restart Terminal 3 with `-version 2.0` added to its command),
then run from the repository root:

```bash
./compatibility_service/bin/orchestrator lifecycle install -c fxconfig/admin-org0.yaml -n sample -v 2.0 --sequence 2 --output artifacts/deployments/sample-v2/unsigned.json

./bin/fxconfig tx endorse artifacts/deployments/sample-v2/unsigned.json --config fxconfig/admin-org0.yaml --output artifacts/deployments/sample-v2/org0.json
./bin/fxconfig tx endorse artifacts/deployments/sample-v2/unsigned.json --config fxconfig/admin-org1.yaml --output artifacts/deployments/sample-v2/org1.json
./bin/fxconfig tx merge artifacts/deployments/sample-v2/org0.json artifacts/deployments/sample-v2/org1.json --output artifacts/deployments/sample-v2/merged.json
./bin/fxconfig tx submit artifacts/deployments/sample-v2/merged.json --config fxconfig/admin-org0.yaml --wait

cd compatibility_service
./bin/client query -c sampleconfig/client.yaml --namespace 1 -n sample '{"Function":"get","Args":["asset-multiorg-v3"]}'
./bin/client invoke -c sampleconfig/client.yaml --namespace 1 -n sample '{"Function":"compat-v3","Args":["asset-multiorg-v3","value-after-upgrade","asset-multiorg-v3-delete"]}' | tee ../runtime/compatibility_service/compatv3-result.json
```

The query reads the existing application state. The invocation uses version
`2.0`, sequence `2` and reports the previous value before updating it. Client
calls do not need a version flag. The next update uses sequence `3`, regardless
of its version label. New runtime bindings must be configured in discovery;
there is no installed-package fallback.

## Optional: Fabric Samples Asset Transfer Events

The sample launcher runs the unchanged Go
[Asset Transfer Events contract](sample_external_chaincode/asset_transfer/README.md).
The default Orchestrator YAML maps `asset-transfer-events` version `1.0` to these
organization-local runtimes. Start each in its own terminal from the repository:

```bash
cd sample_external_chaincode
./bin/asset-transfer-chaincode -ccid asset-transfer-events -address 127.0.0.1:10001
```

```bash
cd sample_external_chaincode
./bin/asset-transfer-chaincode -ccid asset-transfer-events -address 127.0.0.1:10002
```

With the network, resolver and Orchestrators running from steps 1–3, deploy from
the repository root. This example creates a fresh definition at sequence `1`.
Namespace `0` must use `AND('org-0.admin','org-1.admin')`; application transactions
continue to use namespace `1`.

```bash
export FABRIC_LOGGING_SPEC=error

# 1. Generate one unsigned deployment artifact
./compatibility_service/bin/orchestrator lifecycle install -c fxconfig/admin-org0.yaml -n asset-transfer-events -v 1.0 --sequence 1 --output artifacts/deployments/asset-transfer-events/unsigned.json

# 2. Org0 endorses it
./bin/fxconfig tx endorse artifacts/deployments/asset-transfer-events/unsigned.json --config fxconfig/admin-org0.yaml --output artifacts/deployments/asset-transfer-events/org0.json

# 3. Org1 endorses the same unsigned artifact
./bin/fxconfig tx endorse artifacts/deployments/asset-transfer-events/unsigned.json --config fxconfig/admin-org1.yaml --output artifacts/deployments/asset-transfer-events/org1.json

# 4. Merge both endorsements
./bin/fxconfig tx merge artifacts/deployments/asset-transfer-events/org0.json artifacts/deployments/asset-transfer-events/org1.json --output artifacts/deployments/asset-transfer-events/merged.json

# 5. Submit and wait for COMMITTED
./bin/fxconfig tx submit artifacts/deployments/asset-transfer-events/merged.json --config fxconfig/admin-org0.yaml --wait
```

Continue once `fxconfig` prints `Transaction status: COMMITTED`. Both organizations
sign the same artifact; runtime addresses remain in discovery configuration.

Keep an event listener open in another terminal:

```bash
cd compatibility_service
./bin/gateway_client events -c sampleconfig/client.yaml --namespace 1 -n asset-transfer-events --start-block 0
```

From the repository root in the client terminal, run the same application
commands as before:

```bash
cd compatibility_service

mkdir -p ../runtime/compatibility_service/temp

# Endorse CreateAsset
./bin/gateway_client endorse -c sampleconfig/client.yaml --namespace 1 -n asset-transfer-events --output ../runtime/compatibility_service/temp/tx.pb '{"Function":"CreateAsset","Args":["asset1","blue","10","Sam","100"]}'

# Submit
./bin/gateway_client submit -c sampleconfig/client.yaml ../runtime/compatibility_service/temp/tx.pb

# Copy the transaction ID printed by Submit.
TX_ID='PASTE_CREATE_TX_ID_HERE'

# Check commitment
./bin/gateway_client commitstatus -c sampleconfig/client.yaml --tx-id "$TX_ID"

# Read asset1
./bin/gateway_client evaluate -c sampleconfig/client.yaml --namespace 1 -n asset-transfer-events '{"Function":"ReadAsset","Args":["asset1"]}'

# Create asset2 using the custom client
./bin/client invoke -c sampleconfig/client.yaml --namespace 1 -n asset-transfer-events '{"Function":"CreateAsset","Args":["asset2","red","5","Brad","400"]}'

# Transfer asset1
./bin/client invoke -c sampleconfig/client.yaml --namespace 1 -n asset-transfer-events '{"Function":"TransferAsset","Args":["asset1","Alice"]}'
```

The listener receives `CreateAsset` and `TransferAsset` events after successful
commitment. `ReadAsset` returns the exact key without submitting a transaction.
Use a new asset ID for another run. The committed definition and application
state remain usable after an Orchestrator restart through discovery.

## Optional: Application Initialization

`Initialize` and `InitLedger` are ordinary chaincode functions. Deployment does
not require a special initialization transaction. If a chaincode instead uses
the shim `Init()` entry point, the custom client's `--is-init` or Gateway
`endorse --is-init` flag can dispatch to it. For the sample runtime, run from
the repository root in the client terminal:

```bash
cd compatibility_service
./bin/client invoke -c sampleconfig/client.yaml --namespace 1 -n sample --is-init '{"Function":"initialize","Args":["asset-init-demo","value-init-demo"]}'
```

This writes application state only. It creates no lifecycle marker and does not
enforce once-per-sequence execution; the application owns that behavior.

## Optional: Multi-Orchestrator Candidate Routing

Start a second org0 orchestrator in a new terminal at the repository root:

```bash
cd compatibility_service
./bin/orchestrator -c sampleconfig/orchestrator0B.yaml --log-level info:grpc=error
```

In another terminal at the repository root, restart the sample resolver with
org0 candidates in priority order. The command below follows the earlier upgrade
to version `2.0`. Use `SAMPLE_VERSION=1.0` if you skipped that upgrade; a fresh
Orchestrator needs resolution for the active version.

```bash
cd sample_external_resolver
SAMPLE_VERSION=2.0
pkill -f 'sample-resolver.*127.0.0.1:9300' || true
./bin/sample-resolver -listen 127.0.0.1:9300 -tls-mode mtls -tls-cert ../artifacts/peerOrganizations/peer-org-0/peers/helper.peer-org-0/tls/server.crt -tls-key ../artifacts/peerOrganizations/peer-org-0/peers/helper.peer-org-0/tls/server.key -client-ca ../artifacts/peerOrganizations/peer-org-0/tlsca/tlsca.peer-org-0-cert.pem,../artifacts/peerOrganizations/peer-org-1/tlsca/tlsca.peer-org-1-cert.pem -version "$SAMPLE_VERSION" -org0-orchestrator 127.0.0.1:9103,127.0.0.1:9102
```

Invoke through org1 from `compatibility_service` in Terminal 6 so the org1
orchestrator asks the resolver for org0 candidates:

```bash
./bin/client invoke -c sampleconfig/client-org1.yaml --namespace 1 -n sample '{"Function":"compat-v3","Args":["asset-org1-route","value-org1-route","asset-org1-route-delete"]}'
```

The org1 orchestrator log should include:

```text
remote orchestrator resolver dynamic grpc match requester_msp=org-1 target_msp=org-0 candidates=2
requesting remote orchestrator msp=org-0 endpoint=127.0.0.1:9103
```

## Service Logs

Terminals 4 and 5 show orchestrator, helper, shim, and gRPC logs. Terminal 6
prints the client JSON response.

Useful lines:

```text
[orchestrator] ProcessProposal -> tx=... client proposal authenticated msp=org-0 chaincode=sample namespace=1 operation=invoke
[helper] ProcessProposal -> tx=... helper proposal received channel=channelqc4 namespace=1 version=1.0 fn=compat-v3
[shim] Execute -> tx=... ccaas connect endpoint=127.0.0.1:9999
[helper] ProcessProposal -> tx=... chaincode execution completed status=200
[orchestrator] recordFinality -> tx=... finality status=COMMITTED block=...
```

## Tests

Run these commands from `compatibility_service` (Terminal 6). The full integration
suite includes the individual examples below; run those individually when
investigating a specific feature. Keep the Fabric-X containers running and avoid
other submissions while tests check block counts. The full suite builds its own
test binaries and exercises real finality timeouts, so allow several minutes,
especially with an empty project build cache.

Run unit tests:

```bash
go test ./pkg/... ./cmd/...
```

Run real-network integration tests after setup:

```bash
go test -tags=e2e ./integration/e2e -count=1 -timeout=30m -v
```

To run the sample `compat-v3` lifecycle upgrade simulation on its own:

```bash
go test -tags=e2e ./integration/e2e -run '^TestLifecycleUpgradeUsesNameAndSequenceWithCompatV3$' -count=1 -v
```

It commits versions `1.0`, `2.0`, and `2.1` at sequences `1`, `2`, and `3`, invokes
without a client version flag, verifies preserved state and both endorsements,
and checks startup hydration. Results and the actual block are saved under
`runtime/compatibility_service/deployment-upgrade/<chaincode-name>/`.

To verify the Gateway SDK, its CLI command, binary responses, remote targeting,
authorization, and evaluation without ledger updates:

```bash
go test -tags=e2e ./integration/e2e -run '^TestGatewayEvaluateSDK$' -count=1 -v
```

The test commits its setup data, then verifies that all evaluations leave the
ledger height unchanged. It also restarts both Orchestrators and both CCaaS
services on the same ports, reuses the SDK connection, and checks definition
reload and static endpoint resolution from committed deployment state. Its report is saved under
`runtime/compatibility_service/gateway-evaluate/`.

To verify Gateway endorsement, native signatures, SDK transaction parsing and
client signing, restart recovery, and continued custom Invoke commitment:

```bash
go test -tags=e2e ./integration/e2e -run '^TestGatewayEndorseSDK$' -count=1 -v
```

This test checks that endorsement leaves the ledger height unchanged, restarts
both Orchestrators, and then commits through custom Invoke. Its report and a
signed prepared transaction are saved under
`runtime/compatibility_service/gateway-endorse/`.

To verify SDK submission, client authorization, exact native transaction bytes,
and duplicate handling:

```bash
go test -tags=e2e ./integration/e2e -run '^TestGatewaySubmitSDK$' -count=1 -v
```

This test endorses through org0, restarts org1, stops both CCaaS services, and
submits the prepared transaction through org1. It checks actual commitment with
the Fabric-X Query Service, compares the signed native bytes with the block,
and verifies that retries while pending submit only once. Reports and protobuf evidence are
saved under `runtime/compatibility_service/gateway-submit/`.

To verify SDK commit status before submission, after finality, and through a
different restarted Orchestrator, including rejected transactions, missed
notifications, request timeouts, and the complete SDK submit-and-wait flow:

```bash
go test -tags=e2e ./integration/e2e -run '^TestGatewayCommitStatus(SDK|MissedNotification)$' -count=1 -v
```

These tests use the existing network and isolate notification faults in a test
proxy. Results and a real committed block are saved under
`runtime/compatibility_service/gateway-commit-status/`.

To verify live SDK events, filtering between chaincodes sharing a namespace,
custom Invoke event delivery, and replay/checkpoints through a restarted
Orchestrator with CCaaS stopped:

```bash
go test -tags=e2e ./integration/e2e -run '^TestGatewayChaincodeEventsSDK$' -count=1 -v
```

This uses the existing `compat-v3` chaincode function and the normal unsigned
deployment / `fxconfig` endorsement-and-submission workflow. Reports and both
committed blocks are saved under
`runtime/compatibility_service/gateway-events/`.

The integration tests start their own orchestrators and CCAAS processes against
the running Fabric-X network. To verify original-client authentication and
produce one committed transaction:

```bash
go test -tags=e2e ./integration/e2e -run '^TestClientProposalAuthentication$' -count=1 -v
```

Inspect its result in the separate repository-root terminal:

```bash
export FABRIC_LOGGING_SPEC=error
txid=$(python3 -c 'import json; print(json.load(open("runtime/compatibility_service/e2e/proposal-auth-result.json"))["tx_id"])')
./bin/block-dump -artifacts ./artifacts -txid "$txid"
```

The authentication test checks rejected proposals against both organizations
over mTLS, confirms they do not create blocks, and then commits an authorized
transaction with both endorsements and a chaincode event.

The policy integration test creates an isolated namespace, updates its policy,
and verifies a committed transaction with two distinct org0 signing certificates
after trying a duplicate-certificate instance. It also checks that existing
Orchestrators sign using the updated namespace policy version:

```bash
go test -tags=e2e ./integration/e2e -run '^TestDistinctSameOrgEndorsementsAndPolicyUpdate$' -count=1 -v
```

Its result and block are saved under
`runtime/compatibility_service/endorsement-policy/`.

Avoid `go test ./...` from the repository root after the network has started;
Docker-owned files under `storage/` can interfere with package discovery.

## Stop And Clean Up

Run from the repository root:

```bash
pkill -f 'sample-chaincode' || true
pkill -f 'asset-transfer-chaincode' || true
pkill -f '/bin/orchestrator' || true
pkill -f '/bin/sample-resolver' || true
./scripts/stop-network.sh
```

Stop the host services above before resetting the ledger, regenerating crypto,
or cleaning up. The network scripts manage Docker containers; they do not stop
the host services. A running Orchestrator retains lifecycle state from the old
ledger until restarted.

To reset ledger and orderer storage while preserving the generated crypto:

```bash
./scripts/reset-ledger.sh
./scripts/start-network.sh
./scripts/create-namespace.sh
```

Then repeat steps 3–6 with fresh service processes and sequence `1` deployment artifacts.
The old client output files are only records of the previous run.

For full cleanup, after stopping the host services:

```bash
./scripts/clean.sh
```

This removes generated crypto/config, all project binaries, runtime files,
installed-package archives from earlier runs, orderer storage, pinned-source
build checkouts, and project build caches. Start again at step 1. Docker images
and Go's shared dependency downloads remain available to other projects.

## Development Notes

- Runtime endpoints are resolved from static/dynamic organization-local configuration.
- Administrator-endorsed deployment records are written to Fabric-X namespace `0`.
- CCAAS and remote orchestrator endpoints are resolved lazily by static config
  or by the sample resolver.
- The sample resolver accepts comma-separated `-org0-orchestrator` and
  `-org1-orchestrator` values and returns them as ordered candidates.
- The resolver is user-owned. Production routing, health checks, region
  selection, and load preference belong behind that API.
- Lifecycle identity is channel plus chaincode name. Version is descriptive;
  sequence is the revision counter across versions. Invocations use the active
  definition by name and keep the requested Fabric-X application namespace.

Additional developer notes:

```text
docs/architecture.md       execution path and helper semantics
docs/lifecycle.md          compatibility lifecycle model
docs/resolver.md           resolver API and multi-orchestrator routing
```
