# Sample External Chaincode

This module provides the Go chaincode-as-a-service process used by the
compatibility demo.

The chaincode is ordinary Fabric chaincode served through
`shim.ChaincodeServer`. The compatibility service connects to it through the
Fabric CCAAS shim protocol.

The module also includes the unchanged Fabric Samples Asset Transfer Events
contract. Follow the [root README workflow](../README.md#optional-fabric-samples-asset-transfer-events)
for its full install-to-block demo and [source notes](asset_transfer/README.md)
for the upstream revision and API limitations.

## Build

Run this module's commands from `sample_external_chaincode`.

```bash
go build -o bin/sample-chaincode ./cmd/server
go build -o bin/asset-transfer-chaincode ./cmd/asset-transfer-server
```

## Run

Org0:

```bash
./bin/sample-chaincode -ccid sample -address 127.0.0.1:9999
```

Org1:

```bash
./bin/sample-chaincode -ccid sample -address 127.0.0.1:10000
```

TLS is disabled for the sample CCAAS endpoints. The resolver returns `tls_mode:
none` for chaincode service resolution.

## Functions

```text
get key
put key value
putget key value
del key
compatv1 key value delete_key
compatv2 key value delete_key
compat-v3 key value delete_key
```

`compat-v3` is the current broad compatibility check. It exercises state reads
and writes, delete, composite keys, creator/MSP extraction, signed proposal,
binding, timestamp, transient data, decorations, string args, and named events.

## Runtime Discovery and Deployment

Configure organization-local CCaaS endpoints in the Orchestrator's static YAML
or its discovery resolver. The `cc_go/` folders retain example connection metadata;
they are not installed into the Orchestrator or included in shared deployments.

From the repository root, `orchestrator lifecycle install` exports a shared
unsigned definition (name, version and sequence). Administrators endorse, merge
and submit it using `fxconfig`. See the root runbook and
[deployment documentation](../docs/lifecycle.md) for runnable commands.
