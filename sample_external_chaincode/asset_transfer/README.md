# Fabric Samples Asset Transfer Events

`chaincode/smartcontract.go` is copied without changes from Hyperledger
[fabric-samples](https://github.com/hyperledger/fabric-samples/blob/5789681b4f4d24e58fa40f19a69f5496892374b6/asset-transfer-events/chaincode-go/chaincode/smartcontract.go),
revision `5789681b4f4d24e58fa40f19a69f5496892374b6`. Its SHA-256 is
`40a9b057edf5aaf608025307ac61fa7a9b95ed3316f1c2da22a566a63027c02f`.
The upstream Apache-2.0 license is included in [LICENSE](LICENSE).

The local [launcher](../cmd/asset-transfer-server/main.go) creates the standard
Fabric Contract API chaincode and serves it through `shim.ChaincodeServer`.
Only the startup method changes from the upstream executable; the contract's
business logic is unchanged.

Follow the complete [asset-transfer workflow](../../README.md#optional-fabric-samples-asset-transfer-events)
in the root README to build, start one runtime per organization, prepare one
unsigned deployment artifact, endorse it with both administrators through
`fxconfig`, merge, submit, create an asset, and transfer ownership.

`CreateAsset`, `ReadAsset`, `UpdateAsset`, `DeleteAsset`, and `TransferAsset` use
direct key operations supported by the compatibility layer. The four write
functions call `SetEvent` with their function name and the affected asset JSON.
`ReadAsset` emits no event. Use custom `query` or Gateway `evaluate` for reads;
use custom `invoke` or Gateway endorsement/submission for updates. Subscribe with
`gateway_client events` to receive successfully committed events.

This Events sample does not define `InitLedger`, `AssetExists`, or `GetAllAssets`.
Create assets individually as shown in the root README.

The demo uses Fabric-X namespace `1`, whose policy requires org0 and org1.
Both organizations execute their own CCaaS runtime and endorse the same state
change. Namespace `1` is shared with the existing compatibility sample. Use new
asset IDs when repeating the demo without resetting the ledger.
