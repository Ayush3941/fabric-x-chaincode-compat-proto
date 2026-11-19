// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"compatibility_service/pkg/lifecycle"
	"compatibility_service/pkg/orchestrator"
	gwclient "github.com/hyperledger/fabric-gateway/pkg/client"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric-x-common/api/applicationpb"
	"github.com/hyperledger/fabric-x-common/api/committerpb"
	"github.com/hyperledger/fabric-x-common/protoutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Uses the public install/fxconfig binaries, ordinary CCaaS and native
// ordering/validation. Both custom and unmodified Go Gateway SDK paths commit.
func TestLifecycleUpgradeUsesNameAndSequenceWithCompatV3(t *testing.T) {
	name := fmt.Sprintf("sample_upgrade_%d", time.Now().UnixNano())
	first := lifecycle.ChaincodeDefinition{Name: name, Version: "1.0", Sequence: 1}
	second, third := first, first
	second.Version, second.Sequence = "2.0", 2
	third.Version, third.Sequence = "2.1", 3
	h := newHarness(t, harnessOptions{name: "deployment-upgrade", sampleChaincode: true, requestWait: "90s", finality: "25s", chaincodeDefinition: &first, runtimeDefinitions: []lifecycle.ChaincodeDefinition{second, third}})
	if err := runBuild(h.root, h.compatDir, "go", "build", "-o", "bin/client", "./cmd/client"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	dir := filepath.Join(h.root, "runtime", "compatibility_service", "deployment-upgrade", name)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	key, deleted := uniqueKey(t, "upgrade"), uniqueKey(t, "deleted")
	query := h.queryServiceClient(t)
	readRegistry := func() (*committerpb.Row, bool) {
		t.Helper()
		rows, err := query.GetRows(ctx, &committerpb.Query{Namespaces: []*committerpb.QueryNamespace{{NsId: "0", Keys: [][]byte{[]byte(lifecycle.LedgerKey(channelID, name))}}}})
		if err != nil {
			t.Fatal(err)
		}
		for _, ns := range rows.Namespaces {
			for _, row := range ns.Rows {
				return row, true
			}
		}
		return nil, false
	}
	gateway := h.gatewaySDK(t, 0, 0)
	contract := gateway.GetNetwork(channelID).GetContract(name + ":" + namespace)
	before := h.blockHeight(t)
	unsigned := h.prepareDeployment(t, ctx, first, filepath.Join(dir, "revision-1"))
	if _, exists := readRegistry(); exists {
		t.Fatal("install activated an unsubmitted definition")
	}
	if _, err := contract.EvaluateWithContext(ctx, "get", gwclient.WithArguments(key)); status.Code(err) != codes.NotFound {
		t.Fatalf("unsigned deployment was invocable: %v", err)
	}
	assertHeightUnchanged(t, h, before)
	artifactData, _ := os.ReadFile(unsigned)
	var artifact struct {
		TxID string          `json:"txID"`
		Tx   json.RawMessage `json:"tx"`
	}
	if err := json.Unmarshal(artifactData, &artifact); err != nil {
		t.Fatal(err)
	}
	native := &applicationpb.Tx{}
	if err := protojson.Unmarshal(artifact.Tx, native); err != nil || len(native.Endorsements) != 0 || len(native.Metadata) != 0 {
		t.Fatalf("install did not export unsigned native state: %v", err)
	}
	commit1 := h.submitDeployment(t, ctx, h.endorseDeployment(t, ctx, unsigned, filepath.Dir(unsigned)))
	var evidence []map[string]any
	checkBlock := func(txID, expectedNamespace string) {
		t.Helper()
		statuses, err := query.GetTransactionStatus(ctx, &committerpb.TxStatusQuery{TxIds: []string{txID}})
		if err != nil || len(statuses.Statuses) != 1 || statuses.Statuses[0].Status != committerpb.Status_COMMITTED {
			t.Fatalf("native finality missing for %s: %v %v", txID, statuses, err)
		}
		ref := statuses.Statuses[0].Ref
		h.waitForHeight(t, ref.BlockNum+1)
		conn, err := h.blockQueryConn()
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		block, err := committerpb.NewBlockQueryServiceClient(conn).GetBlockByNumber(ctx, &committerpb.BlockNumber{Number: ref.BlockNum})
		if err != nil {
			t.Fatal(err)
		}
		envelope := &common.Envelope{}
		if int(ref.TxNum) >= len(block.GetData().GetData()) {
			t.Fatal("transaction missing from block")
		}
		if err := proto.Unmarshal(block.Data.Data[ref.TxNum], envelope); err != nil {
			t.Fatal(err)
		}
		payload, err := protoutil.UnmarshalPayload(envelope.Payload)
		if err != nil {
			t.Fatal(err)
		}
		header := &common.ChannelHeader{}
		if err := proto.Unmarshal(payload.Header.ChannelHeader, header); err != nil || header.TxId != txID {
			t.Fatal("block identity mismatch")
		}
		tx := &applicationpb.Tx{}
		if err := proto.Unmarshal(payload.Data, tx); err != nil {
			t.Fatal(err)
		}
		if len(tx.Namespaces) != 1 || tx.Namespaces[0].NsId != expectedNamespace || len(tx.Endorsements) != 1 || len(tx.Endorsements[0].EndorsementsWithIdentity) != 2 {
			t.Fatalf("block lacks expected namespace/signatures: %v", tx)
		}
		orgs := map[string]bool{}
		for _, signature := range tx.Endorsements[0].EndorsementsWithIdentity {
			orgs[signature.Identity.GetMspId()] = true
		}
		if !orgs["org-0"] || !orgs["org-1"] {
			t.Fatal("block lacks both org signatures")
		}
		for suffix, message := range map[string]proto.Message{"block": block, "transaction": tx} {
			data, err := protojson.MarshalOptions{Indent: "  "}.Marshal(message)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%s-%s.json", txID, suffix)), append(data, '\n'), 0644); err != nil {
				t.Fatal(err)
			}
		}
		evidence = append(evidence, map[string]any{"tx_id": txID, "block_num": ref.BlockNum, "namespace": expectedNamespace, "endorsers": orgs})
	}
	checkBlock(artifact.TxID, "0")
	invokeCustom := func(org, port int, value, previous string, def lifecycle.ChaincodeDefinition) orchestrator.InvocationResponse {
		t.Helper()
		input, _ := json.Marshal(map[string]any{"Function": "compat-v3", "Args": []string{key, value, deleted}})
		cfg := []string{"sampleconfig/client.yaml", "sampleconfig/client-org1.yaml"}[org]
		output := runInitCommand(t, ctx, h, "./bin/client", "invoke", "-c", cfg, "--host", fmt.Sprintf("127.0.0.1:%d", port), "--namespace", namespace, "-n", name, string(input))
		var result orchestrator.InvocationResponse
		if err := json.Unmarshal([]byte(output), &result); err != nil || result.CommitStatus != "COMMITTED" || len(result.LifecycleBindings) != 2 || result.ChaincodeEvent == nil {
			t.Fatalf("custom invocation did not commit: %s %v", output, err)
		}
		for _, binding := range result.LifecycleBindings {
			if binding.ChaincodeName != name || binding.ChaincodeVersion != def.Version || binding.Sequence != def.Sequence || binding.PackageAddress == "" {
				t.Fatalf("wrong active runtime binding: %+v", binding)
			}
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(result.Payload), &payload); err != nil {
			t.Fatal(err)
		}
		if previous != "" && payload["committed_old_value"] != previous {
			t.Fatalf("upgrade lost ledger state: %+v", payload)
		}
		h.waitForHeight(t, result.BlockNum+1)
		checkBlock(result.TxID, namespace)
		return result
	}
	custom1 := invokeCustom(0, h.ports.org0Orch, "revision-one", "", first)
	// Retain a prepared Gateway envelope across the deployment update.
	staleProposal, err := contract.NewProposal("compat-v3", gwclient.WithArguments(key, "stale-prepared", deleted))
	if err != nil {
		t.Fatal(err)
	}
	stale, err := staleProposal.EndorseWithContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Exporting the next definition does not activate it. Export a competing
	// artifact from the same snapshot to prove native ledger-version protection.
	upgradeUnsigned := h.prepareDeployment(t, ctx, second, filepath.Join(dir, "revision-2"))
	staleUnsigned := h.prepareDeployment(t, ctx, second, filepath.Join(dir, "competing-revision-2"))
	invokeCustom(0, h.ports.org0Orch, "pending-upgrade", "revision-one", first)
	if out, err := h.deploymentCommand(ctx, filepath.Join(h.compatDir, "bin/orchestrator"), "lifecycle", "install", "-c", "fxconfig/admin-org0.yaml", "-n", name, "-v", "2.0", "--sequence", "1", "--output", filepath.Join(dir, "invalid.json")); err == nil {
		t.Fatalf("version reset sequence: %s", out)
	}
	commit2 := h.submitDeployment(t, ctx, h.endorseDeployment(t, ctx, upgradeUnsigned, filepath.Dir(upgradeUnsigned)))
	if _, err := stale.SubmitWithContext(ctx); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("old prepared revision accepted after upgrade: %v", err)
	}
	competing := h.endorseDeployment(t, ctx, staleUnsigned, filepath.Dir(staleUnsigned))
	rejected, _ := h.deploymentCommand(ctx, filepath.Join(h.root, "bin/fxconfig"), "tx", "submit", competing, "--config", "fxconfig/admin-org0.yaml", "--wait")
	if !strings.Contains(rejected, "ABORTED_MVCC_CONFLICT") {
		t.Fatalf("stale deployment dependencies were ignored: %s", rejected)
	}
	custom2 := invokeCustom(1, h.ports.org1Orch, "revision-two", "pending-upgrade", second)
	// Gateway traverses Endorse -> client signature -> Submit -> CommitStatus.
	proposal, err := contract.NewProposal("compat-v3", gwclient.WithArguments(key, "gateway-value", deleted))
	if err != nil {
		t.Fatal(err)
	}
	transaction, err := proposal.EndorseWithContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	commit, err := transaction.SubmitWithContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	finality, err := commit.StatusWithContext(ctx)
	if err != nil || !finality.Successful || finality.Code != peer.TxValidationCode_VALID {
		t.Fatalf("Gateway did not commit: %+v %v", finality, err)
	}
	checkBlock(transaction.TransactionID(), namespace)
	value, err := contract.EvaluateWithContext(ctx, "get", gwclient.WithArguments(key))
	if err != nil || string(value) != "gateway-value" {
		t.Fatalf("Gateway Evaluate: %q %v", value, err)
	}
	commit3 := h.deployDefinition(t, ctx, third)
	h.restartProcess(t, "orchestrator-org0")
	waitForPort(t, h.ports.org0Orch)
	h.restartProcess(t, "orchestrator-org1")
	waitForPort(t, h.ports.org1Orch)
	recovered := invokeCustom(0, h.ports.org0Orch, "after-restart", "gateway-value", third)
	// A separate org0 instance with its own identity loads the current registry.
	port := h.ports.unusedOrg1
	config := h.writeOrchestratorConfig(t, t.TempDir(), 0, port, h.ports.org0CC, 1, h.ports.org1Orch, "90s", "25s")
	data, _ := os.ReadFile(config)
	data = []byte(strings.ReplaceAll(string(data), "orchestrator0.peer-org-0", "orchestrator0b.peer-org-0"))
	if err := os.WriteFile(config, data, 0600); err != nil {
		t.Fatal(err)
	}
	h.startProcess(t, "orchestrator-org0b", h.compatDir, filepath.Join(h.root, "runtime/compatibility_service/e2e"), nil, "./bin/orchestrator", "-c", config, "--log-level", "info:grpc=error")
	waitForPort(t, port)
	freshInstance := invokeCustom(0, port, "from-org0b", "after-restart", third)
	report := map[string]any{"chaincode": name, "shared_namespace": namespace, "versions": []string{"1.0", "2.0", "2.1"}, "sequences": []int{1, 2, 3}, "unsigned_not_active": true, "native_stale_deployment_rejected": rejected, "commits": []string{commit1, commit2, commit3}, "custom": []orchestrator.InvocationResponse{custom1, custom2, recovered, freshInstance}, "gateway": finality, "native_blocks": evidence, "restart_and_new_instance_loaded": true, "state_preserved": true}
	encoded, _ := json.MarshalIndent(report, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "result.json"), append(encoded, '\n'), 0644); err != nil {
		t.Fatal(err)
	}
	t.Logf("custom and Gateway committed; latest block=%d tx=%s; native evidence=%s", freshInstance.BlockNum, freshInstance.TxID, dir)
}
