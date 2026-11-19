// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"compatibility_service/pkg/lifecycle"
	"compatibility_service/pkg/orchestrator"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric-x-common/api/committerpb"
	"github.com/hyperledger/fabric-x-common/protoutil"
	"github.com/hyperledger/fabric-x-sdk/identity"
)

func TestInitializationIsApplicationManaged(t *testing.T) {
	name := fmt.Sprintf("application_init_%d", time.Now().UnixNano())
	def := lifecycle.ChaincodeDefinition{Name: name, Version: "1.0", Sequence: 1}
	h := newHarness(t, harnessOptions{name: "application-init", chaincodeDefinition: &def})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	h.deployDefinition(t, ctx, def)
	query := h.queryServiceClient(t)
	registry := func() []byte {
		t.Helper()
		rows, err := query.GetRows(ctx, &committerpb.Query{Namespaces: []*committerpb.QueryNamespace{{NsId: lifecycle.DefaultLedgerNamespace, Keys: [][]byte{[]byte(lifecycle.LedgerKey(channelID, name))}}}})
		if err != nil {
			t.Fatal(err)
		}
		return rows.Namespaces[0].Rows[0].Value
	}
	original := append([]byte(nil), registry()...)
	// Ordinary Invoke works immediately, without a lifecycle Init gate.
	ordinary := initSignedProposal(t, h, name, false, "compatv2", uniqueKey(t, "ungated"), "value", uniqueKey(t, "delete"))
	response, err := h.processSigned(ctx, 0, orchestrator.GRPCOperationInvoke, ordinary)
	if err != nil || response.Response.Status != 200 {
		t.Fatalf("normal invoke was gated: %v %v", response, err)
	}
	var invoked orchestrator.InvocationResponse
	if err := json.Unmarshal(response.Response.Payload, &invoked); err != nil || invoked.CommitStatus != "COMMITTED" {
		t.Fatalf("normal invoke did not commit: %+v %v", invoked, err)
	}
	h.waitForHeight(t, invoked.BlockNum+1)

	// Retain explicit shim dispatch for callers that need their CC's Init method.
	// It writes application state only and adds no lifecycle marker transaction.
	before := h.blockHeight(t)
	for _, value := range []string{"first-init", "second-init"} {
		signed := initSignedProposal(t, h, name, true, "initialize", uniqueKey(t, value), value)
		response, err := h.processSigned(ctx, 0, orchestrator.GRPCOperationInvoke, signed)
		if err != nil {
			t.Fatal(err)
		}
		var result orchestrator.InvocationResponse
		if err := json.Unmarshal(response.Response.Payload, &result); err != nil || result.CommitStatus != "COMMITTED" {
			t.Fatalf("shim Init failed: %+v %v", result, err)
		}
		h.waitForHeight(t, result.BlockNum+1)
	}
	if after := h.blockHeight(t); after != before+2 {
		t.Fatalf("unexpected lifecycle marker blocks: before=%d after=%d", before, after)
	}
	if !bytes.Equal(registry(), original) {
		t.Fatal("application initialization changed deployment metadata")
	}
}

func runInitCommand(t *testing.T, ctx context.Context, h *e2eHarness, binary string, args ...string) string {
	t.Helper()
	command := exec.CommandContext(ctx, binary, args...)
	command.Dir = h.compatDir
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s\n%s", binary, strings.Join(args, " "), err, output, stderr.String())
	}
	return string(output)
}

func initSignedProposal(t *testing.T, h *e2eHarness, name string, isInit bool, function string, args ...string) *peer.SignedProposal {
	t.Helper()
	signer, err := identity.SignerFromMSP(h.clientMSP(0), "org-0")
	if err != nil {
		t.Fatal(err)
	}
	creator, err := signer.Serialize()
	if err != nil {
		t.Fatal(err)
	}
	nonce := randomNonce(t)
	input := [][]byte{[]byte(function)}
	for _, arg := range args {
		input = append(input, []byte(arg))
	}
	proposal, _, err := protoutil.CreateChaincodeProposalWithTxIDNonceAndTransient(
		protoutil.ComputeTxID(nonce, creator), common.HeaderType_ENDORSER_TRANSACTION, channelID,
		&peer.ChaincodeInvocationSpec{ChaincodeSpec: &peer.ChaincodeSpec{
			Type: peer.ChaincodeSpec_GOLANG, ChaincodeId: &peer.ChaincodeID{Name: name, Version: "1.0"},
			Input: &peer.ChaincodeInput{Args: input, IsInit: isInit},
		}}, nonce, creator, nil)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := protoutil.GetSignedProposal(proposal, signer)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}
