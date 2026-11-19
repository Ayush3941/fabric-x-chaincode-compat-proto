// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"compatibility_service/pkg/lifecycle"
	"github.com/hyperledger/fabric-x-common/api/committerpb"
)

func TestDeploymentNamespaceRequiresAdministrators(t *testing.T) {
	name := fmt.Sprintf("admin_deployment_%d", time.Now().UnixNano())
	def := lifecycle.ChaincodeDefinition{Name: name, Version: "1.0", Sequence: 1}
	h := newHarness(t, harnessOptions{name: "deployment-auth", chaincodeDefinition: &def})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	fx := filepath.Join(h.root, "bin/fxconfig")
	for _, scenario := range []string{"one admin", "two ordinary clients", "tampered signed record"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			unsigned := h.prepareDeployment(t, ctx, def, dir)
			signed0, signed1 := filepath.Join(dir, "org0.json"), filepath.Join(dir, "org1.json")
			configs := []string{"fxconfig/admin-org0.yaml", "fxconfig/admin-org1.yaml"}
			if scenario == "two ordinary clients" {
				for org := range 2 {
					data, err := os.ReadFile(filepath.Join(h.root, configs[org]))
					if err != nil {
						t.Fatal(err)
					}
					data = []byte(strings.ReplaceAll(string(data), fmt.Sprintf("users/Admin@peer-org-%d/msp", org), fmt.Sprintf("users/client@peer-org-%d/msp", org)))
					configs[org] = filepath.Join(dir, fmt.Sprintf("client%d.yaml", org))
					if err := os.WriteFile(configs[org], data, 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
			h.mustDeploymentCommand(t, ctx, fx, "tx", "endorse", unsigned, "--config", configs[0], "--output", signed0)
			submit := signed0
			if scenario != "one admin" {
				h.mustDeploymentCommand(t, ctx, fx, "tx", "endorse", unsigned, "--config", configs[1], "--output", signed1)
				submit = filepath.Join(dir, "merged.json")
				h.mustDeploymentCommand(t, ctx, fx, "tx", "merge", signed0, signed1, "--output", submit)
			}
			if scenario == "tampered signed record" {
				data, _ := os.ReadFile(submit)
				// Mutating the namespace changes signed native contents, independently of metadata encoding.
				data = []byte(strings.Replace(string(data), `"ns_id": "0"`, `"ns_id": "1"`, 1))
				if err := os.WriteFile(submit, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			out, _ := h.deploymentCommand(ctx, fx, "tx", "submit", submit, "--config", "fxconfig/admin-org0.yaml", "--wait")
			if !strings.Contains(out, "ABORTED_SIGNATURE_INVALID") {
				t.Fatalf("unauthorized deployment did not fail signature validation: %s", out)
			}
			rows, err := h.queryServiceClient(t).GetRows(ctx, &committerpb.Query{Namespaces: []*committerpb.QueryNamespace{{NsId: "0", Keys: [][]byte{[]byte(lifecycle.LedgerKey(channelID, name))}}}})
			if err != nil {
				t.Fatal(err)
			}
			for _, ns := range rows.Namespaces {
				if len(ns.Rows) != 0 {
					t.Fatal("rejected deployment changed committed definitions")
				}
			}
		})
	}
	h.deployDefinition(t, ctx, def)
	t.Log("both administrators endorsed the same unsigned artifact; deployment committed")
}
