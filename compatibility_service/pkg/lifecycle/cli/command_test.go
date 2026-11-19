// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hyperledger/fabric-x-common/api/applicationpb"
	"github.com/hyperledger/fabric-x-common/api/committerpb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/emptypb"
)

type installQueryServer struct {
	committerpb.UnimplementedQueryServiceServer
	views, ends int
}

func (s *installQueryServer) GetNamespacePolicies(context.Context, *emptypb.Empty) (*applicationpb.NamespacePolicies, error) {
	return &applicationpb.NamespacePolicies{Policies: []*applicationpb.PolicyItem{{Namespace: "0"}}}, nil
}
func (s *installQueryServer) BeginView(context.Context, *committerpb.ViewParameters) (*committerpb.View, error) {
	s.views++
	return &committerpb.View{Id: "install-view"}, nil
}
func (s *installQueryServer) EndView(context.Context, *committerpb.View) (*emptypb.Empty, error) {
	s.ends++
	return &emptypb.Empty{}, nil
}
func (s *installQueryServer) GetRows(context.Context, *committerpb.Query) (*committerpb.Rows, error) {
	return &committerpb.Rows{}, nil
}

func TestInstallUsesFxconfigConfigurationAndWritesUnsignedArtifact(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	query := &installQueryServer{}
	committerpb.RegisterQueryServiceServer(server, query)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	dir := t.TempDir()
	config := filepath.Join(dir, "admin.yaml")
	output := filepath.Join(dir, "deployment.json")
	data := "msp:\n  localMspID: org-0\n  configPath: nonexistent-private-key-not-needed\ntls:\n  enabled: false\norderer:\n  channel: channelqc4\nqueries:\n  address: " + listener.Addr().String() + "\n  connectionTimeout: 5s\nnotifications:\n  address: unused\n"
	if err := os.WriteFile(config, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := NewCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"install", "-c", config, "-n", "sample", "-v", "1.0", "--sequence", "1", "--output", output})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	var summary struct {
		Unsigned, Submitted bool
		TxID                string `json:"tx_id"`
	}
	if err := json.Unmarshal(out.Bytes(), &summary); err != nil || !summary.Unsigned || summary.Submitted || summary.TxID == "" {
		t.Fatalf("unexpected summary: %s %v", out.String(), err)
	}
	encoded, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	var artifact struct {
		TxID string          `json:"txID"`
		Tx   json.RawMessage `json:"tx"`
	}
	if err := json.Unmarshal(encoded, &artifact); err != nil {
		t.Fatal(err)
	}
	native := &applicationpb.Tx{}
	if err := protojson.Unmarshal(artifact.Tx, native); err != nil {
		t.Fatal(err)
	}
	if artifact.TxID != summary.TxID || len(native.Endorsements) != 0 || len(native.Namespaces) != 1 || query.views != 1 || query.ends != 1 {
		t.Fatalf("not an unsigned deployment: %s", encoded)
	}
	// Rejected sequences cannot replace the reviewable artifact with partial output.
	cmd = NewCommand()
	cmd.SetArgs([]string{"install", "-c", config, "-n", "sample", "-v", "2.0", "--sequence", "2", "--output", output})
	cmd.SetErr(&bytes.Buffer{})
	if err := cmd.Execute(); err == nil {
		t.Fatal("initial sequence 2 accepted")
	}
	after, _ := os.ReadFile(output)
	if !bytes.Equal(after, encoded) {
		t.Fatal("failed preparation changed the output")
	}
}
func TestOnlyInstallIsExposed(t *testing.T) {
	cmd := NewCommand()
	commands := cmd.Commands()
	if len(commands) != 1 || commands[0].Name() != "install" {
		t.Fatalf("unexpected lifecycle commands: %v", commands)
	}
	for _, removed := range []string{"package", "approveformyorg", "checkcommitreadiness", "commit", "queryinstalled", "querycommitted"} {
		cmd := NewCommand()
		cmd.SetArgs([]string{removed})
		cmd.SetErr(&bytes.Buffer{})
		if err := cmd.Execute(); err == nil {
			t.Fatalf("removed command %s still available", removed)
		}
	}
}
func TestFxconfigQueryTLSInheritance(t *testing.T) {
	file := filepath.Join(t.TempDir(), "admin.yaml")
	data := `msp:
  localMspID: org-0
orderer:
  channel: channelqc4
tls:
  enabled: true
  clientCert: node.crt
  clientKey: node.key
  rootCerts: [orderer-ca.pem]
queries:
  address: localhost:7001
  connectionTimeout: 20s
  tls:
    rootCerts: [query-ca.pem]
`
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	_, peer, err := loadClientConfig(file)
	if err != nil {
		t.Fatal(err)
	}
	if peer.TLS.Mode != "mtls" || peer.TLS.CertPath != "node.crt" || len(peer.TLS.CACertPaths) != 1 || peer.TLS.CACertPaths[0] != "query-ca.pem" {
		t.Fatalf("TLS inheritance lost: %+v", peer.TLS)
	}
	data = strings.ReplaceAll(data, "  clientKey: node.key\n", "")
	_ = os.WriteFile(file, []byte(data), 0600)
	if _, _, err := loadClientConfig(file); err == nil {
		t.Fatal("incomplete TLS identity accepted")
	}
}
