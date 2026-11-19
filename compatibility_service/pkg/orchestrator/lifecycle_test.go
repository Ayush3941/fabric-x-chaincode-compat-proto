// SPDX-License-Identifier: Apache-2.0

package orchestrator

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"compatibility_service/pkg/lifecycle"
	"github.com/hyperledger/fabric-x-common/api/committerpb"
	sdk "github.com/hyperledger/fabric-x-sdk"
	efab "github.com/hyperledger/fabric-x-sdk/endorsement/fabric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestInvocationSelectsActiveDefinitionByName(t *testing.T) {
	store, err := lifecycle.NewMemoryStore("channelqc4")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	def := lifecycle.ChaincodeDefinition{Name: "sample", Version: "2.0", Sequence: 2}
	if _, err := store.UpsertCommittedFromLedger(t.Context(), def); err != nil {
		t.Fatal(err)
	}
	service := &Service{lifecycle: store}
	for _, version := range []string{"", "1.0", "2.0"} {
		request, err := service.selectLifecycleDefinition(t.Context(), InvocationRequest{ChaincodeName: def.Name, ChaincodeVersion: version})
		if err != nil || request.definition == nil || request.definition.Definition != def || request.ChaincodeVersion != "2.0" {
			t.Fatalf("active definition lookup failed for proposal version %q: %+v %v", version, request, err)
		}
	}
	// Normalizing routing must never modify what the original client signed.
	org := newProposalTestMSP(t, "org-0")
	actor := org.issue(t, "client", time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
	signed := proposalTestSigned(t, actor.signer, "")
	original := proto.Clone(signed)
	inv, err := efab.Parse(signed, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	request, err := requestFromProposal(inv)
	if err != nil {
		t.Fatal(err)
	}
	request.ChaincodeName = def.Name
	request.ClientSignedProposal = signed
	if _, err := service.selectLifecycleDefinition(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(signed, original) {
		t.Fatal("active definition routing rewrote the signed client proposal")
	}
}

type deploymentLedgerProbe struct {
	committerpb.QueryServiceClient
	mu           sync.Mutex
	rows         map[string]*committerpb.Row
	snapshots    map[string]map[string]*committerpb.Row
	begins, ends int
	high         uint64
}

func (q *deploymentLedgerProbe) BeginView(_ context.Context, p *committerpb.ViewParameters, _ ...grpc.CallOption) (*committerpb.View, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if p.IsoLevel != committerpb.IsoLevel_REPEATABLE_READ {
		return nil, fmt.Errorf("not a consistent view")
	}
	q.begins++
	id := fmt.Sprint(q.begins)
	snapshot := map[string]*committerpb.Row{}
	for key, row := range q.rows {
		snapshot[key] = proto.Clone(row).(*committerpb.Row)
	}
	q.snapshots[id] = snapshot
	return &committerpb.View{Id: id}, nil
}
func (q *deploymentLedgerProbe) EndView(_ context.Context, view *committerpb.View, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.ends++
	delete(q.snapshots, view.Id)
	return &emptypb.Empty{}, nil
}
func (q *deploymentLedgerProbe) GetRows(_ context.Context, query *committerpb.Query, _ ...grpc.CallOption) (*committerpb.Rows, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	snapshot, ok := q.snapshots[query.GetView().GetId()]
	if !ok {
		return nil, fmt.Errorf("missing view")
	}
	out := &committerpb.Rows{}
	for _, ns := range query.Namespaces {
		group := &committerpb.RowsNamespace{NsId: ns.NsId}
		for _, key := range ns.Keys {
			if row := snapshot[string(key)]; row != nil {
				group.Rows = append(group.Rows, proto.Clone(row).(*committerpb.Row))
			}
		}
		out.Namespaces = append(out.Namespaces, group)
	}
	return out, nil
}
func (q *deploymentLedgerProbe) publish(t *testing.T, def lifecycle.ChaincodeDefinition) {
	t.Helper()
	q.mu.Lock()
	defer q.mu.Unlock()
	q.high++
	put := func(key string, value []byte) {
		q.rows[key] = &committerpb.Row{Key: []byte(key), Value: value, Version: q.high}
	}
	value, err := lifecycle.MarshalLedgerDefinition("channelqc4", def)
	if err != nil {
		t.Fatal(err)
	}
	put(lifecycle.LedgerKey("channelqc4", def.Name), value)
	value, _ = lifecycle.MarshalLifecycleIndexEntry(lifecycle.NewLifecycleIndexEntry("channelqc4", q.high, def))
	put(lifecycle.LifecycleIndexEntryKey("channelqc4", q.high), value)
	put(lifecycle.LifecycleHighWatermarkKey("channelqc4"), lifecycle.MarshalLifecycleHighWatermark(q.high))
}
func newDeploymentRegistryService(t *testing.T) (*Service, *deploymentLedgerProbe) {
	t.Helper()
	store, err := lifecycle.NewMemoryStore("channelqc4")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	query := &deploymentLedgerProbe{rows: map[string]*committerpb.Row{}, snapshots: map[string]map[string]*committerpb.Row{}}
	return &Service{cfg: Config{ChannelID: "channelqc4"}, lifecycle: store, queryService: query, logger: sdk.NoOpLogger{}}, query
}
func TestDeploymentRegistryLoadsAtStartupAndLazilyRefreshes(t *testing.T) {
	service, q := newDeploymentRegistryService(t)
	// An undeployed runtime is not active, even if discovery could find its address.
	if _, err := service.selectLifecycleDefinition(t.Context(), InvocationRequest{ChaincodeName: "sample"}); status.Code(err) != codes.NotFound {
		t.Fatalf("uncommitted deployment activated: %v", err)
	}
	first := lifecycle.ChaincodeDefinition{Name: "sample", Version: "1.0", Sequence: 1}
	q.publish(t, first)
	req, err := service.selectLifecycleDefinition(t.Context(), InvocationRequest{ChaincodeName: "sample"})
	if err != nil || req.definition.Definition != first {
		t.Fatalf("lazy refresh: %+v %v", req, err)
	}
	resolver, err := newStaticChaincodeResolver([]StaticChaincodeConnectionConfig{{MSPID: "org-0", Name: "sample", Version: "1.0", Sequence: 1, Address: "127.0.0.1:9999"}, {MSPID: "org-0", Name: "sample", Version: "2.0", Sequence: 2, Address: "127.0.0.1:10000"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	executor := newLifecycleExecutor(service.lifecycle, "org-0", resolver, nil, nil)
	c, ok, err := executor.resolveChaincodeConnection(t.Context(), first)
	if err != nil || !ok || c.Address != "127.0.0.1:9999" {
		t.Fatalf("initial resolver binding: %+v %v", c, err)
	}
	second := first
	second.Sequence = 2
	second.Version = "2.0"
	q.publish(t, second)
	req, err = service.selectLifecycleDefinition(t.Context(), InvocationRequest{ChaincodeName: "sample", ChaincodeVersion: "old descriptive version"})
	if err != nil || req.definition.Definition != second {
		t.Fatalf("upgrade not loaded: %+v %v", req, err)
	}
	if _, ok, _ := service.lifecycle.GetResolvedConnection(t.Context(), "org-0", first); ok {
		t.Fatal("old endpoint binding retained")
	}
	c, ok, err = executor.resolveChaincodeConnection(t.Context(), second)
	if err != nil || !ok || c.Address != "127.0.0.1:10000" {
		t.Fatalf("new resolver binding: %+v %v", c, err)
	}
	restarted, _ := newDeploymentRegistryService(t)
	restarted.queryService = q
	if err := restarted.syncLifecycleFromLedger(t.Context()); err != nil {
		t.Fatal(err)
	}
	defs, err := restarted.lifecycle.ListCommitted(t.Context(), "", "")
	if err != nil || len(defs) != 1 || defs[0].Definition != second {
		t.Fatalf("startup restored obsolete revision: %+v %v", defs, err)
	}
	if q.begins != q.ends || len(q.snapshots) != 0 {
		t.Fatal("registry refresh leaked query views")
	}
}
func TestDeploymentRegistryInvalidRefreshDoesNotAdvanceCursor(t *testing.T) {
	for _, failure := range []string{"missing index", "wrong version", "wrong channel"} {
		t.Run(failure, func(t *testing.T) {
			s, q := newDeploymentRegistryService(t)
			def := lifecycle.ChaincodeDefinition{Name: "sample", Version: "1.0", Sequence: 1}
			q.publish(t, def)
			if err := s.syncLifecycleFromLedger(t.Context()); err != nil {
				t.Fatal(err)
			}
			def.Sequence = 2
			def.Version = "2.0"
			q.publish(t, def)
			switch failure {
			case "missing index":
				delete(q.rows, lifecycle.LifecycleIndexEntryKey("channelqc4", 2))
			case "wrong version":
				bad := def
				bad.Version = "tampered"
				value, _ := lifecycle.MarshalLedgerDefinition("channelqc4", bad)
				q.rows[lifecycle.LedgerKey("channelqc4", def.Name)].Value = value
			case "wrong channel":
				value, _ := lifecycle.MarshalLedgerDefinition("other", def)
				q.rows[lifecycle.LedgerKey("channelqc4", def.Name)].Value = value
			}
			if err := s.syncLifecycleFromLedger(t.Context()); err == nil {
				t.Fatal("invalid registry accepted")
			}
			current, _, _ := s.lifecycle.GetCommitted(t.Context(), def.Name)
			if s.lifecycle.Watermark() != 1 || current.Definition.Sequence != 1 || q.begins != q.ends {
				t.Fatal("invalid refresh advanced state/leaked snapshot")
			}
		})
	}
}
func TestDeploymentRegistryBatchesAndSerializesRefresh(t *testing.T) {
	s, q := newDeploymentRegistryService(t)
	for i := range 70 {
		q.publish(t, lifecycle.ChaincodeDefinition{Name: fmt.Sprintf("cc%d", i), Version: "1.0", Sequence: 1})
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := s.syncLifecycleFromLedger(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	defs, err := s.lifecycle.ListCommitted(t.Context(), "", "")
	if err != nil || len(defs) != 70 || s.lifecycle.Watermark() != 70 || q.begins != q.ends {
		t.Fatalf("registry batches lost definitions: %d %v", len(defs), err)
	}
}
