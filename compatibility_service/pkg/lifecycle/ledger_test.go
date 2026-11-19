// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/hyperledger/fabric-x-common/api/applicationpb"
	"github.com/hyperledger/fabric-x-common/api/committerpb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

type deploymentQueryProbe struct {
	rows                map[string]*committerpb.Row
	policies            *applicationpb.NamespacePolicies
	reads, begins, ends int
	readError           error
	canceledCleanup     bool
}

func (q *deploymentQueryProbe) GetRows(ctx context.Context, query *committerpb.Query, _ ...grpc.CallOption) (*committerpb.Rows, error) {
	q.reads++
	if query.GetView().GetId() != "snapshot" {
		return nil, errors.New("missing stable deployment view")
	}
	if q.readError != nil {
		return nil, q.readError
	}
	out := &committerpb.Rows{}
	for _, ns := range query.Namespaces {
		result := &committerpb.RowsNamespace{NsId: ns.NsId}
		for _, key := range ns.Keys {
			if row := q.rows[string(key)]; row != nil {
				copy := proto.Clone(row).(*committerpb.Row)
				copy.Key = key
				result.Rows = append(result.Rows, copy)
			}
		}
		out.Namespaces = append(out.Namespaces, result)
	}
	return out, nil
}
func (q *deploymentQueryProbe) GetNamespacePolicies(context.Context, *emptypb.Empty, ...grpc.CallOption) (*applicationpb.NamespacePolicies, error) {
	return q.policies, nil
}
func (q *deploymentQueryProbe) BeginView(_ context.Context, p *committerpb.ViewParameters, _ ...grpc.CallOption) (*committerpb.View, error) {
	q.begins++
	if p.IsoLevel != committerpb.IsoLevel_REPEATABLE_READ {
		return nil, errors.New("incorrect isolation")
	}
	return &committerpb.View{Id: "snapshot"}, nil
}
func (q *deploymentQueryProbe) EndView(ctx context.Context, _ *committerpb.View, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	q.ends++
	q.canceledCleanup = ctx.Err() != nil
	return &emptypb.Empty{}, nil
}
func newDeploymentQueryProbe() *deploymentQueryProbe {
	return &deploymentQueryProbe{rows: map[string]*committerpb.Row{}, policies: &applicationpb.NamespacePolicies{Policies: []*applicationpb.PolicyItem{{Namespace: "0", Version: 7}}}}
}

func TestPrepareDeploymentExportsUnsignedNativeWrites(t *testing.T) {
	q := newDeploymentQueryProbe()
	def := ChaincodeDefinition{Name: "sample", Version: "1.0", Sequence: 1}
	artifact, err := PrepareDeployment(t.Context(), q, "channel", "0", def)
	if err != nil {
		t.Fatal(err)
	}
	if len(q.rows) != 0 || q.begins != 1 || q.ends != 1 {
		t.Fatal("preparation modified state or leaked view")
	}
	tx := artifact.Tx
	if len(artifact.TxID) != 64 || len(tx.Metadata) != 0 || len(tx.Endorsements) != 0 || len(tx.Namespaces) != 1 {
		t.Fatalf("unexpected artifact: %+v", artifact)
	}
	ns := tx.Namespaces[0]
	if ns.NsId != "0" || ns.NsVersion != 7 || len(ns.ReadWrites) != 3 || len(ns.BlindWrites) != 0 {
		t.Fatalf("unexpected deployment writes: %v", ns)
	}
	for _, rw := range ns.ReadWrites {
		if rw.Version != nil {
			t.Fatal("new keys must carry absent-key dependencies")
		}
	}
	record, err := UnmarshalLedgerDefinition(ns.ReadWrites[0].Value)
	if err != nil || ChaincodeDefinitionFromLedger(record) != def {
		t.Fatalf("definition %+v %v", record, err)
	}
	data, err := json.Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		TxID string          `json:"txID"`
		Tx   json.RawMessage `json:"tx"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		t.Fatal(err)
	}
	decoded := &applicationpb.Tx{}
	if err := protojson.Unmarshal(envelope.Tx, decoded); err != nil || !proto.Equal(decoded, tx) || envelope.TxID != artifact.TxID {
		t.Fatalf("fxconfig JSON is not lossless: %v", err)
	}
	for _, forbidden := range []string{"address", "package_id", "initialized", "init_required"} {
		if strings.Contains(string(data), forbidden) {
			t.Fatalf("artifact contains %s", forbidden)
		}
	}
}
func TestPrepareUpgradeUsesCurrentLedgerDependencies(t *testing.T) {
	q := newDeploymentQueryProbe()
	first := ChaincodeDefinition{Name: "sample", Version: "1.0", Sequence: 1}
	data, _ := MarshalLedgerDefinition("channel", first)
	q.rows[LedgerKey("channel", "sample")] = &committerpb.Row{Key: []byte(LedgerKey("channel", "sample")), Value: data, Version: 4}
	q.rows[LifecycleHighWatermarkKey("channel")] = &committerpb.Row{Key: []byte(LifecycleHighWatermarkKey("channel")), Value: MarshalLifecycleHighWatermark(9), Version: 8}
	next := first
	next.Version = "2.0"
	next.Sequence = 2
	artifact, err := PrepareDeployment(t.Context(), q, "channel", "0", next)
	if err != nil {
		t.Fatal(err)
	}
	writes := artifact.Tx.Namespaces[0].ReadWrites
	if *writes[0].Version != 4 || *writes[1].Version != 8 || writes[2].Version != nil || string(writes[2].Key) != LifecycleIndexEntryKey("channel", 10) {
		t.Fatalf("missing MVCC dependencies: %v", writes)
	}
	next.Sequence = 1
	if _, err := PrepareDeployment(t.Context(), q, "channel", "0", next); err == nil {
		t.Fatal("version change reset the sequence")
	}
	if q.begins != q.ends {
		t.Fatal("failed builder leaked its view")
	}
}
func TestPrepareDeploymentFailsClosedAndReleasesView(t *testing.T) {
	for _, scenario := range []string{"missing namespace", "read failure", "occupied index", "corrupt definition"} {
		t.Run(scenario, func(t *testing.T) {
			q := newDeploymentQueryProbe()
			switch scenario {
			case "missing namespace":
				q.policies = nil
			case "read failure":
				q.readError = errors.New("query unavailable")
			case "occupied index":
				q.rows[LifecycleIndexEntryKey("channel", 1)] = &committerpb.Row{Value: []byte("occupied")}
			case "corrupt definition":
				q.rows[LedgerKey("channel", "sample")] = &committerpb.Row{Value: []byte(`{"schema_version":2,"initialized":true}`)}
			}
			a, err := PrepareDeployment(t.Context(), q, "channel", "0", ChaincodeDefinition{Name: "sample", Version: "1.0", Sequence: 1})
			if err == nil || a.Tx != nil || q.begins != q.ends {
				t.Fatalf("failed preparation produced artifact/leaked view: %v", err)
			}
		})
	}
}
func TestDeploymentCodecRejectsLegacyAndInconsistentIndex(t *testing.T) {
	def := ChaincodeDefinition{Name: "a/b", Version: "1.0", Sequence: 1}
	data, _ := MarshalLedgerDefinition("channel", def)
	if _, err := UnmarshalLedgerDefinition(append(data, []byte(" {}")...)); err == nil {
		t.Fatal("trailing record accepted")
	}
	entry := NewLifecycleIndexEntry("channel", 1, def)
	entry.DefinitionKey = "other"
	data, _ = MarshalLifecycleIndexEntry(entry)
	if _, err := UnmarshalLifecycleIndexEntry(data); err == nil {
		t.Fatal("wrong index identity accepted")
	}
}
