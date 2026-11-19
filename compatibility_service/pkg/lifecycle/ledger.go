// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/url"
	"strconv"
	"time"

	"github.com/hyperledger/fabric-x-common/api/applicationpb"
	"github.com/hyperledger/fabric-x-common/api/committerpb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/emptypb"
)

const DefaultLedgerNamespace = "0"
const lifecycleLedgerSchema = 3

type LedgerDefinition struct {
	SchemaVersion int    `json:"schema_version"`
	ChannelID     string `json:"channel_id"`
	Name          string `json:"name"`
	Version       string `json:"version"`
	Sequence      int64  `json:"sequence"`
}

type LifecycleIndexEntry struct {
	SchemaVersion int    `json:"schema_version"`
	Number        uint64 `json:"number"`
	DefinitionKey string `json:"definition_key"`
	ChannelID     string `json:"channel_id"`
	Name          string `json:"name"`
	Version       string `json:"version"`
	Sequence      int64  `json:"sequence"`
}

func channelKeyPrefix(channel string) string {
	return "_lifecycle/channels/" + url.PathEscape(channel) + "/"
}
func LedgerKey(channel, name string) string {
	return channelKeyPrefix(channel) + "chaincodes/" + url.PathEscape(name)
}
func LifecycleHighWatermarkKey(channel string) string {
	return channelKeyPrefix(channel) + "index/high_watermark"
}
func LifecycleIndexEntryKey(channel string, n uint64) string {
	return fmt.Sprintf("%sindex/%020d", channelKeyPrefix(channel), n)
}
func MarshalLedgerDefinition(channel string, def ChaincodeDefinition) ([]byte, error) {
	if channel == "" {
		return nil, fmt.Errorf("channel ID is required")
	}
	if err := validateDefinition(def); err != nil {
		return nil, err
	}
	return json.Marshal(LedgerDefinition{lifecycleLedgerSchema, channel, def.Name, def.Version, def.Sequence})
}
func decodeRecord(data []byte, out any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("unexpected trailing deployment record data")
	}
	return nil
}
func UnmarshalLedgerDefinition(data []byte) (LedgerDefinition, error) {
	var d LedgerDefinition
	if err := decodeRecord(data, &d); err != nil {
		return d, fmt.Errorf("decode deployment record (legacy lifecycle records require redeployment): %w", err)
	}
	if d.SchemaVersion != lifecycleLedgerSchema || d.ChannelID == "" {
		return d, fmt.Errorf("unsupported deployment record schema; legacy lifecycle records require redeployment")
	}
	return d, validateDefinition(ChaincodeDefinitionFromLedger(d))
}
func ChaincodeDefinitionFromLedger(d LedgerDefinition) ChaincodeDefinition {
	return ChaincodeDefinition{Name: d.Name, Version: d.Version, Sequence: d.Sequence}
}
func NewLifecycleIndexEntry(channel string, n uint64, def ChaincodeDefinition) LifecycleIndexEntry {
	return LifecycleIndexEntry{lifecycleLedgerSchema, n, LedgerKey(channel, def.Name), channel, def.Name, def.Version, def.Sequence}
}
func MarshalLifecycleIndexEntry(e LifecycleIndexEntry) ([]byte, error) { return json.Marshal(e) }
func UnmarshalLifecycleIndexEntry(data []byte) (LifecycleIndexEntry, error) {
	var e LifecycleIndexEntry
	if err := decodeRecord(data, &e); err != nil {
		return e, err
	}
	if e.SchemaVersion != lifecycleLedgerSchema || e.ChannelID == "" || e.Number == 0 || e.DefinitionKey != LedgerKey(e.ChannelID, e.Name) {
		return e, fmt.Errorf("invalid deployment index entry")
	}
	return e, validateDefinition(ChaincodeDefinition{Name: e.Name, Version: e.Version, Sequence: e.Sequence})
}
func MarshalLifecycleHighWatermark(n uint64) []byte { return []byte(strconv.FormatUint(n, 10)) }
func UnmarshalLifecycleHighWatermark(b []byte) (uint64, error) {
	if len(b) == 0 {
		return 0, nil
	}
	return strconv.ParseUint(string(b), 10, 64)
}

// DeploymentArtifact uses fxconfig's public JSON envelope. The native payload
// has no metadata: the pinned fxconfig signer calls ASN1Marshal(txID, nil).
type DeploymentArtifact struct {
	TxID string
	Tx   *applicationpb.Tx
}

func (a DeploymentArtifact) MarshalJSON() ([]byte, error) {
	if a.TxID == "" || a.Tx == nil {
		return nil, fmt.Errorf("transaction ID and native transaction are required")
	}
	tx, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(a.Tx)
	if err != nil {
		return nil, err
	}
	return json.Marshal(struct {
		TxID string          `json:"txID"`
		Tx   json.RawMessage `json:"tx"`
	}{a.TxID, tx})
}

// DeploymentQuery is the existing Query Service boundary; no lifecycle RPC or
// administrative private key is needed to prepare an unsigned artifact.
type DeploymentQuery interface {
	GetRows(context.Context, *committerpb.Query, ...grpc.CallOption) (*committerpb.Rows, error)
	GetNamespacePolicies(context.Context, *emptypb.Empty, ...grpc.CallOption) (*applicationpb.NamespacePolicies, error)
	BeginView(context.Context, *committerpb.ViewParameters, ...grpc.CallOption) (*committerpb.View, error)
	EndView(context.Context, *committerpb.View, ...grpc.CallOption) (*emptypb.Empty, error)
}

func ReadRows(ctx context.Context, q DeploymentQuery, view *committerpb.View, namespace string, keys ...string) (map[string]*committerpb.Row, error) {
	var encoded [][]byte
	for _, k := range keys {
		encoded = append(encoded, []byte(k))
	}
	res, err := q.GetRows(ctx, &committerpb.Query{View: view, Namespaces: []*committerpb.QueryNamespace{{NsId: namespace, Keys: encoded}}})
	if err != nil {
		return nil, err
	}
	out := map[string]*committerpb.Row{}
	for _, ns := range res.GetNamespaces() {
		if ns.GetNsId() == namespace {
			for _, r := range ns.GetRows() {
				out[string(r.GetKey())] = r
			}
		}
	}
	return out, nil
}
func BeginView(ctx context.Context, q DeploymentQuery) (*committerpb.View, error) {
	v, err := q.BeginView(ctx, &committerpb.ViewParameters{IsoLevel: committerpb.IsoLevel_REPEATABLE_READ})
	if err != nil {
		return nil, err
	}
	if v == nil || v.GetId() == "" {
		return nil, fmt.Errorf("query service returned an empty deployment view")
	}
	return v, nil
}
func EndView(ctx context.Context, q DeploymentQuery, v *committerpb.View) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_, _ = q.EndView(cleanup, v)
}
func rowVersion(r *committerpb.Row) *uint64 {
	if r == nil {
		return nil
	}
	v := r.Version
	return &v
}

// PrepareDeployment builds ledger writes only. It neither signs, submits nor
// mutates a local Orchestrator cache. Each administrator signs this same artifact.
func PrepareDeployment(ctx context.Context, q DeploymentQuery, channel, namespace string, def ChaincodeDefinition) (DeploymentArtifact, error) {
	var empty DeploymentArtifact
	if q == nil || channel == "" || namespace == "" {
		return empty, fmt.Errorf("query service, channel and deployment namespace are required")
	}
	if err := validateDefinition(def); err != nil {
		return empty, err
	}
	policies, err := q.GetNamespacePolicies(ctx, &emptypb.Empty{})
	if err != nil {
		return empty, fmt.Errorf("read deployment namespace policy: %w", err)
	}
	var nsVersion uint64
	found := false
	for _, p := range policies.GetPolicies() {
		if p.GetNamespace() == namespace {
			nsVersion = p.GetVersion()
			found = true
			break
		}
	}
	if !found {
		return empty, fmt.Errorf("deployment namespace %s does not exist; create its admin policy with fxconfig first", namespace)
	}
	view, err := BeginView(ctx, q)
	if err != nil {
		return empty, fmt.Errorf("begin deployment view: %w", err)
	}
	defer EndView(ctx, q, view)
	key, highKey := LedgerKey(channel, def.Name), LifecycleHighWatermarkKey(channel)
	rows, err := ReadRows(ctx, q, view, namespace, key, highKey)
	if err != nil {
		return empty, err
	}
	var current *ChaincodeDefinition
	if row := rows[key]; row != nil {
		old, err := UnmarshalLedgerDefinition(row.Value)
		if err != nil {
			return empty, err
		}
		if old.ChannelID != channel || old.Name != def.Name {
			return empty, fmt.Errorf("deployment definition identity mismatch")
		}
		d := ChaincodeDefinitionFromLedger(old)
		current = &d
	}
	if err := ValidateNextSequence(current, def); err != nil {
		return empty, err
	}
	var high uint64
	if row := rows[highKey]; row != nil {
		high, err = UnmarshalLifecycleHighWatermark(row.Value)
		if err != nil {
			return empty, err
		}
	}
	if high == math.MaxUint64 {
		return empty, fmt.Errorf("deployment index is exhausted")
	}
	index := high + 1
	indexKey := LifecycleIndexEntryKey(channel, index)
	entries, err := ReadRows(ctx, q, view, namespace, indexKey)
	if err != nil {
		return empty, err
	}
	if entries[indexKey] != nil {
		return empty, fmt.Errorf("deployment index entry already exists: %s", indexKey)
	}
	value, err := MarshalLedgerDefinition(channel, def)
	if err != nil {
		return empty, err
	}
	entry, err := MarshalLifecycleIndexEntry(NewLifecycleIndexEntry(channel, index, def))
	if err != nil {
		return empty, err
	}
	nonce := make([]byte, 32)
	if _, err := rand.Read(nonce); err != nil {
		return empty, err
	}
	return DeploymentArtifact{TxID: hex.EncodeToString(nonce), Tx: &applicationpb.Tx{Namespaces: []*applicationpb.TxNamespace{{NsId: namespace, NsVersion: nsVersion, ReadWrites: []*applicationpb.ReadWrite{
		{Key: []byte(key), Version: rowVersion(rows[key]), Value: value},
		{Key: []byte(highKey), Version: rowVersion(rows[highKey]), Value: MarshalLifecycleHighWatermark(index)},
		{Key: []byte(indexKey), Value: entry},
	}}}}}, nil
}
