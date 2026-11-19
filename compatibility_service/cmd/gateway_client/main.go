// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	client "compatibility_service/pkg/client"
	gwclient "github.com/hyperledger/fabric-gateway/pkg/client"
	gwhash "github.com/hyperledger/fabric-gateway/pkg/hash"
	gwidentity "github.com/hyperledger/fabric-gateway/pkg/identity"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/gateway"
	msp "github.com/hyperledger/fabric-protos-go-apiv2/msp"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := newCommand().ExecuteContext(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

func newCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use: "gateway_client", Short: "Fabric Gateway SDK client for transactions and chaincode events",
		SilenceUsage: true, SilenceErrors: true,
		CompletionOptions: cobra.CompletionOptions{DisableDefaultCmd: true},
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			timeout, _ := cmd.Flags().GetDuration("timeout")
			if timeout < 0 {
				return fmt.Errorf("timeout must not be negative")
			}
			return nil
		},
	}
	cmd.PersistentFlags().StringP("config", "c", "", "Path to the existing client YAML configuration")
	cmd.PersistentFlags().String("host", "", "Target orchestrator host:port")
	cmd.PersistentFlags().Duration("timeout", 60*time.Second, "Deadline for this Gateway operation; 0 waits until interrupted")
	cmd.MarkPersistentFlagRequired("config") //nolint:errcheck
	cmd.AddCommand(newInvocationCommand(false), newInvocationCommand(true), newSubmitCommand(), newCommitStatusCommand(), newEventsCommand())
	return cmd
}

// Evaluate and Endorse share proposal creation and signing through the official
// SDK. An Endorse result is saved in the SDK's PreparedTransaction format.
func newInvocationCommand(endorse bool) *cobra.Command {
	operation, description := "evaluate", "Evaluate a proposal and print the raw chaincode result"
	if endorse {
		operation, description = "endorse", "Endorse a proposal and save its prepared transaction without submitting"
	}
	cmd := &cobra.Command{
		Use: operation + ` '{"Function":"get","Args":["key"]}'`, Short: description, Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, input, transient, err := client.ParseTxArgs(args[0])
			if err != nil {
				return err
			}
			if len(input) == 0 || len(input[0]) == 0 {
				return fmt.Errorf("function is required")
			}
			route, err := chaincodeRoute(cmd)
			if err != nil {
				return err
			}
			targets, _ := cmd.Flags().GetStringSlice("target-orgs")
			var output string
			var isInit bool
			if endorse {
				output, _ = cmd.Flags().GetString("output")
				isInit, _ = cmd.Flags().GetBool("is-init")
				if strings.TrimSpace(output) == "" || output == "-" {
					return fmt.Errorf("output must be a file path")
				}
			}
			return withGateway(cmd, func(ctx context.Context, connection *gatewayConnection) error {
				contract := connection.gateway.GetNetwork(connection.config.ChannelID).GetContract(route)
				proposal, err := contract.NewProposal(string(input[0]), gwclient.WithBytesArguments(input[1:]...), gwclient.WithTransient(transient), gwclient.WithEndorsingOrganizations(targets...))
				if err != nil {
					return err
				}
				if isInit {
					proposal, err = proposalWithInit(connection.gateway, proposal)
					if err != nil {
						return fmt.Errorf("prepare Gateway Init proposal: %w", err)
					}
				}
				if !endorse {
					result, err := proposal.EvaluateWithContext(ctx)
					if err != nil {
						return fmt.Errorf("Gateway Evaluate: %w", err)
					}
					_, err = cmd.OutOrStdout().Write(result)
					return err
				}
				tx, err := proposal.EndorseWithContext(ctx)
				if err != nil {
					return fmt.Errorf("Gateway Endorse: %w", err)
				}
				data, err := tx.Bytes()
				if err != nil {
					return err
				}
				if err := savePreparedTransaction(output, data); err != nil {
					return err
				}
				out := transactionResult(tx)
				out.PreparedTransaction = output
				return printJSON(cmd, out)
			})
		},
	}
	addChaincodeFlags(cmd)
	cmd.Flags().StringSlice("target-orgs", nil, "Target organization MSP IDs")
	if endorse {
		cmd.Flags().StringP("output", "o", "", "Output file for the SDK prepared transaction")
		cmd.Flags().Bool("is-init", false, "Dispatch to shim Init; initialization rules are owned by the application")
		cmd.MarkFlagRequired("output") //nolint:errcheck
	}
	return cmd
}

func addChaincodeFlags(cmd *cobra.Command) {
	cmd.Flags().StringP("name", "n", "", "Committed chaincode name; execution uses its active definition")
	cmd.Flags().String("namespace", "", "Fabric-X namespace")
	cmd.MarkFlagRequired("name")      //nolint:errcheck
	cmd.MarkFlagRequired("namespace") //nolint:errcheck
}

func chaincodeRoute(cmd *cobra.Command) (string, error) {
	name, _ := cmd.Flags().GetString("name")
	namespace, _ := cmd.Flags().GetString("namespace")
	if name == "" || namespace == "" || strings.ContainsAny(name+namespace, ": \t\r\n") {
		return "", fmt.Errorf("name and namespace must be separate, nonempty values without colons or whitespace")
	}
	return name + ":" + namespace, nil
}

// The pinned SDK has no Init proposal option. Set the field while the proposal
// is unsigned, then let the SDK sign the complete proposal during endorsement.
func proposalWithInit(gw *gwclient.Gateway, proposal *gwclient.Proposal) (*gwclient.Proposal, error) {
	data, err := proposal.Bytes()
	if err != nil {
		return nil, err
	}
	proposed := &gateway.ProposedTransaction{}
	if err := proto.Unmarshal(data, proposed); err != nil {
		return nil, err
	}
	signed := proposed.GetProposal()
	if signed == nil || len(signed.ProposalBytes) == 0 || len(signed.Signature) != 0 {
		return nil, fmt.Errorf("Init requires an unsigned proposal")
	}
	fabricProposal := &peer.Proposal{}
	if err := proto.Unmarshal(signed.ProposalBytes, fabricProposal); err != nil {
		return nil, err
	}
	payload := &peer.ChaincodeProposalPayload{}
	if err := proto.Unmarshal(fabricProposal.Payload, payload); err != nil {
		return nil, err
	}
	invocation := &peer.ChaincodeInvocationSpec{}
	if err := proto.Unmarshal(payload.Input, invocation); err != nil {
		return nil, err
	}
	if invocation.GetChaincodeSpec().GetInput() == nil {
		return nil, fmt.Errorf("proposal has no chaincode input")
	}
	invocation.ChaincodeSpec.Input.IsInit = true
	payload.Input, err = proto.Marshal(invocation)
	if err != nil {
		return nil, err
	}
	fabricProposal.Payload, err = proto.Marshal(payload)
	if err != nil {
		return nil, err
	}
	signed.ProposalBytes, err = proto.Marshal(fabricProposal)
	if err != nil {
		return nil, err
	}
	data, err = proto.Marshal(proposed)
	if err != nil {
		return nil, err
	}
	return gw.NewProposal(data)
}

func newSubmitCommand() *cobra.Command {
	return &cobra.Command{
		Use: "submit transaction.pb", Short: "Sign and submit a prepared transaction; return after ordering acknowledges it", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			data, err := os.ReadFile(args[0])
			if err != nil {
				return fmt.Errorf("read prepared transaction: %w", err)
			}
			return withGateway(cmd, func(ctx context.Context, connection *gatewayConnection) error {
				if err := validatePreparedTransaction(data, connection); err != nil {
					return err
				}
				tx, err := connection.gateway.NewTransaction(data)
				if err != nil {
					return fmt.Errorf("load SDK prepared transaction: %w", err)
				}
				if _, err := tx.SubmitWithContext(ctx); err != nil {
					return fmt.Errorf("Gateway Submit tx_id=%s (use commitstatus to check an uncertain outcome): %w", tx.TransactionID(), err)
				}
				out := transactionResult(tx)
				out.Submitted = true
				return printJSON(cmd, out)
			})
		},
	}
}

func newCommitStatusCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use: "commitstatus --tx-id TRANSACTION_ID", Short: "Return the final status or wait until this request's deadline", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			txID, _ := cmd.Flags().GetString("tx-id")
			if txID == "" || strings.TrimSpace(txID) != txID {
				return fmt.Errorf("tx-id must be nonempty without surrounding whitespace")
			}
			return withGateway(cmd, func(ctx context.Context, connection *gatewayConnection) error {
				creator, err := proto.Marshal(&msp.SerializedIdentity{Mspid: connection.identity.MspID(), IdBytes: []byte(connection.identity.Credentials())})
				if err != nil {
					return err
				}
				request, err := proto.Marshal(&gateway.CommitStatusRequest{ChannelId: connection.config.ChannelID, TransactionId: txID, Identity: creator})
				if err != nil {
					return err
				}
				data, err := proto.Marshal(&gateway.SignedCommitStatusRequest{Request: request})
				if err != nil {
					return err
				}
				commit, err := connection.gateway.NewCommit(data)
				if err != nil {
					return err
				}
				result, err := commit.StatusWithContext(ctx)
				if err != nil {
					return fmt.Errorf("Gateway CommitStatus tx_id=%s: %w", txID, err)
				}
				if err := printJSON(cmd, struct {
					TxID           string `json:"tx_id"`
					ValidationCode string `json:"validation_code"`
					Successful     bool   `json:"successful"`
					BlockNum       uint64 `json:"block_num"`
				}{result.TransactionID, result.Code.String(), result.Successful, result.BlockNumber}); err != nil {
					return err
				}
				if !result.Successful {
					return fmt.Errorf("transaction %s failed validation: %s", txID, result.Code)
				}
				return nil
			})
		},
	}
	cmd.Flags().String("tx-id", "", "Transaction ID, including transactions submitted by other instances")
	cmd.MarkFlagRequired("tx-id") //nolint:errcheck
	return cmd
}

func newEventsCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use: "events", Short: "Listen for committed chaincode events, printing one JSON object per event", Args: cobra.NoArgs,
		Long: "Listen until interrupted, or until --timeout expires. Without a start block or saved checkpoint, only future events are delivered. Reuse a checkpoint file only for the same channel and chaincode.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			route, err := chaincodeRoute(cmd)
			if err != nil {
				return err
			}
			var options []gwclient.ChaincodeEventsOption
			if cmd.Flags().Changed("start-block") {
				start, _ := cmd.Flags().GetUint64("start-block")
				options = append(options, gwclient.WithStartBlock(start))
			}
			var checkpoint *gwclient.FileCheckpointer
			if cmd.Flags().Changed("checkpoint") {
				path, _ := cmd.Flags().GetString("checkpoint")
				if strings.TrimSpace(path) == "" || path == "-" {
					return fmt.Errorf("checkpoint must be a file path")
				}
				checkpoint, err = gwclient.NewFileCheckpointer(path)
				if err != nil {
					return fmt.Errorf("open event checkpoint: %w", err)
				}
				defer checkpoint.Close() //nolint:errcheck
				options = append(options, gwclient.WithCheckpoint(checkpoint))
			}
			return withGateway(cmd, func(ctx context.Context, connection *gatewayConnection) error {
				events, err := connection.gateway.GetNetwork(connection.config.ChannelID).ChaincodeEvents(ctx, route, options...)
				if err != nil {
					return fmt.Errorf("Gateway ChaincodeEvents: %w", err)
				}
				fmt.Fprintf(cmd.ErrOrStderr(), "Watching %s on channel %s; press Ctrl+C to stop\n", route, connection.config.ChannelID)
				encoder := json.NewEncoder(cmd.OutOrStdout())
				for event := range events {
					out := struct {
						BlockNum      uint64 `json:"block_num"`
						TxID          string `json:"tx_id"`
						ChaincodeName string `json:"chaincode_name"`
						EventName     string `json:"event_name"`
						Payload       string `json:"payload,omitempty"`
						PayloadBase64 string `json:"payload_base64,omitempty"`
					}{BlockNum: event.BlockNumber, TxID: event.TransactionID, ChaincodeName: event.ChaincodeName, EventName: event.EventName, PayloadBase64: base64.StdEncoding.EncodeToString(event.Payload)}
					if utf8.Valid(event.Payload) {
						out.Payload = string(event.Payload)
					}
					if err := encoder.Encode(out); err != nil {
						return fmt.Errorf("write chaincode event: %w", err)
					}
					if checkpoint != nil {
						if err := checkpoint.CheckpointChaincodeEvent(event); err != nil {
							return fmt.Errorf("save event checkpoint: %w", err)
						}
					}
				}
				if ctx.Err() == context.Canceled {
					return nil
				}
				if err := ctx.Err(); err != nil {
					return fmt.Errorf("Gateway ChaincodeEvents: %w", err)
				}
				return fmt.Errorf("Gateway ChaincodeEvents stream closed unexpectedly; reconnect using a checkpoint or start block")
			})
		},
	}
	addChaincodeFlags(cmd)
	cmd.Flags().Uint64("start-block", 0, "Replay from this block, inclusive, then follow new events; omitted means future events only")
	cmd.Flags().String("checkpoint", "", "SDK checkpoint file to resume and save progress after each printed event; takes precedence over start-block")
	cmd.Flags().Duration("timeout", 0, "Stop listening after this duration; 0 waits until interrupted")
	return cmd
}

type gatewayConnection struct {
	config      client.Config
	gateway     *gwclient.Gateway
	identity    *gwidentity.X509Identity
	certificate *x509.Certificate
}

// Only the SDK binary imports the Gateway client library. Both binaries share
// MSP signing and TLS setup through pkg/client.
func withGateway(cmd *cobra.Command, run func(context.Context, *gatewayConnection) error) error {
	path, _ := cmd.Flags().GetString("config")
	host, _ := cmd.Flags().GetString("host")
	cfg, err := client.LoadConfig(path, host)
	if err != nil {
		return err
	}
	transport, err := client.Connect(cfg)
	if err != nil {
		return err
	}
	defer transport.Close() //nolint:errcheck
	creator, err := transport.Signer.Serialize()
	if err != nil {
		return err
	}
	serialized := &msp.SerializedIdentity{}
	if err := proto.Unmarshal(creator, serialized); err != nil {
		return err
	}
	cert, err := gwidentity.CertificateFromPEM(serialized.IdBytes)
	if err != nil {
		return err
	}
	id, err := gwidentity.NewX509Identity(serialized.Mspid, cert)
	if err != nil {
		return err
	}
	// The shared MSP signer hashes the original bytes internally; NONE avoids
	// hashing twice while the SDK signs proposals, transactions and status requests.
	gw, err := gwclient.Connect(id, gwclient.WithClientConnection(transport.Peer.Connection()), gwclient.WithHash(gwhash.NONE), gwclient.WithSign(transport.Signer.Sign))
	if err != nil {
		return err
	}
	defer gw.Close() //nolint:errcheck
	timeout, _ := cmd.Flags().GetDuration("timeout")
	var ctx context.Context
	var cancel context.CancelFunc
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(cmd.Context(), timeout)
	} else {
		ctx, cancel = context.WithCancel(cmd.Context())
	}
	defer cancel()
	return run(ctx, &gatewayConnection{config: cfg, gateway: gw, identity: id, certificate: cert})
}

func validatePreparedTransaction(data []byte, connection *gatewayConnection) error {
	prepared := &gateway.PreparedTransaction{}
	if err := proto.Unmarshal(data, prepared); err != nil {
		return fmt.Errorf("invalid SDK prepared transaction: %w", err)
	}
	if prepared.TransactionId == "" || prepared.Envelope == nil || len(prepared.Envelope.Payload) == 0 {
		return fmt.Errorf("SDK prepared transaction is missing its transaction ID or envelope")
	}
	payload := &common.Payload{}
	if err := proto.Unmarshal(prepared.Envelope.Payload, payload); err != nil {
		return fmt.Errorf("invalid prepared payload: %w", err)
	}
	channel := &common.ChannelHeader{}
	if err := proto.Unmarshal(payload.GetHeader().GetChannelHeader(), channel); err != nil {
		return fmt.Errorf("invalid prepared channel header: %w", err)
	}
	if channel.Type != int32(common.HeaderType_ENDORSER_TRANSACTION) || channel.TxId != prepared.TransactionId {
		return fmt.Errorf("prepared transaction header does not match its type or transaction ID")
	}
	if channel.ChannelId != connection.config.ChannelID {
		return fmt.Errorf("prepared transaction channel %q does not match configured channel %q", channel.ChannelId, connection.config.ChannelID)
	}
	signature := &common.SignatureHeader{}
	if err := proto.Unmarshal(payload.GetHeader().GetSignatureHeader(), signature); err != nil {
		return fmt.Errorf("invalid prepared signature header: %w", err)
	}
	creator := &msp.SerializedIdentity{}
	if err := proto.Unmarshal(signature.Creator, creator); err != nil {
		return fmt.Errorf("invalid prepared creator: %w", err)
	}
	cert, err := gwidentity.CertificateFromPEM(creator.IdBytes)
	if err != nil {
		return fmt.Errorf("invalid prepared creator certificate: %w", err)
	}
	if creator.Mspid != connection.identity.MspID() || !bytes.Equal(cert.Raw, connection.certificate.Raw) {
		return fmt.Errorf("prepared transaction belongs to a different client identity; use its original client's configuration")
	}
	return nil
}

type transactionOutput struct {
	TxID                string `json:"tx_id"`
	Submitted           bool   `json:"submitted"`
	PreparedTransaction string `json:"prepared_transaction,omitempty"`
	Payload             string `json:"payload,omitempty"`
	PayloadBase64       string `json:"payload_base64,omitempty"`
}

func transactionResult(tx *gwclient.Transaction) transactionOutput {
	out := transactionOutput{TxID: tx.TransactionID()}
	if payload := tx.Result(); len(payload) > 0 {
		out.PayloadBase64 = base64.StdEncoding.EncodeToString(payload)
		if utf8.Valid(payload) {
			out.Payload = string(payload)
		}
	}
	return out
}

func printJSON(cmd *cobra.Command, value any) error {
	encoder := json.NewEncoder(cmd.OutOrStdout())
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func savePreparedTransaction(path string, data []byte) error {
	if strings.TrimSpace(path) == "" || path == "-" {
		return fmt.Errorf("output must be a file path")
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".gateway-transaction-*")
	if err != nil {
		return fmt.Errorf("create prepared transaction: %w", err)
	}
	defer os.Remove(file.Name()) //nolint:errcheck
	if _, err := file.Write(data); err != nil {
		file.Close() //nolint:errcheck
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return fmt.Errorf("save prepared transaction: %w", err)
	}
	return nil
}
