/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	client "compatibility_service/pkg/client"
	"compatibility_service/pkg/orchestrator"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric-x-common/protoutil"
	"github.com/spf13/cobra"
	"google.golang.org/grpc/metadata"
)

type Config = client.Config

type txInput = client.TxInput

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cmd := &cobra.Command{
		Use:   "client",
		Short: "Client - Example Fabric-X helper client",
		Long: `Client sends invocations to the orchestrator gRPC endpoint.

  query  — endorse only; prints the response payload (read-only)
  invoke — runs the write path and prints the orchestrator result`,
	}
	cmd.PersistentFlags().StringP("config", "c", "", "Path to configuration file")
	cmd.PersistentFlags().String("namespace", "", "Fabric-X namespace to invoke")
	cmd.PersistentFlags().StringP("name", "n", "", "Lifecycle chaincode name")
	cmd.PersistentFlags().StringP("version", "v", "", "Optional proposal version label; execution uses the committed definition by name")
	cmd.PersistentFlags().String("host", "", "Target orchestrator host:port")
	cmd.MarkPersistentFlagRequired("config")
	cmd.MarkPersistentFlagRequired("namespace")
	cmd.MarkPersistentFlagRequired("name")

	cmd.AddCommand(newQueryCmd(), newInvokeCmd())

	if err := cmd.ExecuteContext(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func newQueryCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   `query '{"Args":[]}'`,
		Short: "Send a read-only proposal and print the response payload",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, _, txArgs, transient, err := prepare(cmd, args[0])
			if err != nil {
				return err
			}
			ns, err := namespaceFromFlag(cmd)
			if err != nil {
				return err
			}
			ccName, ccVersion, err := chaincodeIdentity(cmd)
			if err != nil {
				return err
			}
			res, err := callOrchestrator(cmd.Context(), cfg, ns, ccName, ccVersion, "query", txArgs, transient, false)
			if err != nil {
				return err
			}
			if res.Status < 200 || res.Status >= 400 {
				return fmt.Errorf("orchestrator returned error status %d: %s", res.Status, res.Message)
			}
			if len(res.Payload) > 0 {
				fmt.Fprintln(os.Stdout, res.Payload)
			}
			return nil
		},
	}
	return cmd
}

func newInvokeCmd() *cobra.Command {
	var isInit bool
	cmd := &cobra.Command{
		Use:   `invoke '{"function":"...","Args":[]}'`,
		Short: "Invoke through the orchestrator and wait for finality",
		Long: `Invoke through the orchestrator. The orchestrator calls the embedded
helper execution path, submits the Fabric-X transaction, waits for Notification
Service finality, and returns the final status.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, _, txArgs, transient, err := prepare(cmd, args[0])
			if err != nil {
				return err
			}
			ns, err := namespaceFromFlag(cmd)
			if err != nil {
				return err
			}
			ccName, ccVersion, err := chaincodeIdentity(cmd)
			if err != nil {
				return err
			}
			res, err := callOrchestrator(cmd.Context(), cfg, ns, ccName, ccVersion, "invoke", txArgs, transient, isInit)
			if err != nil {
				return err
			}
			out, err := json.MarshalIndent(res, "", "  ")
			if err != nil {
				return err
			}
			fmt.Fprintln(os.Stdout, string(out))
			return nil
		},
	}
	cmd.Flags().BoolVar(&isInit, "is-init", false, "Dispatch to shim Init; initialization rules are owned by the application")
	return cmd
}

// prepare loads config and parses the transaction JSON — shared by query and invoke.
func prepare(cmd *cobra.Command, txJSON string) (Config, txInput, [][]byte, map[string][]byte, error) {
	path, _ := cmd.Flags().GetString("config")
	host, _ := cmd.Flags().GetString("host")
	cfg, err := client.LoadConfig(path, host)
	if err != nil {
		return Config{}, txInput{}, nil, nil, err
	}
	tx, txArgs, transient, err := client.ParseTxArgs(txJSON)
	if err != nil {
		return Config{}, txInput{}, nil, nil, err
	}
	return cfg, tx, txArgs, transient, nil
}

func callOrchestrator(ctx context.Context, cfg Config, namespace, ccName, ccVersion, operation string, txArgs [][]byte, transient map[string][]byte, isInit bool) (orchestrator.InvocationResponse, error) {

	if operation != orchestrator.GRPCOperationInvoke && operation != orchestrator.GRPCOperationQuery {
		return orchestrator.InvocationResponse{}, fmt.Errorf("unknown orchestrator operation %q", operation)
	}

	connection, err := client.Connect(cfg)
	if err != nil {
		return orchestrator.InvocationResponse{}, err
	}
	defer connection.Close() //nolint:errcheck

	prop, err := newSignedProposal(connection.Signer, cfg.ChannelID, ccName, ccVersion, txArgs, transient, isInit)
	if err != nil {
		return orchestrator.InvocationResponse{}, fmt.Errorf("create signed proposal: %w", err)
	}

	ctx = metadata.AppendToOutgoingContext(
		ctx,
		orchestrator.GRPCOperationMetadata, operation,
		orchestrator.GRPCNamespaceMetadata, namespace,
	)
	resp, err := peer.NewEndorserClient(connection.Peer.Connection()).ProcessProposal(ctx, prop)
	if err != nil {
		return orchestrator.InvocationResponse{}, fmt.Errorf("orchestrator grpc call failed: %w", err)
	}
	if resp == nil || resp.Response == nil {
		return orchestrator.InvocationResponse{}, fmt.Errorf("orchestrator returned no response")
	}

	var out orchestrator.InvocationResponse
	if err := json.Unmarshal(resp.Response.Payload, &out); err != nil {
		return orchestrator.InvocationResponse{}, fmt.Errorf("decode orchestrator grpc response: %w", err)
	}
	return out, nil
}

func newSignedProposal(
	signer interface {
		Sign([]byte) ([]byte, error)
		Serialize() ([]byte, error)
	},
	channel,
	namespace,
	nsVersion string,
	args [][]byte,
	transient map[string][]byte,
	isInit bool,
) (*peer.SignedProposal, error) {
	creator, err := signer.Serialize()
	if err != nil {
		return nil, err
	}

	nonce, err := newNonce()
	if err != nil {
		return nil, err
	}

	proposal, _, err := protoutil.CreateChaincodeProposalWithTxIDNonceAndTransient(
		protoutil.ComputeTxID(nonce, creator),
		common.HeaderType_ENDORSER_TRANSACTION,
		channel,
		&peer.ChaincodeInvocationSpec{
			ChaincodeSpec: &peer.ChaincodeSpec{
				Type: peer.ChaincodeSpec_CAR,
				ChaincodeId: &peer.ChaincodeID{
					Name:    namespace,
					Version: nsVersion,
				},
				Input: &peer.ChaincodeInput{
					Args:   args,
					IsInit: isInit,
				},
			},
		},
		nonce,
		creator,
		transient,
	)
	if err != nil {
		return nil, err
	}
	return protoutil.GetSignedProposal(proposal, signer)
}

func newNonce() ([]byte, error) {
	nonce := make([]byte, 24)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return nonce, nil
}

func namespaceFromFlag(cmd *cobra.Command) (string, error) {
	if ns, _ := cmd.Flags().GetString("namespace"); ns != "" {
		return ns, nil
	}
	return "", fmt.Errorf("namespace is required")
}

func chaincodeIdentity(cmd *cobra.Command) (string, string, error) {
	name, _ := cmd.Flags().GetString("name")
	if name == "" {
		return "", "", fmt.Errorf("name is required")
	}
	version, _ := cmd.Flags().GetString("version")
	return name, version, nil
}
