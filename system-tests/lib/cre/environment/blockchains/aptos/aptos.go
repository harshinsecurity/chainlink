package aptos

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	aptoslib "github.com/aptos-labs/aptos-go-sdk"
	pkgerrors "github.com/pkg/errors"
	"github.com/rs/zerolog"

	chainselectors "github.com/smartcontractkit/chain-selectors"

	cldf_chain "github.com/smartcontractkit/chainlink-deployments-framework/chain"
	cldf_aptos "github.com/smartcontractkit/chainlink-deployments-framework/chain/aptos"
	"github.com/smartcontractkit/chainlink-testing-framework/framework/components/blockchain"
	"github.com/smartcontractkit/chainlink/system-tests/lib/cre/environment/blockchains"
	"github.com/smartcontractkit/chainlink/system-tests/lib/infra"
)

type Deployer struct {
	provider   infra.Provider
	testLogger zerolog.Logger
}

func NewDeployer(testLogger zerolog.Logger, provider *infra.Provider) *Deployer {
	return &Deployer{
		provider:   *provider,
		testLogger: testLogger,
	}
}

type Blockchain struct {
	testLogger    zerolog.Logger
	chainSelector uint64
	chainID       uint64
	ctfOutput     *blockchain.Output
}

func (a *Blockchain) ChainSelector() uint64 {
	return a.chainSelector
}

func (a *Blockchain) ChainID() uint64 {
	return a.chainID
}

func (a *Blockchain) CtfOutput() *blockchain.Output {
	return a.ctfOutput
}

func (a *Blockchain) IsFamily(chainFamily string) bool {
	return strings.EqualFold(a.ctfOutput.Family, chainFamily)
}

func (a *Blockchain) ChainFamily() string {
	return a.ctfOutput.Family
}

func (a *Blockchain) Fund(ctx context.Context, address string, amount uint64) error {
	// Aptos funding is not implemented for CRE environment; nodes use faucet or pre-funded accounts
	a.testLogger.Info().Msgf("Aptos Fund: no-op for address %s (amount %d)", address, amount)
	return nil
}

// ToCldfChain returns the chainlink-deployments-framework aptos.Chain for this blockchain
// so that BlockChains.AptosChains() and saved state work like EVM/Solana.
func (a *Blockchain) ToCldfChain() (cldf_chain.BlockChain, error) {
	if a.ctfOutput == nil || len(a.ctfOutput.Nodes) == 0 {
		return nil, fmt.Errorf("no nodes found for Aptos chain %s-%d", a.ChainFamily(), a.chainID)
	}
	url := a.ctfOutput.Nodes[0].ExternalHTTPUrl
	if url == "" {
		return nil, fmt.Errorf("Aptos node has no ExternalHTTPUrl for chain %d", a.chainID)
	}
	// Aptos chain IDs are small (e.g. 1=mainnet, 2=testnet, 4=local devnet).
	client, err := aptoslib.NewNodeClient(url, uint8(a.chainID))
	if err != nil {
		return nil, pkgerrors.Wrapf(err, "create Aptos RPC client for chain %d", a.chainID)
	}
	return cldf_aptos.Chain{
		Selector:       a.chainSelector,
		Client:         client,
		DeployerSigner: nil, // CRE read-only use; deployer not required for View calls
		URL:            url,
		Confirm: func(txHash string, opts ...any) error {
			tx, err := client.WaitForTransaction(txHash, opts...)
			if err != nil {
				return err
			}
			if !tx.Success {
				return fmt.Errorf("transaction failed: %s", tx.VmStatus)
			}
			return nil
		},
	}, nil
}

func (a *Deployer) Deploy(ctx context.Context, input *blockchain.Input) (blockchains.Blockchain, error) {
	var bcOut *blockchain.Output
	var err error

	switch {
	case a.provider.IsKubernetes():
		if err = blockchains.ValidateKubernetesBlockchainOutput(input); err != nil {
			return nil, err
		}
		a.testLogger.Info().Msgf("Using configured Kubernetes blockchain URLs for %s (chain_id: %s)", input.Type, input.ChainID)
		bcOut = input.Out
	case input.Out != nil:
		bcOut = input.Out
	default:
		bcOut, err = blockchain.NewWithContext(ctx, input)
		if err != nil {
			return nil, pkgerrors.Wrapf(err, "failed to deploy blockchain %s chainID: %s", input.Type, input.ChainID)
		}
	}

	// Framework Aptos output may have empty ChainID; use config input.ChainID (e.g. "4" for local devnet)
	chainIDStr := bcOut.ChainID
	if chainIDStr == "" {
		chainIDStr = input.ChainID
	}
	if chainIDStr == "" {
		return nil, pkgerrors.New("aptos chain id is empty (set chain_id in [[blockchains]] in TOML)")
	}
	chainID, err := strconv.ParseUint(chainIDStr, 10, 64)
	if err != nil {
		return nil, pkgerrors.Wrapf(err, "failed to parse chain id %s", chainIDStr)
	}

	selector, err := aptosChainSelector(chainIDStr, chainID)
	if err != nil {
		return nil, err
	}

	// Ensure ctfOutput has ChainID set for downstream (e.g. findAptosChains)
	bcOut.ChainID = chainIDStr

	return &Blockchain{
		testLogger:    a.testLogger,
		chainSelector: selector,
		chainID:       chainID,
		ctfOutput:     bcOut,
	}, nil
}

// aptosChainSelector returns the chain selector for the given Aptos chain ID.
// Uses chain-selectors when available; falls back to known Aptos localnet selector for chain_id 4.
func aptosChainSelector(chainIDStr string, chainID uint64) (uint64, error) {
	chainDetails, err := chainselectors.GetChainDetailsByChainIDAndFamily(chainIDStr, chainselectors.FamilyAptos)
	if err == nil {
		return chainDetails.ChainSelector, nil
	}
	// Fallback: Aptos local devnet (aptos node run-local-testnet) uses chain_id 4 and this selector
	if chainID == 4 {
		const aptosLocalnetSelector = 4457093679053095497
		return aptosLocalnetSelector, nil
	}
	return 0, pkgerrors.Wrapf(err, "failed to get chain selector for Aptos chain id %s", chainIDStr)
}
