//go:build wasip1

package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/smartcontractkit/cre-sdk-go/capabilities/blockchain/aptos"
	"github.com/smartcontractkit/cre-sdk-go/capabilities/scheduler/cron"
	sdk "github.com/smartcontractkit/cre-sdk-go/cre"
	"github.com/smartcontractkit/cre-sdk-go/cre/wasm"

	"github.com/smartcontractkit/chainlink/system-tests/tests/smoke/cre/aptos/aptosreadbenchmark/config"
)

type feedEntry struct {
	FeedID string `json:"feed_id"`
	Feed   struct {
		Benchmark string `json:"benchmark"`
	} `json:"feed"`
}

func main() {
	wasm.NewRunner(func(b []byte) (config.Config, error) {
		cfg := config.Config{}
		if err := yaml.Unmarshal(b, &cfg); err != nil {
			return config.Config{}, fmt.Errorf("unmarshal config: %w", err)
		}
		return cfg, nil
	}).Run(RunReadBenchmarkWorkflow)
}

func RunReadBenchmarkWorkflow(cfg config.Config, logger *slog.Logger, secretsProvider sdk.SecretsProvider) (sdk.Workflow[config.Config], error) {
	return sdk.Workflow[config.Config]{
		sdk.Handler(
			cron.Trigger(&cron.Config{Schedule: "*/30 * * * * *"}),
			onAptosReadBenchmarkTrigger,
		),
	}, nil
}

func onAptosReadBenchmarkTrigger(cfg config.Config, runtime sdk.Runtime, payload *cron.Payload) (_ any, err error) {
	runtime.Logger().Info("onAptosReadBenchmarkTrigger called", "workflow", cfg.WorkflowName)

	receiver := strings.ToLower(strings.TrimSpace(cfg.ReceiverHex))
	if receiver == "" {
		return nil, fmt.Errorf("receiver hex is empty")
	}
	if !strings.HasPrefix(receiver, "0x") {
		receiver = "0x" + receiver
	}
	viewFunction := fmt.Sprintf("%s::registry::get_feeds", receiver)

	client := aptos.Client{ChainSelector: cfg.ChainSelector}
	reply, err := client.View(runtime, &aptos.ViewRequest{
		Function:  viewFunction,
		Arguments: nil,
	}).Await()
	if err != nil {
		return nil, fmt.Errorf("Aptos View(%s): %w", viewFunction, err)
	}
	if reply == nil || len(reply.Data) == 0 {
		return nil, fmt.Errorf("empty view reply for %s", viewFunction)
	}

	benchmark, found, parseErr := parseBenchmark(reply.Data, cfg.FeedIDHex)
	if parseErr != nil {
		return nil, fmt.Errorf("parse benchmark view reply: %w", parseErr)
	}
	if !found {
		return nil, fmt.Errorf("feed %s not found in get_feeds reply", cfg.FeedIDHex)
	}
	if benchmark != cfg.ExpectedBenchmark {
		return nil, fmt.Errorf("benchmark mismatch: got=%d want=%d", benchmark, cfg.ExpectedBenchmark)
	}

	runtime.Logger().Info(
		"Aptos write/read consensus succeeded",
		"workflow", cfg.WorkflowName,
		"benchmark", benchmark,
		"feedID", normalizeHex(cfg.FeedIDHex),
	)
	return nil, nil
}

func parseBenchmark(data []byte, feedIDHex string) (uint64, bool, error) {
	normalizedFeedID := normalizeHex(feedIDHex)
	if normalizedFeedID == "" {
		return 0, false, fmt.Errorf("empty feed id")
	}

	// Aptos view replies are encoded as an array of return values. For get_feeds (single return),
	// this is usually [<vector<FeedConfig>>], i.e. [][]feedEntry in JSON.
	var wrapped [][]feedEntry
	if err := json.Unmarshal(data, &wrapped); err == nil && len(wrapped) > 0 {
		for _, entry := range wrapped[0] {
			if normalizeHex(entry.FeedID) != normalizedFeedID {
				continue
			}
			v, convErr := strconv.ParseUint(strings.TrimSpace(entry.Feed.Benchmark), 10, 64)
			if convErr != nil {
				return 0, false, fmt.Errorf("parse benchmark %q: %w", entry.Feed.Benchmark, convErr)
			}
			return v, true, nil
		}
		return 0, false, nil
	}

	// Fallback for non-wrapped JSON shape.
	var direct []feedEntry
	if err := json.Unmarshal(data, &direct); err != nil {
		return 0, false, fmt.Errorf("decode get_feeds payload: %w", err)
	}
	for _, entry := range direct {
		if normalizeHex(entry.FeedID) != normalizedFeedID {
			continue
		}
		v, convErr := strconv.ParseUint(strings.TrimSpace(entry.Feed.Benchmark), 10, 64)
		if convErr != nil {
			return 0, false, fmt.Errorf("parse benchmark %q: %w", entry.Feed.Benchmark, convErr)
		}
		return v, true, nil
	}
	return 0, false, nil
}

func normalizeHex(in string) string {
	s := strings.TrimSpace(strings.ToLower(in))
	s = strings.TrimPrefix(s, "0x")
	s = strings.TrimLeft(s, "0")
	if s == "" {
		return "0x0"
	}
	return "0x" + s
}

