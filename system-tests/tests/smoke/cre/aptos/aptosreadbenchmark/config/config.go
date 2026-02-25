package config

// Config for Aptos benchmark-read consensus workflow.
// Reads <receiver>::registry::get_feeds and asserts expected benchmark for feed_id.
type Config struct {
	ChainSelector     uint64
	WorkflowName      string
	ReceiverHex       string
	FeedIDHex         string
	ExpectedBenchmark uint64
}

