// Package kafka wraps every direct interaction with the Kafka/Redpanda
// producer client. Same pattern as plaidclient and storage: nothing outside
// this package imports segmentio/kafka-go directly.
package kafka

import (
	"context"
	"encoding/json"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"ledgersignal/ingestion/internal/events"
)

// Producer publishes NormalizedTransactionEvents to one Kafka topic.
type Producer struct {
	writer *kafkago.Writer
}

// NewProducer builds a Producer connected to the given broker address(es)
// (e.g. "localhost:19092" — Redpanda's external listener), publishing to the
// given topic. The Hash balancer means messages with the same Key always land
// on the same partition — that's what "partitioned by account_id" actually
// requires: without an explicit balancer, kafka-go defaults to round-robin,
// which would scatter one account's events across every partition instead of
// keeping them ordered together.
func NewProducer(brokerAddr, topic string) *Producer {
	return &Producer{
		writer: &kafkago.Writer{
			Addr:     kafkago.TCP(brokerAddr),
			Topic:    topic,
			Balancer: &kafkago.Hash{},
			// kafka-go's default BatchTimeout is 1 second — fine when many
			// messages arrive concurrently and share a batch, but Publish is
			// called once per transaction from a sequential loop
			// (SyncItemTransactions), so every single call would otherwise
			// block for up to a full second waiting for its own solo batch
			// to flush. Syncing a Sandbox item with a few hundred
			// transactions turned "a few seconds" into several minutes
			// before this was set.
			BatchTimeout: 10 * time.Millisecond,
		},
	}
}

// Publish sends one event to the topic, using AccountID as the partition key.
func (p *Producer) Publish(ctx context.Context, event events.NormalizedTransactionEvent) error {
	value, err := json.Marshal(event)
	if err != nil {
		return err
	}

	return p.writer.WriteMessages(ctx, kafkago.Message{
		// Key determines the partition (via the Hash balancer above) — every
		// event for this account_id will always be routed to the same
		// partition, giving per-account ordering.
		Key:   []byte(event.AccountID),
		Value: value,
	})
}

// Close releases the writer's underlying connections. Should be called once,
// on program shutdown — mirrors how the DB pool is closed in main().
func (p *Producer) Close() error {
	return p.writer.Close()
}
