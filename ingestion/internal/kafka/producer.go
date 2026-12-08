// Package kafka wraps every direct interaction with the Kafka/Redpanda
// producer client. Same pattern as plaidclient and storage: nothing outside
// this package imports segmentio/kafka-go directly.
package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strconv"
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
			// kafka-go's default BatchTimeout is 1 second: a write that
			// doesn't fill a batch waits that long before it's sent. When
			// the sync published one event at a time, a few hundred
			// transactions took several minutes. The outbox relay now sends
			// up to 100 at once, but a small batch (one new transaction)
			// would still wait the full second without this.
			BatchTimeout: 10 * time.Millisecond,
			// Wait until the broker has written the message before Publish
			// returns. kafka-go's default is RequireNone (fire-and-forget):
			// WriteMessages "succeeds" without knowing whether the broker
			// kept anything. The outbox relay marks rows published as soon
			// as this returns nil, so nil has to mean "Kafka has it".
			RequiredAcks: kafkago.RequireAll,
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

// Record is one already-encoded Kafka message: the outbox stores events
// encoded, so the relay publishes them as bytes.
type Record struct {
	Key   []byte
	Value []byte
}

// PublishRecords sends records in one call, in the order given. Records with
// the same key go to the same partition and keep that order. It returns nil
// only once the broker has acknowledged every record; on an error some
// records may already have been written, so callers must be fine with
// sending them again (at-least-once).
func (p *Producer) PublishRecords(ctx context.Context, records []Record) error {
	if len(records) == 0 {
		return nil
	}
	msgs := make([]kafkago.Message, len(records))
	for i, r := range records {
		msgs[i] = kafkago.Message{Key: r.Key, Value: r.Value}
	}
	return p.writer.WriteMessages(ctx, msgs...)
}

// TopicPartitions is how many partitions the event topic is created with.
// More than one, so per-account ordering via the Hash balancer actually
// matters and can be tested; small, because this is a single-broker setup.
const TopicPartitions = 3

// EnsureTopic creates topic with the given number of partitions if it
// doesn't exist yet, so a fresh environment never depends on someone running
// `rpk topic create` by hand. If the topic already exists it's left alone,
// even if its partition count differs: changing partitions moves keys to
// different partitions, which is a deliberate operation, not a startup one.
// Topics are created through the cluster's controller broker.
func EnsureTopic(brokerAddr, topic string, partitions int) error {
	conn, err := kafkago.Dial("tcp", brokerAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	ctrl, err := kafkago.Dial("tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return err
	}
	defer ctrl.Close()

	err = ctrl.CreateTopics(kafkago.TopicConfig{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: 1,
	})
	if err != nil && !errors.Is(err, kafkago.TopicAlreadyExists) {
		return err
	}
	return nil
}

// Close releases the writer's underlying connections. Should be called once,
// on program shutdown — mirrors how the DB pool is closed in main().
func (p *Producer) Close() error {
	return p.writer.Close()
}
