// Package kafka publishes to Kafka (Redpanda) and creates the event topic.
package kafka

import (
	"context"
	"errors"
	"net"
	"strconv"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// Producer publishes the outbox's events to one Kafka topic.
type Producer struct {
	writer *kafkago.Writer
}

// NewProducer builds a Producer for one topic. The Hash balancer sends messages
// with the same key to the same partition, which keeps one account's events in
// order; kafka-go's default is round-robin, which would scatter them.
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
			// Wait until the broker has written the messages before
			// PublishRecords returns. kafka-go's default is RequireNone (fire-and-forget):
			// WriteMessages "succeeds" without knowing whether the broker
			// kept anything. The outbox relay marks rows published as soon
			// as this returns nil, so nil has to mean "Kafka has it".
			RequiredAcks: kafkago.RequireAll,
		},
	}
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

// Close releases the producer's connections.
func (p *Producer) Close() error {
	return p.writer.Close()
}
