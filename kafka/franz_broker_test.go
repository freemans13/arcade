package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/arcade/config"
)

// Compile-time guarantees that the franz types satisfy the neutral interfaces
// the rest of arcade depends on.
var (
	_ Broker = (*franzBroker)(nil)
	_ Claim  = (*franzClaim)(nil)
)

// TestFranzClaimMarkWatermark exercises the per-partition commit watermark in
// isolation (no broker needed). MarkMessage must record offset+1 ("next offset
// to read"), be monotonic, and tolerate out-of-order marks.
func TestFranzClaimMarkWatermark(t *testing.T) {
	c := &franzClaim{topic: "t", partition: 0}

	if _, ok := c.committable(); ok {
		t.Fatalf("fresh claim should have nothing committable")
	}

	// Mark offset 0 → next-to-commit is 1.
	c.MarkMessage(&Message{Topic: "t", Partition: 0, Offset: 0})
	if off, ok := c.committable(); !ok || off != 1 {
		t.Fatalf("after marking offset 0, committable = (%d,%v), want (1,true)", off, ok)
	}

	// Marking forward advances the watermark.
	c.MarkMessage(&Message{Offset: 5})
	if off, ok := c.committable(); !ok || off != 6 {
		t.Fatalf("after marking offset 5, committable = (%d,%v), want (6,true)", off, ok)
	}

	// An out-of-order (lower) mark must NOT regress the watermark.
	c.MarkMessage(&Message{Offset: 2})
	if off, ok := c.committable(); !ok || off != 6 {
		t.Fatalf("after a stale lower mark, committable = (%d,%v), want (6,true)", off, ok)
	}

	// A nil message is ignored.
	c.MarkMessage(nil)
	if off, ok := c.committable(); !ok || off != 6 {
		t.Fatalf("nil mark changed the watermark: (%d,%v)", off, ok)
	}
}

// TestFranzClaimCommittedGating verifies committable() reports nothing until the
// watermark advances past the last committed offset — so the ticker never
// re-commits the same offset and never regresses it.
func TestFranzClaimCommittedGating(t *testing.T) {
	c := &franzClaim{topic: "t", partition: 3}
	c.MarkMessage(&Message{Offset: 9}) // next-to-commit = 10

	off, ok := c.committable()
	if !ok || off != 10 {
		t.Fatalf("committable = (%d,%v), want (10,true)", off, ok)
	}
	c.noteCommitted(off)

	if _, ok := c.committable(); ok {
		t.Fatalf("nothing new marked since commit, committable should be false")
	}

	// New work advances it again.
	c.MarkMessage(&Message{Offset: 11})
	if off, ok := c.committable(); !ok || off != 12 {
		t.Fatalf("after new mark, committable = (%d,%v), want (12,true)", off, ok)
	}
}

// TestFranzClaimNoSkipPastUnfinished simulates the propagation dispatcher
// contract: it only ever marks offsets STRICTLY BELOW its lowest-unfinished
// offset. Even when later offsets complete first, the committed watermark must
// never advance past the earliest unfinished offset, so a crash replays from
// exactly there. This is the core correctness property the Sarama→franz switch
// must preserve.
func TestFranzClaimNoSkipPastUnfinished(t *testing.T) {
	c := &franzClaim{topic: "prop", partition: 0}

	// Offsets 0,1,2,3,4 are in flight. Offsets 0 and 1 finish; offset 2 is the
	// lowest still-unfinished. The dispatcher therefore marks only 0 and 1
	// (everything below the lowest-unfinished watermark of 2).
	c.MarkMessage(&Message{Offset: 0})
	c.MarkMessage(&Message{Offset: 1})

	off, ok := c.committable()
	if !ok || off != 2 {
		t.Fatalf("committable = (%d,%v), want (2,true) — must resume at the first unfinished offset", off, ok)
	}

	// Offset 4 finishes out of order, but 2 and 3 are still unfinished, so the
	// dispatcher must NOT mark 4. The committed watermark stays at 2.
	if off, _ := c.committable(); off != 2 {
		t.Fatalf("watermark advanced past unfinished offset 2: got %d", off)
	}

	// Now offset 2 finishes; 3 is the new lowest-unfinished, so mark 2 only.
	c.MarkMessage(&Message{Offset: 2})
	if off, _ := c.committable(); off != 3 {
		t.Fatalf("after offset 2 finished, committable = %d, want 3", off)
	}
}

// TestToMessageHeadersRoundTrip checks the franz record → neutral Message
// conversion preserves every field arcade reads, including headers.
func TestToMessageHeadersRoundTrip(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	rec := &kgo.Record{
		Topic:     "topic-a",
		Key:       []byte("k1"),
		Value:     []byte("payload"),
		Partition: 7,
		Offset:    42,
		Timestamp: ts,
		Headers: []kgo.RecordHeader{
			{Key: "h1", Value: []byte("v1")},
			{Key: "h2", Value: []byte("v2")},
		},
	}
	m := toMessage(rec)
	if m.Topic != "topic-a" || string(m.Key) != "k1" || string(m.Value) != "payload" {
		t.Fatalf("scalar fields not preserved: %+v", m)
	}
	if m.Partition != 7 || m.Offset != 42 || !m.Timestamp.Equal(ts) {
		t.Fatalf("metadata not preserved: %+v", m)
	}
	if len(m.Headers) != 2 || string(m.Headers["h1"]) != "v1" || string(m.Headers["h2"]) != "v2" {
		t.Fatalf("headers not preserved: %+v", m.Headers)
	}
}

// TestToMessageEmptyHeaders verifies headers is a non-nil (empty) map even when
// the record has none — matching the old Sarama pump so consumers can range
// over it safely.
func TestToMessageEmptyHeaders(t *testing.T) {
	m := toMessage(&kgo.Record{Topic: "t"})
	if m.Headers == nil {
		t.Fatalf("Headers should be a non-nil empty map")
	}
	if len(m.Headers) != 0 {
		t.Fatalf("Headers should be empty, got %v", m.Headers)
	}
}

// TestNewFranzBrokerConstructAndClose confirms the broker constructs its two
// producer clients without a live broker (franz dials lazily) and closes
// cleanly. No network is required.
func TestNewFranzBrokerConstructAndClose(t *testing.T) {
	b, err := NewFranzBroker([]string{"localhost:9092"}, "test-group")
	if err != nil {
		t.Fatalf("NewFranzBroker: %v", err)
	}
	if b == nil {
		t.Fatalf("NewFranzBroker returned nil broker")
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestFranzDeliverPausesInsteadOfBlocking is the regression guard for the
// per-partition independence property: a partition whose claim channel is full
// must NOT block the poll goroutine (which would head-of-line-block delivery to
// sibling partitions, the way the naive franz port did). deliver must return
// promptly, stash the overflow in order, and pause the partition; drainPending
// must then re-deliver in order and resume once the backlog clears.
func TestFranzDeliverPausesInsteadOfBlocking(t *testing.T) {
	// A consumer client is needed for Pause/ResumeFetchPartitions (a local,
	// no-network operation). It never polls, so no broker is required.
	cl, err := kgo.NewClient(
		kgo.SeedBrokers("localhost:9092"),
		kgo.ConsumerGroup("test-group"),
		kgo.ConsumeTopics("t"),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cl.Close()

	claim := &franzClaim{
		topic:     "t",
		partition: 0,
		out:       make(chan *Message, 2), // tiny buffer to force overflow
		ctx:       context.Background(),
		done:      make(chan struct{}),
	}
	s := &franzSubscription{
		logger: zap.NewNop(),
		claims: map[topicPartition]*franzClaim{{topic: "t", partition: 0}: claim},
	}

	recs := []*kgo.Record{
		{Topic: "t", Partition: 0, Offset: 0, Value: []byte("0")},
		{Topic: "t", Partition: 0, Offset: 1, Value: []byte("1")},
		{Topic: "t", Partition: 0, Offset: 2, Value: []byte("2")},
		{Topic: "t", Partition: 0, Offset: 3, Value: []byte("3")},
	}

	// deliver must not block even though only 2 of 4 records fit.
	delivered := make(chan struct{})
	go func() {
		s.deliver(cl, claim, recs)
		close(delivered)
	}()
	select {
	case <-delivered:
	case <-time.After(2 * time.Second):
		t.Fatal("deliver blocked on a full partition channel — head-of-line blocking is NOT fixed")
	}

	if !claim.paused {
		t.Fatal("partition should be paused when its buffer fills")
	}
	if len(claim.pending) != 2 {
		t.Fatalf("pending = %d, want 2 (the overflow)", len(claim.pending))
	}

	// First two records are buffered, in order.
	if v := string((<-claim.out).Value); v != "0" {
		t.Fatalf("first buffered record = %q, want 0", v)
	}
	if v := string((<-claim.out).Value); v != "1" {
		t.Fatalf("second buffered record = %q, want 1", v)
	}

	// With the channel drained, drainPending delivers the stash and resumes.
	s.drainPending(cl)
	if claim.paused {
		t.Fatal("partition should resume once its backlog drains")
	}
	if len(claim.pending) != 0 {
		t.Fatalf("pending should be empty after drain, got %d", len(claim.pending))
	}
	if v := string((<-claim.out).Value); v != "2" {
		t.Fatalf("third record = %q, want 2 (order preserved across pause)", v)
	}
	if v := string((<-claim.out).Value); v != "3" {
		t.Fatalf("fourth record = %q, want 3 (order preserved across pause)", v)
	}
}

// TestNewBrokerFactoryRouting verifies the backend dispatch, including the
// "sarama" legacy alias now routing to the franz backend and the broker-list
// requirement.
func TestNewBrokerFactoryRouting(t *testing.T) {
	t.Run("franz requires brokers", func(t *testing.T) {
		if _, err := NewBroker(config.Kafka{Backend: "franz"}); err == nil {
			t.Fatalf("expected error when brokers empty")
		}
	})
	t.Run("sarama alias requires brokers", func(t *testing.T) {
		if _, err := NewBroker(config.Kafka{Backend: "sarama"}); err == nil {
			t.Fatalf("expected error when brokers empty")
		}
	})
	t.Run("memory backend works without brokers", func(t *testing.T) {
		b, err := NewBroker(config.Kafka{Backend: "memory", BufferSize: 16})
		if err != nil {
			t.Fatalf("memory backend: %v", err)
		}
		_ = b.Close()
	})
	t.Run("unknown backend errors", func(t *testing.T) {
		if _, err := NewBroker(config.Kafka{Backend: "rabbitmq"}); err == nil {
			t.Fatalf("expected error for unknown backend")
		}
	})
	t.Run("franz and sarama construct the same backend", func(t *testing.T) {
		for _, backend := range []string{"franz", "sarama", ""} {
			b, err := NewBroker(config.Kafka{Backend: backend, Brokers: []string{"localhost:9092"}, ConsumerGroup: "g"})
			if err != nil {
				t.Fatalf("backend %q: %v", backend, err)
			}
			if _, ok := b.(*franzBroker); !ok {
				t.Fatalf("backend %q produced %T, want *franzBroker", backend, b)
			}
			_ = b.Close()
		}
	})
}
