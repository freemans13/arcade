package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/arcade/metrics"
)

// franzBroker is the production Broker backed by twmb/franz-go. It replaces the
// earlier IBM Sarama backend; the Broker/Subscription/Claim contracts are
// unchanged so no service code is affected.
//
// It owns two producer clients with different durability levels, mirroring the
// old Sarama sync/async split (franz fixes RequiredAcks per client, so one
// client cannot serve both):
//   - syncCl:  RequiredAcks=AllISRAcks (== Sarama WaitForAll), idempotent.
//     Backs Send / SendBatch. Also reused (via kadm) for PartitionCount.
//   - asyncCl: RequiredAcks=LeaderAck (== Sarama WaitForLocal), idempotency
//     DISABLED (idempotent writes require acks=all). Backs SendAsync.
//
// Unlike Sarama there are no Successes/Errors channels to drain — franz reports
// async outcomes through a per-record callback — so the old drainer goroutines
// are gone. Close() Flushes both clients before closing them, which is the
// franz analogue of waiting for in-flight async messages to settle.
type franzBroker struct {
	syncCl        *kgo.Client
	asyncCl       *kgo.Client
	brokers       []string
	consumerGroup string
	logger        *zap.Logger
}

// asyncMaxBufferedRecords keeps SendAsync effectively non-blocking. franz's
// Produce blocks once MaxBufferedRecords buffered records are outstanding;
// Sarama's async Input() channel had its own large internal buffering, so we
// size generously to preserve fire-and-forget behaviour under bursts.
const asyncMaxBufferedRecords = 100_000

// producerRecordRetries matches the old Sarama Producer.Retry.Max=5. franz's
// default is effectively unbounded retries, which would mask a wedged broker;
// pin it to the historical value.
const producerRecordRetries = 5

// NewFranzBroker constructs a franz-go-backed Broker with defaults matching the
// historical Sarama broker (WaitForAll sync, WaitForLocal async, 5 retries,
// round-robin group balancing, earliest offset reset). Async produce errors are
// logged via a nop logger; callers wanting real logging should use
// NewFranzBrokerWithLogger.
func NewFranzBroker(brokers []string, consumerGroup string) (Broker, error) {
	return NewFranzBrokerWithLogger(brokers, consumerGroup, nil)
}

// NewFranzBrokerWithLogger is like NewFranzBroker but injects a zap logger used
// for async-produce error reporting and consumer diagnostics. A nil logger
// falls back to zap.NewNop() so construction is always safe.
func NewFranzBrokerWithLogger(brokers []string, consumerGroup string, logger *zap.Logger) (Broker, error) {
	if logger == nil {
		logger = zap.NewNop()
	}

	syncCl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()), // == Sarama WaitForAll; idempotency stays ON (stronger than before, kept).
		kgo.RecordRetries(producerRecordRetries),
	)
	if err != nil {
		return nil, fmt.Errorf("creating sync producer client: %w", err)
	}

	asyncCl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.LeaderAck()),  // == Sarama WaitForLocal
		kgo.DisableIdempotentWrite(),       // REQUIRED: idempotent writes are invalid with acks != all
		kgo.RecordRetries(producerRecordRetries),
		kgo.MaxBufferedRecords(asyncMaxBufferedRecords),
	)
	if err != nil {
		syncCl.Close()
		return nil, fmt.Errorf("creating async producer client: %w", err)
	}

	return &franzBroker{
		syncCl:        syncCl,
		asyncCl:       asyncCl,
		brokers:       brokers,
		consumerGroup: consumerGroup,
		logger:        logger,
	}, nil
}

func (b *franzBroker) Send(ctx context.Context, topic, key string, value []byte) error {
	rec := &kgo.Record{Topic: topic, Value: value}
	if key != "" {
		rec.Key = []byte(key)
	}
	if err := b.syncCl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("sending message to %s: %w", topic, err)
	}
	return nil
}

func (b *franzBroker) SendAsync(ctx context.Context, topic, key string, value []byte) error {
	rec := &kgo.Record{Topic: topic, Value: value}
	if key != "" {
		rec.Key = []byte(key)
	}
	// Fire-and-forget. We use TryProduce (not Produce) so SendAsync never blocks
	// the caller: when the async buffer is full (slow/dead broker under sustained
	// load) franz fires the promise immediately with ErrMaxBuffered instead of
	// parking the calling goroutine. That preserves the non-blocking contract the
	// old Sarama async Input() path had; the dropped record is still counted and
	// logged via the shared callback below. On success/failure franz delivers the
	// outcome on the callback, where we count + log exactly as the old
	// async-error drainer did.
	b.asyncCl.TryProduce(ctx, rec, func(_ *kgo.Record, err error) {
		if err != nil {
			metrics.KafkaProduceErrors.WithLabelValues(topic).Inc()
			b.logger.Error("async kafka produce failed", zap.String("topic", topic), zap.Error(err))
		}
	})
	return nil
}

func (b *franzBroker) SendBatch(ctx context.Context, topic string, msgs []KeyValue) error {
	if len(msgs) == 0 {
		return nil
	}
	recs := make([]*kgo.Record, 0, len(msgs))
	for _, m := range msgs {
		data, err := marshalValue(m.Value)
		if err != nil {
			return fmt.Errorf("marshaling batch message: %w", err)
		}
		rec := &kgo.Record{Topic: topic, Value: data}
		if m.Key != "" {
			rec.Key = []byte(m.Key)
		}
		recs = append(recs, rec)
	}
	// ProduceSync over the whole slice; FirstErr() preserves the all-or-error
	// contract the old Sarama SendMessages gave.
	if err := b.syncCl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		return fmt.Errorf("sending batch to %s: %w", topic, err)
	}
	return nil
}

func (b *franzBroker) PartitionCount(topic string) (int, error) {
	// Reuse the sync producer client for metadata — do NOT Close the kadm client,
	// that would close the shared underlying *kgo.Client.
	adm := kadm.NewClient(b.syncCl)
	td, err := adm.ListTopics(context.Background(), topic)
	if err != nil {
		return 0, fmt.Errorf("listing topics: %w", err)
	}
	detail, ok := td[topic]
	if !ok {
		return 0, ErrTopicNotFound
	}
	if detail.Err != nil {
		if errors.Is(detail.Err, kerr.UnknownTopicOrPartition) {
			return 0, ErrTopicNotFound
		}
		return 0, fmt.Errorf("listing partitions for %s: %w", topic, detail.Err)
	}
	return len(detail.Partitions), nil
}

func (b *franzBroker) Subscribe(groupID string, topics []string) (Subscription, error) {
	return &franzSubscription{
		brokers:     b.brokers,
		groupID:     groupID,
		topics:      topics,
		logger:      b.logger,
		commitEvery: commitInterval,
		claims:      make(map[topicPartition]*franzClaim),
	}, nil
}

func (b *franzBroker) Close() error {
	// Flush drains buffered (esp. async) records before close, the franz
	// analogue of the old drainersWG.Wait() shutdown guarantee.
	ctx := context.Background()
	_ = b.syncCl.Flush(ctx)
	_ = b.asyncCl.Flush(ctx)
	b.syncCl.Close()
	b.asyncCl.Close()
	return nil
}

// commitInterval is how often the subscription flushes marked offsets to the
// broker. Matches Sarama's default auto-commit cadence (1s) — arcade marked
// offsets and let the library commit them on a timer, so we replicate that
// timer here on top of franz's DisableAutoCommit.
const commitInterval = time.Second

// claimDrainTimeout bounds how long a revoke/shutdown waits for a claim's
// handler goroutine to finish flushing before moving on. Generous because the
// flush may do store writes; logged if exceeded so a wedged handler is visible.
const claimDrainTimeout = 30 * time.Second

// fetchMaxWait bounds how long PollFetches blocks when every owned partition is
// idle or paused. Kept short so a partition paused for back-pressure is retried
// promptly once its handler drains; partitions with data return immediately and
// are unaffected.
const fetchMaxWait = 250 * time.Millisecond

type topicPartition struct {
	topic     string
	partition int32
}

// franzSubscription adapts a franz consumer-group client to the neutral
// Subscription interface. The client is created lazily in Consume (matching the
// old per-Consume Sarama group lifecycle). One franzClaim is maintained per
// assigned (topic, partition), each driving the service handler on its own
// goroutine — this recovers the per-partition parallelism Sarama's
// ConsumeClaim gave for free (teranode pitfall: a single EachRecord loop is
// serial across partitions).
type franzSubscription struct {
	brokers     []string
	groupID     string
	topics      []string
	logger      *zap.Logger
	commitEvery time.Duration
	handler     func(Claim) error

	client    *kgo.Client
	closeOnce sync.Once

	mu     sync.Mutex
	claims map[topicPartition]*franzClaim
}

func (s *franzSubscription) Consume(ctx context.Context, handler func(Claim) error) error {
	s.handler = handler

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(s.brokers...),
		kgo.ConsumerGroup(s.groupID),
		kgo.ConsumeTopics(s.topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), // == Sarama OffsetOldest
		kgo.Balancers(kgo.RoundRobinBalancer()),           // == Sarama round-robin; wire-compatible with un-migrated pods during a rolling deploy. NOT franz's cooperative-sticky default.
		kgo.DisableAutoCommit(),                           // we commit marked offsets explicitly (see MarkMessage + runCommitLoop)
		kgo.BlockRebalanceOnPoll(),                        // rebalance callbacks fire only between polls, never during record processing — gives a clean per-claim lifecycle and removes the revoke/commit concurrency teranode had to fix
		kgo.SessionTimeout(30*time.Second),
		kgo.HeartbeatInterval(3*time.Second),
		kgo.RebalanceTimeout(60*time.Second),
		// Bounds how long PollFetches blocks when all owned partitions are idle
		// or paused. Kept short so a partition paused for back-pressure (see
		// deliver/drainPending) is retried promptly once its handler catches up.
		kgo.FetchMaxWait(fetchMaxWait),
		kgo.OnPartitionsRevoked(s.onRevoked),
		kgo.OnPartitionsLost(s.onLost),
	)
	if err != nil {
		return fmt.Errorf("creating consumer group %s: %w", s.groupID, err)
	}
	s.mu.Lock()
	s.client = cl
	s.mu.Unlock()
	defer s.closeClient()

	// Background committer: snapshots every active claim's marked offset and
	// commits it on a ticker. franz auto-commit is disabled, so this (plus the
	// commit-on-revoke / commit-on-shutdown paths) is the only thing that
	// advances the committed position.
	commitCtx, stopCommit := context.WithCancel(context.Background())
	var commitWG sync.WaitGroup
	commitWG.Add(1)
	go func() {
		defer commitWG.Done()
		s.runCommitLoop(commitCtx, cl)
	}()

	stop := func() {
		stopCommit()
		commitWG.Wait()
		s.shutdown(cl)
	}

	for {
		// Flush any records that previously overflowed a partition's buffer and
		// resume partitions whose backlog has drained, BEFORE polling — so a
		// recovered partition starts fetching again this iteration.
		s.drainPending(cl)

		fetches := cl.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			// Graceful shutdown: matches the old Sarama ctx-cancel /
			// ErrClosedConsumerGroup → return nil behaviour.
			stop()
			return nil
		}

		var fatal bool
		fetches.EachError(func(t string, p int32, err error) {
			if errors.Is(err, context.Canceled) || errors.Is(err, kgo.ErrClientClosed) {
				fatal = true
				return
			}
			// Log and continue. franz handles leadership changes, metadata
			// refresh and reconnection natively — teranode built a recovery
			// watchdog here and then deleted it, so we deliberately do NOT.
			s.logger.Error("kafka fetch error",
				zap.String("topic", t), zap.Int32("partition", p), zap.Error(err))
		})
		if fatal {
			stop()
			return nil
		}

		fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
			claim := s.claimFor(ftp.Topic, ftp.Partition)
			s.deliver(cl, claim, ftp.Records)
		})

		// Let franz process any pending rebalance now that this batch is
		// buffered. Revoke/lost callbacks (if any) run inside the next poll, on
		// this goroutine — so claim-map mutation never races EachPartition.
		cl.AllowRebalance()
	}
}

// claimFor returns the live claim for (topic, partition), creating it and
// launching its handler goroutine on first sight.
func (s *franzSubscription) claimFor(topic string, partition int32) *franzClaim {
	key := topicPartition{topic, partition}
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.claims[key]; ok {
		return c
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &franzClaim{
		topic:     topic,
		partition: partition,
		out:       make(chan *Message, 256), // matches the old Sarama pump buffer
		ctx:       ctx,
		cancel:    cancel,
		done:      make(chan struct{}),
	}
	s.claims[key] = c
	go func() {
		defer close(c.done)
		if err := s.handler(c); err != nil {
			s.logger.Error("claim handler returned error",
				zap.String("topic", topic), zap.Int32("partition", partition), zap.Error(err))
		}
	}()
	return c
}

// deliver pushes a partition's fetched records into its claim channel WITHOUT
// blocking the poll goroutine. If the channel fills (a slow handler), the
// remaining records are stashed in claim.pending and the partition is paused so
// it stops fetching — this is what stops one slow partition from
// head-of-line-blocking delivery to sibling partitions on the same pod. Sarama
// gave each partition an independent pump goroutine; we get the same
// independence here via franz per-partition flow control, without spawning a
// goroutine per partition for the feed.
//
// Only ever called on the poll goroutine, so claim.pending / claim.paused need
// no locking (the handler goroutine never touches them).
func (s *franzSubscription) deliver(cl *kgo.Client, claim *franzClaim, recs []*kgo.Record) {
	for i, r := range recs {
		select {
		case claim.out <- toMessage(r):
		default:
			// Channel full: stash the rest (in order) and pause the partition.
			for _, rr := range recs[i:] {
				claim.pending = append(claim.pending, toMessage(rr))
			}
			s.pausePartition(cl, claim)
			return
		}
	}
}

// drainPending re-attempts delivery of records stashed by deliver and resumes
// any partition whose backlog has fully drained. Runs at the top of every poll
// iteration, on the poll goroutine.
func (s *franzSubscription) drainPending(cl *kgo.Client) {
	s.mu.Lock()
	claims := make([]*franzClaim, 0, len(s.claims))
	for _, c := range s.claims {
		if len(c.pending) > 0 {
			claims = append(claims, c)
		}
	}
	s.mu.Unlock()

	for _, claim := range claims {
		delivered := 0
		full := false
		for delivered < len(claim.pending) && !full {
			select {
			case claim.out <- claim.pending[delivered]:
				delivered++
			default:
				full = true
			}
		}
		switch {
		case delivered == len(claim.pending):
			claim.pending = nil
			s.resumePartition(cl, claim) // backlog cleared — start fetching again
		case delivered > 0:
			claim.pending = claim.pending[delivered:]
		}
	}
}

func (s *franzSubscription) pausePartition(cl *kgo.Client, c *franzClaim) {
	if c.paused {
		return
	}
	cl.PauseFetchPartitions(map[string][]int32{c.topic: {c.partition}})
	c.paused = true
}

func (s *franzSubscription) resumePartition(cl *kgo.Client, c *franzClaim) {
	if !c.paused {
		return
	}
	cl.ResumeFetchPartitions(map[string][]int32{c.topic: {c.partition}})
	c.paused = false
}

// onRevoked runs (under BlockRebalanceOnPoll) on the poll goroutine. It commits
// each revoked partition's marked offset BEFORE releasing the claim, so the
// next owner resumes exactly where unfinished work begins — the at-least-once
// guarantee. (Sarama lost un-committed marks on rebalance; committing here is
// strictly safer and is what teranode converged on.)
func (s *franzSubscription) onRevoked(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
	claims := s.takeClaims(revoked)
	s.commitClaims(ctx, cl, claims, true)
	s.releaseClaims(cl, claims)
}

// onLost handles partitions lost (e.g. session timeout): the broker has already
// reassigned them, so committing would fail — just release.
func (s *franzSubscription) onLost(_ context.Context, cl *kgo.Client, lost map[string][]int32) {
	s.releaseClaims(cl, s.takeClaims(lost))
}

// shutdown commits and releases every remaining claim on Consume exit.
func (s *franzSubscription) shutdown(cl *kgo.Client) {
	s.mu.Lock()
	claims := make([]*franzClaim, 0, len(s.claims))
	for k, c := range s.claims {
		claims = append(claims, c)
		delete(s.claims, k)
	}
	s.mu.Unlock()
	s.commitClaims(context.Background(), cl, claims, true /* syncCommit */)
	s.releaseClaims(cl, claims)
}

// takeClaims removes and returns the claims for the given topic→partitions.
func (s *franzSubscription) takeClaims(set map[string][]int32) []*franzClaim {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*franzClaim
	for topic, parts := range set {
		for _, p := range parts {
			key := topicPartition{topic, p}
			if c, ok := s.claims[key]; ok {
				out = append(out, c)
				delete(s.claims, key)
			}
		}
	}
	return out
}

// commitClaims commits the marked offset of each claim that has advanced since
// its last commit. syncCommit is true on revoke/shutdown so the commit
// definitely lands before the partition moves on.
func (s *franzSubscription) commitClaims(ctx context.Context, cl *kgo.Client, claims []*franzClaim, syncCommit bool) {
	offsets := make(map[string]map[int32]kgo.EpochOffset)
	committed := make([]*franzClaim, 0, len(claims))
	for _, c := range claims {
		off, ok := c.committable()
		if !ok {
			continue
		}
		if offsets[c.topic] == nil {
			offsets[c.topic] = make(map[int32]kgo.EpochOffset)
		}
		// Epoch -1: arcade carried no leader epoch under Sarama; -1 ("unknown")
		// is exact behavioural parity and is accepted by the broker.
		offsets[c.topic][c.partition] = kgo.EpochOffset{Epoch: -1, Offset: off}
		committed = append(committed, c)
	}
	if len(offsets) == 0 {
		return
	}
	onDone := func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, _ *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			s.logger.Error("kafka commit offsets failed", zap.Error(err))
			return
		}
		for _, c := range committed {
			c.noteCommitted(c.committedTarget(offsets))
		}
	}
	if syncCommit {
		cl.CommitOffsetsSync(ctx, offsets, onDone)
	} else {
		cl.CommitOffsets(ctx, offsets, onDone)
	}
}

func (s *franzSubscription) releaseClaims(cl *kgo.Client, claims []*franzClaim) {
	for _, c := range claims {
		// Resume before releasing so we never leave a partition paused on the
		// client after dropping its claim — if it's later reassigned to this
		// same client it must fetch again. (No-op if it wasn't paused.)
		s.resumePartition(cl, c)
		c.cancel()    // signal handler via Context()
		close(c.out)  // signal handler via Messages() channel close
		select {
		case <-c.done: // wait for the handler (and its deferred flush) to finish
		case <-time.After(claimDrainTimeout):
			s.logger.Warn("claim handler did not exit before drain timeout",
				zap.String("topic", c.topic), zap.Int32("partition", c.partition))
		}
	}
}

func (s *franzSubscription) runCommitLoop(ctx context.Context, cl *kgo.Client) {
	t := time.NewTicker(s.commitEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.mu.Lock()
			claims := make([]*franzClaim, 0, len(s.claims))
			for _, c := range s.claims {
				claims = append(claims, c)
			}
			s.mu.Unlock()
			s.commitClaims(ctx, cl, claims, false /* syncCommit */)
		}
	}
}

func (s *franzSubscription) closeClient() {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		cl := s.client
		s.mu.Unlock()
		if cl != nil {
			// CloseAllowingRebalance, NOT Close: with BlockRebalanceOnPoll a
			// plain Close hangs forever if we polled without a final
			// AllowRebalance (the group-leave waits on the still-blocked
			// poller). The shutdown branches return without calling
			// AllowRebalance, so we must allow it here. Per franz docs:
			// "Close ... will hang if you polled, did not allow rebalances,
			// and want to close."
			cl.CloseAllowingRebalance()
		}
	})
}

func (s *franzSubscription) Close() error {
	s.closeClient()
	return nil
}

// franzClaim is one (topic, partition) assignment exposed through the neutral
// Claim interface. It owns: an ordered, buffered channel of messages; a context
// canceled when the claim ends; and the offset-commit watermark for its
// partition.
//
// Offset model: MarkMessage records the highest "next offset to commit"
// (msg.Offset+1) ever marked. The subscription's committer flushes that value.
// Because the propagation dispatcher only ever marks offsets strictly below its
// lowest-unfinished watermark (offset_tracker), `marked` can never exceed the
// first unfinished offset — so a crash replays from exactly there, identical to
// Sarama. The generic consumer path marks each offset only after success/DLQ,
// so `marked` is the contiguous processed watermark.
type franzClaim struct {
	topic     string
	partition int32
	out       chan *Message
	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}

	// pending holds records that overflowed `out` (handler slower than arrival);
	// paused records whether this partition's fetching is currently paused for
	// back-pressure. Both are touched ONLY by the poll goroutine (deliver /
	// drainPending / releaseClaims), so they need no locking.
	pending []*Message
	paused  bool

	mu            sync.Mutex
	marked        int64 // highest next-offset-to-commit marked (msg.Offset+1)
	hasMark       bool
	lastCommitted int64
}

func (c *franzClaim) Messages() <-chan *Message { return c.out }
func (c *franzClaim) Context() context.Context  { return c.ctx }

func (c *franzClaim) MarkMessage(msg *Message) {
	if msg == nil {
		return
	}
	next := msg.Offset + 1
	c.mu.Lock()
	if !c.hasMark || next > c.marked {
		c.marked = next
		c.hasMark = true
	}
	c.mu.Unlock()
}

// committable reports the offset to commit if it has advanced since the last
// successful commit.
func (c *franzClaim) committable() (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.hasMark && c.marked > c.lastCommitted {
		return c.marked, true
	}
	return 0, false
}

func (c *franzClaim) noteCommitted(off int64) {
	c.mu.Lock()
	if off > c.lastCommitted {
		c.lastCommitted = off
	}
	c.mu.Unlock()
}

// committedTarget extracts the offset this claim was committed at from the
// offsets map a commit was issued with (used by the async commit callback to
// advance lastCommitted to the value actually committed).
func (c *franzClaim) committedTarget(offsets map[string]map[int32]kgo.EpochOffset) int64 {
	if parts, ok := offsets[c.topic]; ok {
		if eo, ok := parts[c.partition]; ok {
			return eo.Offset
		}
	}
	return 0
}

// toMessage converts a franz record into the neutral broker Message. Headers
// are always allocated (matching the old Sarama pump) so consumers can range
// over a non-nil map.
func toMessage(r *kgo.Record) *Message {
	headers := make(map[string][]byte, len(r.Headers))
	for _, h := range r.Headers {
		headers[h.Key] = h.Value
	}
	return &Message{
		Topic:     r.Topic,
		Key:       r.Key,
		Value:     r.Value,
		Partition: r.Partition,
		Offset:    r.Offset,
		Timestamp: r.Timestamp,
		Headers:   headers,
	}
}
