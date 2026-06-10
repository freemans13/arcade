package kafka

import (
	"fmt"
	"time"

	"github.com/bsv-blockchain/arcade/config"
)

// NewBroker dispatches on cfg.Backend:
//   - "franz"/"sarama" (default): real Kafka via twmb/franz-go. Requires cfg.Brokers.
//   - "memory": in-process broker. Zero external dependencies.
//
// The "sarama" value is retained as an alias for the real-Kafka backend so
// existing deployments and config keep working after the franz-go migration;
// it no longer selects the (removed) Sarama client.
//
// The returned Broker is shared across all services in the process — main.go
// constructs it once and hands it to Producer + every ConsumerGroup.
func NewBroker(cfg config.Kafka) (Broker, error) {
	backend := cfg.Backend
	if backend == "" {
		backend = "franz"
	}
	switch backend {
	case "franz", "sarama":
		if len(cfg.Brokers) == 0 {
			return nil, fmt.Errorf("kafka.brokers is required when kafka.backend=%s", backend)
		}
		return NewFranzBroker(cfg.Brokers, cfg.ConsumerGroup)
	case "memory":
		return NewMemoryBrokerWithTimeout(cfg.BufferSize, time.Duration(cfg.SendTimeoutMs)*time.Millisecond), nil
	default:
		return nil, fmt.Errorf("unknown kafka backend %q", backend)
	}
}
