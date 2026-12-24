// Package kafka builds franz-go client options from standard environment variables,
// supporting plaintext local brokers, TLS, SASL (PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512),
// and mTLS client certificates (e.g., Aiven for Apache Kafka).
package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// Config defines connection, TLS, mTLS, and SASL options for a Kafka/Redpanda client.
type Config struct {
	Brokers               []string
	TLSEnabled            bool
	TLSInsecureSkipVerify bool
	CACert                string // Inline PEM or path to CA cert file
	ClientCert            string // Inline PEM or path to mTLS client cert file
	ClientKey             string // Inline PEM or path to mTLS client key file
	SASLMechanism         string // PLAIN, SCRAM-SHA-256, SCRAM-SHA-512
	Username              string
	Password              string
}

// ConfigFromEnv constructs Config from KAFKA_* environment variables.
func ConfigFromEnv(brokers []string) Config {
	cfg := Config{
		Brokers:       brokers,
		CACert:        strings.TrimSpace(os.Getenv("KAFKA_CA_CERT")),
		ClientCert:    strings.TrimSpace(os.Getenv("KAFKA_CLIENT_CERT")),
		ClientKey:     strings.TrimSpace(os.Getenv("KAFKA_CLIENT_KEY")),
		SASLMechanism: strings.TrimSpace(os.Getenv("KAFKA_SASL_MECHANISM")),
		Username:      strings.TrimSpace(os.Getenv("KAFKA_USERNAME")),
		Password:      os.Getenv("KAFKA_PASSWORD"),
	}

	if raw := strings.TrimSpace(os.Getenv("KAFKA_TLS")); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			cfg.TLSEnabled = b
		}
	} else if cfg.CACert != "" || cfg.ClientCert != "" || cfg.SASLMechanism != "" || cfg.Username != "" {
		// Automatically enable TLS when certificates or SASL credentials are configured.
		cfg.TLSEnabled = true
	}

	if raw := strings.TrimSpace(os.Getenv("KAFKA_TLS_INSECURE_SKIP_VERIFY")); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			cfg.TLSInsecureSkipVerify = b
		}
	}
	return cfg
}

// ClientOptions builds franz-go kgo.Opt values from cfg and appends extra options.
func ClientOptions(cfg Config, extra ...kgo.Opt) ([]kgo.Opt, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: brokers must not be empty")
	}
	opts := make([]kgo.Opt, 0, len(extra)+3)
	opts = append(opts, kgo.SeedBrokers(cfg.Brokers...))

	if cfg.TLSEnabled {
		tlsCfg, err := buildTLSConfig(cfg)
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.DialTLSConfig(tlsCfg))
	}

	if mech, err := buildSASL(cfg); err != nil {
		return nil, err
	} else if mech != nil {
		opts = append(opts, kgo.SASL(mech))
	}

	opts = append(opts, extra...)
	return opts, nil
}

// ClientOptionsFromEnv reads KAFKA_* environment variables and builds kgo.Opt values.
func ClientOptionsFromEnv(brokers []string, extra ...kgo.Opt) ([]kgo.Opt, error) {
	return ClientOptions(ConfigFromEnv(brokers), extra...)
}

// NewClient constructs a *kgo.Client configured from KAFKA_* environment variables.
func NewClient(brokers []string, extra ...kgo.Opt) (*kgo.Client, error) {
	opts, err := ClientOptionsFromEnv(brokers, extra...)
	if err != nil {
		return nil, err
	}
	return kgo.NewClient(opts...)
}

// EnsureTopics idempotently creates any missing Kafka topics using broker defaults
// (or explicit partitions/replicationFactor if > 0). Existing topics are ignored.
func EnsureTopics(ctx context.Context, brokers []string, topics []string, partitions int32, replicationFactor int16) error {
	if len(topics) == 0 {
		return nil
	}
	cli, err := NewClient(brokers)
	if err != nil {
		return err
	}
	defer cli.Close()

	if partitions <= 0 {
		partitions = -1
	}
	if replicationFactor <= 0 {
		replicationFactor = -1
	}

	adm := kadm.NewClient(cli)
	resps, err := adm.CreateTopics(ctx, partitions, replicationFactor, nil, topics...)
	if err != nil {
		return fmt.Errorf("kafka: create topics: %w", err)
	}
	for _, r := range resps {
		if r.Err == nil || errors.Is(r.Err, kerr.TopicAlreadyExists) {
			continue
		}
		return fmt.Errorf("kafka: create topic %q: %w", r.Topic, r.Err)
	}
	return nil
}

func buildTLSConfig(cfg Config) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.TLSInsecureSkipVerify,
	}

	if cfg.CACert != "" {
		caPEM, err := loadPEMMaterial(cfg.CACert)
		if err != nil {
			return nil, fmt.Errorf("kafka: load CA cert: %w", err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, errors.New("kafka: failed to parse KAFKA_CA_CERT PEM")
		}
		tlsCfg.RootCAs = pool
	}

	if cfg.ClientCert != "" || cfg.ClientKey != "" {
		if cfg.ClientCert == "" || cfg.ClientKey == "" {
			return nil, errors.New("kafka: both KAFKA_CLIENT_CERT and KAFKA_CLIENT_KEY must be set for mTLS")
		}
		certPEM, err := loadPEMMaterial(cfg.ClientCert)
		if err != nil {
			return nil, fmt.Errorf("kafka: load client cert: %w", err)
		}
		keyPEM, err := loadPEMMaterial(cfg.ClientKey)
		if err != nil {
			return nil, fmt.Errorf("kafka: load client key: %w", err)
		}
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, fmt.Errorf("kafka: parse client key pair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return tlsCfg, nil
}

func buildSASL(cfg Config) (sasl.Mechanism, error) {
	mech := strings.ToUpper(strings.TrimSpace(cfg.SASLMechanism))
	if mech == "" && cfg.Username == "" && cfg.Password == "" {
		return nil, nil
	}
	if cfg.Username == "" || cfg.Password == "" {
		return nil, errors.New("kafka: KAFKA_USERNAME and KAFKA_PASSWORD must both be set when using SASL")
	}
	if mech == "" {
		mech = "SCRAM-SHA-256"
	}
	switch mech {
	case "PLAIN":
		return plain.Auth{User: cfg.Username, Pass: cfg.Password}.AsMechanism(), nil
	case "SCRAM-SHA-256":
		return scram.Auth{User: cfg.Username, Pass: cfg.Password}.AsSha256Mechanism(), nil
	case "SCRAM-SHA-512":
		return scram.Auth{User: cfg.Username, Pass: cfg.Password}.AsSha512Mechanism(), nil
	default:
		return nil, fmt.Errorf("kafka: unsupported KAFKA_SASL_MECHANISM %q (supported: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)", cfg.SASLMechanism)
	}
}

func loadPEMMaterial(val string) ([]byte, error) {
	if strings.Contains(val, "-----BEGIN") {
		normalized := strings.ReplaceAll(val, `\n`, "\n")
		return []byte(normalized), nil
	}
	return os.ReadFile(val)
}
