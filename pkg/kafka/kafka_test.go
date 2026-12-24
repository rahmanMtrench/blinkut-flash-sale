package kafka

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"strings"
	"testing"
	"time"
)

func TestClientOptions_PlaintextDefault(t *testing.T) {
	opts, err := ClientOptions(Config{Brokers: []string{"localhost:9092"}})
	if err != nil {
		t.Fatalf("ClientOptions: %v", err)
	}
	if len(opts) != 1 {
		t.Fatalf("expected 1 option (SeedBrokers), got %d", len(opts))
	}
}

func TestClientOptions_SASLAndTLS(t *testing.T) {
	for _, mech := range []string{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"} {
		t.Run(mech, func(t *testing.T) {
			opts, err := ClientOptions(Config{
				Brokers:       []string{"broker.example.com:9092"},
				TLSEnabled:    true,
				SASLMechanism: mech,
				Username:      "user",
				Password:      "pass",
			})
			if err != nil {
				t.Fatalf("ClientOptions(%s): %v", mech, err)
			}
			if len(opts) != 3 {
				t.Fatalf("expected 3 options (SeedBrokers, TLS, SASL), got %d", len(opts))
			}
		})
	}
}

func TestClientOptions_UnsupportedSASL(t *testing.T) {
	_, err := ClientOptions(Config{
		Brokers:       []string{"broker.example.com:9092"},
		SASLMechanism: "GSSAPI",
		Username:      "u",
		Password:      "p",
	})
	if err == nil {
		t.Fatal("expected error for unsupported SASL mechanism")
	}
}

func TestClientOptions_InlineMTLS(t *testing.T) {
	certPEM, keyPEM := generateSelfSignedPEM(t)
	escapedCert := strings.ReplaceAll(string(certPEM), "\n", `\n`)
	escapedKey := strings.ReplaceAll(string(keyPEM), "\n", `\n`)

	opts, err := ClientOptions(Config{
		Brokers:    []string{"kafka.aivencloud.com:12345"},
		TLSEnabled: true,
		CACert:     escapedCert,
		ClientCert: escapedCert,
		ClientKey:  escapedKey,
	})
	if err != nil {
		t.Fatalf("ClientOptions with inline mTLS: %v", err)
	}
	if len(opts) != 2 {
		t.Fatalf("expected 2 options (SeedBrokers, TLS), got %d", len(opts))
	}
}

func TestConfigFromEnv_AutoEnablesTLS(t *testing.T) {
	t.Setenv("KAFKA_USERNAME", "avnadmin")
	t.Setenv("KAFKA_PASSWORD", "secret")
	cfg := ConfigFromEnv([]string{"broker:9092"})
	if !cfg.TLSEnabled {
		t.Fatal("expected TLSEnabled=true when KAFKA_USERNAME is set")
	}

	t.Setenv("KAFKA_TLS", "false")
	cfg = ConfigFromEnv([]string{"broker:9092"})
	if cfg.TLSEnabled {
		t.Fatal("expected KAFKA_TLS=false to override auto-TLS")
	}
}

func generateSelfSignedPEM(t *testing.T) ([]byte, []byte) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)})
	return certPEM, keyPEM
}
