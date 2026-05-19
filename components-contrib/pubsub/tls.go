package pubsub

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"strings"

	"github.com/dapr/kit/logger"
)

// TLSProperties is a struct that contains the TLS properties.
type TLSProperties struct {
	CACert     string
	ClientCert string
	ClientKey  string
}

const (
	// CACert is the metadata key name for the CA certificate.
	CACert = "caCert"
	// ClientCert is the metadata key name for the client certificate.
	ClientCert = "clientCert"
	// ClientKey is the metadata key name for the client key.
	ClientKey = "clientKey"
)

var tlsLog = logger.NewLogger("pubsub.tls")

// TLS takes a metadata object and returns the TLSProperties configured.
func TLS(metadata map[string]string) (TLSProperties, error) {
	cfg := TLSProperties{}

	// ---------- Debug print raw metadata ----------
	tlsLog.Infof("TLS DEBUG: metadata keys = %+v", metadata)

	// ---------------- CA CERT ----------------
	if val, ok := metadata[CACert]; ok && val != "" {
		tlsLog.Infof("TLS DEBUG: caCert length = %d", len(val))
		tlsLog.Infof("TLS DEBUG: caCert first line = %s", firstLine(val))

		if !isValidPEM(val) {
			tlsLog.Errorf("TLS DEBUG: caCert PEM decode FAILED")
			return TLSProperties{}, errors.New("invalid caCert")
		}

		tlsLog.Infof("TLS DEBUG: caCert PEM decode OK")
		cfg.CACert = val
	}

	// ---------------- CLIENT CERT ----------------
	if val, ok := metadata[ClientCert]; ok && val != "" {
		tlsLog.Infof("TLS DEBUG: clientCert length = %d", len(val))
		tlsLog.Infof("TLS DEBUG: clientCert first line = %s", firstLine(val))

		if !isValidPEM(val) {
			tlsLog.Errorf("TLS DEBUG: clientCert PEM decode FAILED")
			return TLSProperties{}, errors.New("invalid clientCert")
		}

		tlsLog.Infof("TLS DEBUG: clientCert PEM decode OK")
		cfg.ClientCert = val
	}

	// ---------------- CLIENT KEY ----------------
	if val, ok := metadata[ClientKey]; ok && val != "" {
		tlsLog.Infof("TLS DEBUG: clientKey length = %d", len(val))
		tlsLog.Infof("TLS DEBUG: clientKey first line = %s", firstLine(val))

		if !isValidPEM(val) {
			tlsLog.Errorf("TLS DEBUG: clientKey PEM decode FAILED")
			return TLSProperties{}, errors.New("invalid clientKey")
		}

		tlsLog.Infof("TLS DEBUG: clientKey PEM decode OK")
		cfg.ClientKey = val
	}

	return cfg, nil
}

// ConvertTLSPropertiesToTLSConfig converts the TLSProperties to a tls.Config.
func ConvertTLSPropertiesToTLSConfig(properties TLSProperties) (*tls.Config, error) {
	tlsLog.Infof("TLS DEBUG: ConvertTLSPropertiesToTLSConfig CALLED")
	tlsLog.Infof("TLS DEBUG: clientCert len=%d, clientKey len=%d, caCert len=%d",
		len(properties.ClientCert), len(properties.ClientKey), len(properties.CACert))

	tlsConfig := new(tls.Config)

	// ---------------- LOAD CLIENT CERT + KEY ----------------
	if properties.ClientCert != "" && properties.ClientKey != "" {
		tlsLog.Infof("TLS DEBUG: loading client cert + key pair...")

		cert, err := tls.X509KeyPair([]byte(properties.ClientCert), []byte(properties.ClientKey))
		if err != nil {
			tlsLog.Errorf("TLS DEBUG: FAILED loading client cert+key: %v", err)
			return tlsConfig, fmt.Errorf("unable to load client certificate and key pair. Err: %v", err)
		}

		// Private key mismatch check
		if cert.Leaf != nil {
			tlsLog.Infof("TLS DEBUG: cert.Leaf.Subject=%s", cert.Leaf.Subject.String())
		} else {
			tlsLog.Warn("TLS DEBUG: cert.Leaf is NIL (OK for some PEM formats)")
		}

		tlsConfig.Certificates = []tls.Certificate{cert}
		tlsLog.Infof("TLS DEBUG: client certificate successfully loaded")
	}

	// ---------------- LOAD CA CERT ----------------
	if properties.CACert != "" {
		tlsLog.Infof("TLS DEBUG: loading CA certificate...")

		tlsConfig.RootCAs = x509.NewCertPool()
		ok := tlsConfig.RootCAs.AppendCertsFromPEM([]byte(properties.CACert))
		if !ok {
			tlsLog.Errorf("TLS DEBUG: FAILED to append CA cert to RootCAs")
			return tlsConfig, errors.New("unable to load CA certificate")
		}

		tlsLog.Infof("TLS DEBUG: CA certificate loaded OK")
	}

	tlsLog.Infof("TLS DEBUG: TLSConfig construction SUCCESSFUL")
	return tlsConfig, nil
}

// isValidPEM validates the provided input has a PEM formatted block.
func isValidPEM(val string) bool {
	block, _ := pem.Decode([]byte(val))
	return block != nil
}

// firstLine extracts the first line of a multi-line PEM value.
func firstLine(pemStr string) string {
	lines := strings.Split(pemStr, "\n")
	if len(lines) > 0 {
		return lines[0]
	}
	return ""
}

