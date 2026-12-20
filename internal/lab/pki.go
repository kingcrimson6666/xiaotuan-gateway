// Package lab enables isolated, loopback-only tests. Keys are short-lived.
// The gateway service does not need the CA key or the JWT signing key.
package lab

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"time"
)

// FixtureIssuedAt places synthetic identities inside their validity window.
// Virtualized test hosts can briefly step their wall clock backwards. No
// production authentication code uses this offset or relaxes validation.
func FixtureIssuedAt(now time.Time) time.Time {
	return now.Add(-5 * time.Second)
}

type Authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}
type Pair struct {
	Certificate, Private []byte
}

func serial() *big.Int {
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 126))
	if err != nil {
		panic(err)
	}
	return n.Add(n, big.NewInt(1))
}
func NewCA(label string) *Authority {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	now := time.Now()
	t := &x509.Certificate{SerialNumber: serial(), Subject: pkix.Name{CommonName: label}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(12 * time.Hour)}
	b, err := x509.CreateCertificate(rand.Reader, t, t, &key.PublicKey, key)
	if err != nil {
		panic(err)
	}
	cert, err := x509.ParseCertificate(b)
	if err != nil {
		panic(err)
	}
	return &Authority{cert, key}
}
func (c *Authority) PEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.cert.Raw})
}
func (c *Authority) Pool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(c.cert)
	return pool
}
func (c *Authority) Issue(instance string) Pair {
	return c.issue(instance, false)
}
func (c *Authority) Peer(node string) Pair {
	return c.issue(node, true)
}
func (c *Authority) issue(instance string, peer bool) Pair {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	t := &x509.Certificate{SerialNumber: serial(), NotBefore: time.Now().Add(-time.Minute), NotAfter: c.cert.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature}
	if peer {
		t.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}
		t.DNSNames = []string{instance + ".peer.internal"}
	} else if instance == "" {
		t.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		t.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		t.DNSNames = []string{"localhost"}
	} else {
		t.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		t.DNSNames = []string{instance + ".agent.internal"}
	}
	b, err := x509.CreateCertificate(rand.Reader, t, c.cert, &key.PublicKey, c.key)
	if err != nil {
		panic(err)
	}
	k, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		panic(err)
	}
	return Pair{pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: b}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: k})}
}
func (p Pair) TLS() []tls.Certificate {
	c, err := tls.X509KeyPair(p.Certificate, p.Private)
	if err != nil {
		panic(err)
	}
	return []tls.Certificate{c}
}
