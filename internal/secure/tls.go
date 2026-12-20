package secure

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
)

type TLS struct {
	Cert string `json:"cert"`
	Key  string `json:"key"`
	CA   string `json:"ca"`
	Name string `json:"server_name"`
}

func (c TLS) Config(server bool) (*tls.Config, error) {
	out := &tls.Config{MinVersion: tls.VersionTLS13}
	if server || c.Cert != "" || c.Key != "" {
		pair, err := tls.LoadX509KeyPair(c.Cert, c.Key)
		if err != nil {
			return nil, err
		}
		out.Certificates = []tls.Certificate{pair}
	}
	if c.CA != "" {
		b, err := os.ReadFile(c.CA)
		if err != nil {
			return nil, err
		}
		ca := x509.NewCertPool()
		if !ca.AppendCertsFromPEM(b) {
			return nil, errors.New("empty CA")
		}
		if server {
			out.ClientCAs = ca
			out.ClientAuth = tls.RequireAndVerifyClientCert
		} else {
			out.RootCAs = ca
		}
	}
	if !server {
		out.ServerName = c.Name
	}
	return out, nil
}
