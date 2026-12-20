package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/cluster"
	"personal-agent/platform/internal/hermes"
	"personal-agent/platform/internal/secure"
)

type Gateway struct {
	StreamLimit int              `json:"stream_limit,omitempty"`
	Cluster     *cluster.Config  `json:"cluster,omitempty"`
	HTTPS       string           `json:"https"`
	GRPC        string           `json:"grpc"`
	Admin       string           `json:"admin"`
	Public      secure.TLS       `json:"public_tls"`
	Private     secure.TLS       `json:"tunnel_tls"`
	Issuer      string           `json:"issuer"`
	Audience    string           `json:"audience"`
	Key         string           `json:"verification_key"`
	MySQL       string           `json:"mysql_file,omitempty"`
	Fixed       []access.Fixture `json:"lab_only,omitempty"`
	Profiling   bool             `json:"profiling,omitempty"`
}
type Connector struct {
	Address  string        `json:"address"`
	Instance string        `json:"instance"`
	Account  string        `json:"account"`
	TLS      secure.TLS    `json:"tls"`
	Local    hermes.Config `json:"hermes"`
	Echo     bool          `json:"lab_echo,omitempty"`
}

func Local(address string) bool {
	h, _, err := net.SplitHostPort(address)
	return err == nil && net.ParseIP(h).IsLoopback()
}
func Read(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err = d.Decode(v); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return errors.New("invalid configuration")
	}
	return nil
}
