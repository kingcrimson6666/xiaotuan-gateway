// Command lab creates disposable loopback fixtures. All output paths are local.
// Never use this tool as a network-facing identity provider.
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/config"
	"personal-agent/platform/internal/hermes"
	"personal-agent/platform/internal/lab"
	"personal-agent/platform/internal/secure"
	"time"
)

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func write(path string, data []byte) { check(os.WriteFile(path, data, 0600)) }
func configFile(path string, v any) {
	data, err := json.MarshalIndent(v, "", "  ")
	check(err)
	write(path, data)
}
func main() {
	root := flag.String("dir", "", "new private directory")
	agentID := flag.String("instance", "lab-a", "test host identity")
	account := flag.String("account", "synthetic-a", "test account")
	https := flag.String("https", "127.0.0.1:26843", "loopback platform")
	grpc := flag.String("grpc", "127.0.0.1:26844", "loopback connector")
	admin := flag.String("admin", "127.0.0.1:26845", "metrics")
	py := flag.String("python", "", "absolute path on the cloud computer")
	helper := flag.String("helper", "", "absolute path of guarded session helper")
	product := flag.String("product", "", "absolute path of stage 3 isolated product config")
	refresh := flag.Bool("refresh", false, "only replace test access tokens")
	peers := flag.Bool("peers", false, "also create a separate gateway peer CA and two mTLS peers")
	flag.Parse()
	if *root == "" || !access.Instance(*agentID) || !access.Name(*account) || !config.Local(*https) || !config.Local(*grpc) || !config.Local(*admin) {
		check(fmt.Errorf("invalid lab options"))
	}
	devices := []string{"desk-a", "web-a"}
	const iss = "urn:pa:isolated"
	const aud = "pa-gateway"
	if !*refresh {
		check(os.Mkdir(*root, 0700))
	}
	check(os.Chdir(*root))
	if !*refresh {
		for _, d := range []string{"ingress", "computer", "client", "issuer"} {
			check(os.Mkdir(d, 0700))
		}
		serverCA := lab.NewCA("lab server")
		clientCA := lab.NewCA("lab computers")
		gateway := serverCA.Issue("")
		computer := clientCA.Issue(*agentID)
		write("ingress/tls.crt", gateway.Certificate)
		write("ingress/tls.key", gateway.Private)
		write("ingress/agents.crt", clientCA.PEM())
		write("client/root.crt", serverCA.PEM())
		write("computer/root.crt", serverCA.PEM())
		write("computer/tls.crt", computer.Certificate)
		write("computer/tls.key", computer.Private)
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		check(err)
		write("ingress/verify.pub", pub)
		write("issuer/sign.key", key)
		if *peers {
			ca := lab.NewCA("lab gateway peers")
			for _, id := range []string{"east", "west"} {
				check(os.Mkdir(id, 0700))
				p := ca.Peer(id)
				write(filepath.Join(id, "peer.key"), p.Private)
				write(filepath.Join(id, "peer.crt"), p.Certificate)
				write(filepath.Join(id, "ca.crt"), ca.PEM())
			}
		}
		configFile("ingress/gateway.json", config.Gateway{
			HTTPS: *https, GRPC: *grpc, Admin: *admin, Issuer: iss, Audience: aud, Key: "verify.pub",
			Public: secure.TLS{Cert: "tls.crt", Key: "tls.key"}, Private: secure.TLS{Cert: "tls.crt", Key: "tls.key", CA: "agents.crt"},
			Fixed: []access.Fixture{{Binding: access.Binding{Account: *account, Instance: *agentID, Generation: 1}, Devices: devices}},
		})
		configFile("computer/connector.json", config.Connector{Address: *grpc, Instance: *agentID, Account: *account,
			TLS:   secure.TLS{Cert: "tls.crt", Key: "tls.key", CA: "root.crt"},
			Local: hermes.Config{Python: *py, Helper: *helper, ProductConfig: *product, Devices: devices}, Echo: *helper == "",
		})
	}
	key, err := os.ReadFile("issuer/sign.key")
	check(err)
	now := time.Now()
	for _, d := range devices {
		token, err := (access.Verifier{Issuer: iss, Audience: aud}).SignAt(key, access.Person{Account: *account, Device: d, Epoch: 1, Expires: now.Add(14 * time.Minute)}, lab.FixtureIssuedAt(now))
		check(err)
		write(filepath.Join("client", d+".token"), []byte(token))
	}
	fmt.Println("created private test credentials; TTL 14m")
}
