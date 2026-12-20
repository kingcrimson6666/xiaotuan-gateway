package cluster

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/pipe"
	"personal-agent/platform/internal/routes"
)

type verifiedHop struct{}

const hop = "X-Pa-Handoff"

func digest(r *http.Request) string {
	return hex.EncodeToString(access.Digest(r.Method + " " + r.URL.RequestURI()))
}
func (n *Node) Imported(r *http.Request) (access.Person, bool) {
	g, ok := r.Context().Value(verifiedHop{}).(grant)
	return g.Who, ok
}
func failure(w http.ResponseWriter, code int, reason string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": reason})
}

// PeerHandler is mounted exclusively on a second mTLS listener, with its own
// private CA. A public header alone cannot manufacture the context below.
func (n *Node) PeerHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		deny := func() { failure(w, 403, "invalid_peer") }
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.Header.Values(hop)) != 1 ||
			(strings.HasPrefix(r.URL.Path, "/v1/gateway/") && r.URL.Path != routes.Describe) ||
			r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			deny()
			return
		}
		cert := r.TLS.VerifiedChains[0][0]
		if len(cert.DNSNames) != 1 {
			deny()
			return
		}
		from, ok := strings.CutSuffix(cert.DNSNames[0], ".peer.internal")
		if !ok || n.peers[from] == nil {
			deny()
			return
		}
		g, err := n.consume(r.Context(), "hop", r.Header.Get(hop))
		if err != nil || g.From != from || g.To != n.cfg.Node || g.Request != digest(r) || g.Fence == "" {
			deny()
			return
		}
		r.Header.Del(hop)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), verifiedHop{}, g)))
	})
}
func (n *Node) Proxy(w http.ResponseWriter, r *http.Request, b access.Binding, link *pipe.Link, p access.Person) bool {
	fail := func() bool { n.errors.Add(1); failure(w, 503, "route_unavailable"); return true }
	raw, err := redisString(n.do(r.Context(), "GET", n.key("owner", b.Account)))
	if err != nil {
		return fail()
	}
	if raw == "" {
		failure(w, 503, "agent_offline")
		return true
	}
	var current owner
	if json.Unmarshal([]byte(raw), &current) != nil || current.Instance != b.Instance || current.Generation != b.Generation ||
		current.Nonce == "" || b.Account != p.Account {
		return fail()
	}
	previous, imported := r.Context().Value(verifiedHop{}).(grant)
	if imported && (previous.Fence != raw || current.Node != n.cfg.Node) {
		return fail()
	}
	if current.Node == n.cfg.Node {
		value, ok := n.local.Load(link)
		if link == nil || !ok || value.(*lease).value != raw {
			return fail()
		}
		return false
	}
	tr := n.peers[current.Node]
	if tr == nil || imported {
		return fail()
	}
	id, err := n.mint(r.Context(), "hop", grant{Who: p, From: n.cfg.Node, To: current.Node, Fence: raw, Request: digest(r)}, 5)
	if err != nil {
		return fail()
	}
	target := url.URL{Scheme: "https", Host: n.cfg.Peers[current.Node]}
	n.transfers.Add(1)
	proxy := httputil.ReverseProxy{
		Transport: tr,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(&target)
			pr.Out.URL.RawQuery = pr.In.URL.RawQuery
			pr.Out.Host = target.Host
			// The old Authorization, native ticket, Origin, cookies, all forwarding
			// headers, and unrecognized WebSocket extensions stay on the first node.
			h := make(http.Header)
			h.Set(hop, id)
			if r.URL.Path == routes.Native || r.URL.Path == routes.Events {
				h.Set("Connection", "Upgrade")
				h.Set("Upgrade", "websocket")
				h.Set("Sec-WebSocket-Key", r.Header.Get("Sec-WebSocket-Key"))
				h.Set("Sec-WebSocket-Version", r.Header.Get("Sec-WebSocket-Version"))
				var sub []string
				for _, v := range strings.Split(r.Header.Get("Sec-WebSocket-Protocol"), ",") {
					v = strings.TrimSpace(v)
					switch v {
					case "hermes-gateway-v1", "pa-native-batch-v1", "pa-events-v1":
						sub = append(sub, v)
					}
				}
				h.Set("Sec-WebSocket-Protocol", strings.Join(sub, ", "))
			} else {
				h.Set("Content-Type", "application/json")
			}
			pr.Out.Header = h
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, e error) {
			if r.Context().Err() == context.Canceled {
				n.cancelled.Add(1)
				return
			}
			n.errors.Add(1)
			if r.Method == http.MethodGet {
				failure(w, 503, "route_unavailable")
			} else {
				failure(w, 504, "result_unknown")
			}
		},
	}
	proxy.ServeHTTP(w, r)
	return true
}
func (n *Node) Metrics(w http.ResponseWriter) {
	fmt.Fprintf(w, "ag_peer_cancelled_total %d\n", n.cancelled.Load())
	fmt.Fprintf(w, "ag_peer_transfers_total %d\nag_peer_errors_total %d\nag_lease_failures_total %d\n", n.transfers.Load(), n.errors.Load(), n.renewFailures.Load())
}
func redisString(value any, err error) (string, error) {
	if err != nil {
		return "", err
	}
	if value == nil {
		return "", nil
	}
	raw, ok := value.([]byte)
	if !ok || len(raw) == 0 || len(raw) > 1024 {
		return "", unavailable
	}
	return string(raw), nil
}
