package hermes

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"testing"

	"personal-agent/platform/wire"
)

type fakePipe struct{ bytes.Buffer }

func (*fakePipe) Close() error { return nil }

type respond func(*http.Request) (*http.Response, error)

func (f respond) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func clientForTest(lines string, transport respond) (*Backend, *fakePipe) {
	in := new(fakePipe)
	s := &session{desc: descriptor{Gateway: 1026, Product: 1027, Cookie: "synthetic-cookie"},
		input: in, cmd: &exec.Cmd{}, scanner: bufio.NewScanner(strings.NewReader(lines))}
	return &Backend{sessions: map[string]*session{"desk-a": s}, client: &http.Client{Transport: transport}}, in
}
func reply(code int) *http.Response {
	return &http.Response{StatusCode: code, Header: http.Header{"Content-Type": []string{"application/json"}},
		Body: io.NopCloser(strings.NewReader("{}"))}
}

const grants = "{\"id\":1,\"value\":\"synthetic-ticket-1\"}\n{\"id\":2,\"value\":\"synthetic-ticket-2\"}\n"

func TestNativeReadRecoversWithFreshAuthorization(t *testing.T) {
	for _, stage := range []string{"authority", "mint", "registration", "transport"} {
		t.Run(stage, func(t *testing.T) {
			input := grants
			if stage != "transport" {
				input = "{\"id\":1,\"error\":\"unavailable\",\"stage\":\"" + stage + "\"}\n{\"id\":2,\"value\":\"synthetic-ticket-2\"}\n"
			}
			hits := 0
			b, in := clientForTest(input, func(r *http.Request) (*http.Response, error) {
				hits++
				if r.URL.Query().Get("profile") != "default" {
					t.Fatal("wrong profile")
				}
				ticket := r.Header.Get("X-Hermes-Gateway-Ticket")
				if ticket == "synthetic-ticket-1" {
					return nil, io.ErrUnexpectedEOF
				}
				if ticket != "synthetic-ticket-2" {
					t.Fatal("stale authorization")
				}
				return reply(200), nil
			})
			status, _ := b.Call(context.Background(), &wire.Frame{Device: "desk-a", Path: "/api/profiles/sessions", Method: "GET"})
			if status != 200 || strings.Count(in.String(), "native-http") != 2 || (stage == "transport") != (hits == 2) {
				t.Fatal(status, hits)
			}
		})
	}
}

func TestNativeDenialIsFinal(t *testing.T) {
	b, in := clientForTest("{\"id\":1,\"error\":\"denied\"}\n", func(*http.Request) (*http.Response, error) {
		t.Fatal("denial reached network")
		return nil, nil
	})
	status, _ := b.Call(context.Background(), &wire.Frame{Device: "desk-a", Path: "/api/profiles", Method: "GET"})
	if status != 403 || strings.Count(in.String(), "native-http") != 1 {
		t.Fatal(status)
	}
	for _, code := range []int{401, 403, 429, 500, 502, 503} {
		hits := 0
		b, in := clientForTest(grants, func(*http.Request) (*http.Response, error) { hits++; return reply(code), nil })
		status, _ := b.Call(context.Background(), &wire.Frame{Device: "desk-a", Path: "/api/status", Method: "GET"})
		if hits != 1 || strings.Count(in.String(), "native-http") != 1 || status < 400 {
			t.Fatal(code, status, hits)
		}
	}
}

func TestNeverRepeatSensitiveCalls(t *testing.T) {
	for _, route := range []string{"/v1/security/approvals/x/decision", "/v1/security/proposals", "/v1/requests", "/v1/tools/upload"} {
		hits := 0
		b, _ := clientForTest("", func(*http.Request) (*http.Response, error) { hits++; return nil, io.ErrUnexpectedEOF })
		status, _ := b.Call(context.Background(), &wire.Frame{Device: "desk-a", Path: route, Method: "POST", Payload: []byte("{}")})
		if status != 502 || hits != 1 {
			t.Fatal(route, status, hits)
		}
	}
}

func TestRetryLimitedAndCancellable(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		hits := 0
		_, err := nativeRead(ctx, "/api/status", func() (*http.Response, error) {
			hits++
			if cancelled {
				cancel()
			}
			return nil, io.EOF
		})
		cancel()
		if !errors.Is(err, io.EOF) || cancelled && hits != 1 || !cancelled && hits != 2 {
			t.Fatal(err, hits)
		}
	}
}
