package relay_test

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/agent"
	"personal-agent/platform/wire"
)

const testMobile = "android-12345678abcd"
const mobileRequest = `{"action":"revoke_device","target_id":"android-12345678abcd","operation_id":"turn1"}`
const mobileResponse = `{"action":"revoke_device","invalidated":0,"paused":false,"connector_enabled":true}`

type mobileBackend struct {
	agent.Echo
	status int
	reply  string
}

func (b mobileBackend) Call(ctx context.Context, f *wire.Frame) (int, []byte) {
	if f.Path == "/v1/security/controls" {
		return b.status, []byte(b.reply)
	}
	return b.Echo.Call(ctx, f)
}

type mobileAccess struct {
	access.Directory
	fail atomic.Bool
}

func (d *mobileAccess) Revoke(ctx context.Context, p access.Person, target string) error {
	if d.fail.Load() {
		return errors.New("directory offline")
	}
	return d.Directory.Revoke(ctx, p, target)
}

func mobileFixture(t *testing.T, status int, response string) (*environment, *mobileAccess) {
	t.Helper()
	e := start(t)
	base, err := access.NewFixed([]access.Fixture{
		{Binding: access.Binding{Account: "one", Instance: "pc-one", Generation: 1}, Devices: []string{"desk", "tablet", testMobile}},
		{Binding: access.Binding{Account: "two", Instance: "pc-two", Generation: 2}, Devices: []string{"desk", testMobile}},
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := &mobileAccess{Directory: base}
	e.service.Directory = dir
	e.attach(t, "one", mobileBackend{status: status, reply: response})
	return e, dir
}

func TestMobileRevokeClosesOnlyTargetAndCanReplay(t *testing.T) {
	e, _ := mobileFixture(t, 200, mobileResponse)
	desk := e.token(t, "one", "desk")
	phone := e.token(t, "one", testMobile)
	second := e.token(t, "two", testMobile)
	live, err := e.dial(t, phone, "/v1/events?after=0", "pa-events-v1")
	if err != nil {
		t.Fatal(err)
	}
	defer live.CloseNow()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if _, _, err = live.Read(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		e.call(t, desk, "POST", "/v1/security/controls", mobileRequest, 200)
	}
	for i := 0; i < 12; i++ {
		if _, _, err = live.Read(ctx); err != nil {
			break
		}
	}
	if err == nil || ctx.Err() != nil {
		t.Fatal("revoked stream remained open")
	}
	e.call(t, phone, "GET", "/v1/gateway/me", "", 403)
	e.call(t, phone, "POST", "/v1/workspace/open", "{}", 403)
	e.call(t, desk, "GET", "/v1/gateway/me", "", 200)
	e.call(t, second, "GET", "/v1/gateway/me", "", 200)
	e.call(t, e.token(t, "one", "tablet"), "GET", "/v1/gateway/me", "", 200)
}

func TestMobileRevokeRequiresProductConfirmation(t *testing.T) {
	for _, tc := range []struct {
		name              string
		status            int
		response, request string
		expect            int
	}{
		{"denied", 403, `{"error":"forbidden"}`, mobileRequest, 403},
		{"busy", 503, `{"error":"busy"}`, mobileRequest, 503},
		{"unconfirmed", 200, `{"action":"revoke_device"}`, mobileRequest, 503},
		{"wrong-receipt", 200, `{"action":"pause","invalidated":0}`, mobileRequest, 503},
		{"unrelated", 200, `{"action":"pause","invalidated":0}`, `{"action":"pause","target_id":"android-12345678abcd","operation_id":"turn2"}`, 200},
		{"desktop", 200, mobileResponse, `{"action":"revoke_device","target_id":"tablet","operation_id":"turn2"}`, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _ := mobileFixture(t, tc.status, tc.response)
			e.call(t, e.token(t, "one", "desk"), "POST", "/v1/security/controls", tc.request, tc.expect)
			e.call(t, e.token(t, "one", testMobile), "GET", "/v1/gateway/me", "", 200)
			e.call(t, e.token(t, "one", "tablet"), "GET", "/v1/gateway/me", "", 200)
		})
	}
}

func TestMobileRevokeSurfacesStoreFailureAndRetry(t *testing.T) {
	e, d := mobileFixture(t, 200, mobileResponse)
	desk := e.token(t, "one", "desk")
	phone := e.token(t, "one", testMobile)
	d.fail.Store(true)
	body := e.call(t, desk, "POST", "/v1/security/controls", mobileRequest, 503)
	if !bytes.Contains(body, []byte("device_revocation_incomplete")) {
		t.Fatal("incorrect failure classification")
	}
	d.fail.Store(false)
	e.call(t, desk, "POST", "/v1/security/controls", mobileRequest, 200)
	e.call(t, phone, "GET", "/v1/gateway/me", "", 403)
}

func TestMobileRevokeAcceptsGatewayFirst(t *testing.T) {
	e, _ := mobileFixture(t, 200, mobileResponse)
	desk := e.token(t, "one", "desk")
	e.call(t, desk, "POST", "/v1/gateway/revoke", `{"device":"android-12345678abcd"}`, 200)
	e.call(t, desk, "POST", "/v1/security/controls", mobileRequest, 200)
	e.call(t, e.token(t, "one", testMobile), "GET", "/v1/gateway/me", "", 403)
}
