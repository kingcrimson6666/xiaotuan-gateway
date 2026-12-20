package routes

import "testing"

func TestRoutes(t *testing.T) {
	for _, tc := range []struct {
		m, path, body string
		ok            bool
	}{
		{"GET", "/v1/security/approvals?after=1&limit=40", "", true},
		{"GET", "/v1/conversations/search?q=%E4%BD%A0%E5%A5%BD", "", true},
		{"GET", "/api/profiles/sessions?profile=default", "", true},
		{"PATCH", "/v1/conversations/ABC-123", "{}", true},
		{"POST", "/v1/requests", "{}", true},
		{"POST", "/v1/tools/upload", "{}", true},
		{"GET", "/v1/tools/outputs/child-1", "", true},
		{"GET", "/v1/tools/files/0123456789abcdef0123456789abcdef?offset=49152", "", true},
		{"POST", "/v1/tools/execute", "{}", false},
		{"GET", "/v1/tools/files/0123456789abcdef0123456789abcdef?account=b", "", false},
		{"GET", "/v1/tools/outputs/../x", "", false},
		{"GET", "/v1/tools/upload", "", false},
		{"WS", "/v1/events?after=1", "", true},
		{"GET", "/other", "", false},
		{"GET", "/v1/login", "", false},
		{"GET", "/v1/assistant?account=x", "", false},
		{"GET", "/v1/%61ssistant", "", false},
		{"GET", "/v1/security/activity?after=0&before=5", "", false},
		{"GET", "/v1/security/activity?after=0&after=1", "", false},
		{"POST", "/v1/requests", "[]", false},
		{"WS", "/api/ws?target=external", "", false},
		{"GET", "/api/profiles?profile=x", "", false},
	} {
		if got := Allowed(tc.m, tc.path, []byte(tc.body)); got != tc.ok {
			t.Errorf("%s %s: %t", tc.m, tc.path, got)
		}
	}
}
