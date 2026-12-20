package routes

import "testing"

func TestWorkspaceLibrary(t *testing.T) {
	for _, req := range []struct {
		method, path, body string
		want               bool
	}{
		{"GET", "/v1/tools/library", "", true},
		{"GET", "/v1/tools/library?offset=20", "", true},
		{"POST", "/v1/tools/library", "{}", true},
		{"GET", "/v1/tools/library?offset=1&offset=3", "", false},
		{"POST", "/v1/tools/library?offset=1", "{}", false},
		{"GET", "/v1/tools/library?account=b", "", false},
		{"DELETE", "/v1/tools/library", "", false},
	} {
		if Allowed(req.method, req.path, []byte(req.body)) != req.want {
			t.Errorf("bad decision for %s %s", req.method, req.path)
		}
	}
}
