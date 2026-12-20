// Package routes is the shared allowlist at the ingress and on the computer.
// It accepts canonical ASCII protocol paths and strictly validates query keys.
package routes

import (
	"encoding/json"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

const id = "[a-zA-Z0-9_-]{1,200}"
const (
	Events   = "/v1/events"
	Native   = "/api/ws"
	Describe = "/v1/gateway/descriptor"
)

var get = regexp.MustCompile("^/v1/(assistant|native/bindings|conversations/search|conversations/" + id + "/timeline|requests/" + id + "|sources/" + id + "|security/(status|activity|approvals(/" + id + ")?))$")
var post = regexp.MustCompile("^/v1/(assistant/commands|workspace/(open|pins)|conversations|conversations/" + id + "/read|requests|requests/" + id + "/choice|dispatches/" + id + "/(retry|redirect)|security/(controls|proposals|approvals/" + id + "/decision))$")
var patch = regexp.MustCompile("^/v1/conversations/" + id + "$")
var decimal = regexp.MustCompile("^[0-9]{1,18}$")
var outputList = regexp.MustCompile("^/v1/tools/outputs/" + id + "$")
var filePart = regexp.MustCompile("^/v1/tools/files/[0-9a-f]{32}$")

func fields(q url.Values, keys ...string) bool {
	for k, v := range q {
		if len(v) != 1 {
			return false
		}
		ok := false
		for _, key := range keys {
			if k == key {
				ok = true
			}
		}
		if !ok {
			return false
		}
		if k == "q" {
			if len(v[0]) > 8192 {
				return false
			}
		} else if k == "profile" {
			if v[0] != "default" {
				return false
			}
		} else if !decimal.MatchString(v[0]) {
			return false
		}
		if k == "limit" {
			n, err := strconv.Atoi(v[0])
			if err != nil || n < 1 || n > 500 {
				return false
			}
		}
	}
	return !q.Has("after") || !q.Has("before")
}
func Allowed(method, raw string, body []byte) bool {
	if len(raw) > 16384 || !strings.HasPrefix(raw, "/") || strings.Contains(raw, "#") {
		return false
	}
	u, err := url.ParseRequestURI(raw)
	if err != nil || u.Host != "" || u.IsAbs() || u.RawPath != "" || u.EscapedPath() != u.Path || u.ForceQuery {
		return false
	}
	path := u.Path
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return false
	}
	if len(body) > 128<<10 {
		return false
	}
	if method == "POST" || method == "PATCH" {
		if len(q) != 0 {
			return false
		}
		if (method == "POST" && !post.MatchString(path) && path != "/v1/tools/upload" && path != "/v1/tools/library") || (method == "PATCH" && !patch.MatchString(path)) {
			return false
		}
		var obj map[string]json.RawMessage
		return json.Unmarshal(body, &obj) == nil && obj != nil
	}
	if len(body) != 0 {
		return false
	}
	if method == "WS" {
		return (path == Events && fields(q, "after")) || (path == Native && len(q) == 0)
	}
	if method != "GET" {
		return false
	}
	switch path {
	case Describe:
		return len(q) == 0
	case "/api/profiles", "/api/profiles/active", "/api/profiles/sessions", "/api/status":
		return fields(q, "limit", "offset", "profile")
	}
	if outputList.MatchString(path) {
		return len(q) == 0
	}
	if filePart.MatchString(path) || path == "/v1/tools/library" {
		return fields(q, "offset")
	}
	if !get.MatchString(path) {
		return false
	}
	switch {
	case path == "/v1/conversations/search":
		return fields(q, "q", "offset", "limit")
	case path == "/v1/security/activity" || path == "/v1/security/approvals":
		return fields(q, "after", "before", "limit")
	case strings.HasSuffix(path, "/timeline"):
		return fields(q, "after", "limit")
	default:
		return len(q) == 0
	}
}
