//go:build pd4live

package gateway

// Live-run only (not part of any PR): the gateway's session-route recall,
// driven by the test rig, against a real hindsight-api reached through a
// port-forward. A recording proxy sits between them and keeps every recall
// request's tags as they went on the wire, and the status hindsight-api
// answered with. Run:
//
//	PD4_HINDSIGHT_URL=http://127.0.0.1:18888 go test -tags pd4live -run TestPD4Live -v ./gateway
//
// It prints tag kinds and counts, never a tag or a note.

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/kube-agents/a2a/usermemory"
)

type pd4Seen struct {
	path   string
	tags   []string
	status int
}

func pd4Proxy(t *testing.T) (string, func() []pd4Seen) {
	t.Helper()
	target, err := url.Parse(os.Getenv("PD4_HINDSIGHT_URL"))
	if err != nil || target.Host == "" {
		t.Skip("PD4_HINDSIGHT_URL not set")
	}
	var mu sync.Mutex
	var seen []pd4Seen
	rp := httputil.NewSingleHostReverseProxy(target)
	rp.ModifyResponse = func(resp *http.Response) error {
		mu.Lock()
		defer mu.Unlock()
		for i := len(seen) - 1; i >= 0; i-- {
			if seen[i].status == 0 && seen[i].path == resp.Request.URL.Path {
				seen[i].status = resp.StatusCode
				break
			}
		}
		return nil
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		var b struct {
			Tags []string `json:"tags"`
		}
		_ = json.Unmarshal(body, &b)
		mu.Lock()
		seen = append(seen, pd4Seen{path: r.URL.Path, tags: b.Tags})
		mu.Unlock()
		rp.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() []pd4Seen {
		mu.Lock()
		defer mu.Unlock()
		return append([]pd4Seen(nil), seen...)
	}
}

func pd4Kinds(tags []string, personal string) string {
	var k []string
	for _, tg := range tags {
		switch {
		case tg == usermemory.SharedTag:
			k = append(k, "shared")
		case tg == personal:
			k = append(k, "personal")
		case strings.HasPrefix(tg, usermemory.UserTagPrefix):
			k = append(k, "OTHER-PERSON")
		default:
			k = append(k, "other")
		}
	}
	return "[" + strings.Join(k, " ") + "]"
}

func TestPD4LiveGroupAndDMRecallAgainstHindsight(t *testing.T) {
	for _, tc := range []struct {
		name, conv, kind, want string
	}{
		{"group thread", "discord:g1/thread-pd4-live", "group", "[shared]"},
		{"attributed DM", "discord:dm-pd4-live", "dm", "[personal shared]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proxy, seen := pd4Proxy(t)
			r, spawn := startRigWithSpawnerCap(t, RouteSession, 0, func(c *Config) {
				c.UserMemoryRecall = true
				c.HindsightAPIURL = proxy
				c.UserMemoryRecallTimeout = 10 * time.Second
			})
			personal := usermemory.UserTag(r.g.ps.Hash("test:bnaylor"))
			r.adapter.inbox <- InboundMessage{Conversation: tc.conv, Kind: tc.kind, AuthorID: "1001", MessageID: "pd4-1", Text: "how is prod-east doing?"}
			env := sessionSubmission(t, r, spawn, 1)
			um, found := userMemoryOf(t, env)
			calls := seen()
			if len(calls) == 0 {
				t.Fatal("no request reached hindsight-api")
			}
			for _, c := range calls {
				got := pd4Kinds(c.tags, personal)
				t.Logf("%s: %s tags=%s hindsight-status=%d", tc.name, c.path, got, c.status)
				if !strings.HasSuffix(c.path, "/memories/recall") || got != tc.want || c.status != http.StatusOK {
					t.Errorf("request %s tags=%s status %d, want recall %s answered 200", c.path, got, c.status, tc.want)
				}
			}
			t.Logf("%s: part found=%v status=%s scope=%s items=%d", tc.name, found, um.Status, um.Scope, len(um.Items))
		})
	}
}
