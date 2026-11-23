package mcp

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/scrypster/muninndb/internal/auth"
)

// Regression (fork, 2026-11-23): processAndPushSSE dispatched tool calls on a
// detached context.Background() that dropped the caller's AuthContext, so
// handlers reading authFromContext(ctx) (the multi-vault `vaults` resolvers)
// saw an empty scope and skipped the per-vault key-scope check whenever the
// same token also had an SSE stream open (Claude Code / Pi streamable HTTP).
func TestStreamablePost_WithSSEOpen_EnforcesVaultsScope(t *testing.T) {
	store := newMockKeyStore(auth.APIKey{
		ID:     "scoped01",
		Vaults: []string{"agent-memory", "proj-*"},
		Mode:   auth.ModeFull,
	})
	srv := newAuthTestServer(store)
	// Simulate an open SSE stream for the same token.
	srv.sseSessions["sess-scope"] = &sseSession{
		ch:   make(chan []byte, 8),
		auth: AuthContext{Token: "mk_scoped01", Authorized: true, Scope: []string{"agent-memory", "proj-*"}, Mode: auth.ModeFull, IsAPIKey: true},
	}

	for _, tool := range []string{"muninn_remember", "muninn_recall"} {
		body := mkToolCallBody(tool, map[string]any{
			"vaults":  []any{"proj-x", "pi"}, // "pi" is outside the key's scope
			"concept": "x", "content": "y", "context": "x",
		})
		r := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(body))
		r.Header.Set("Authorization", "Bearer mk_scoped01")
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		srv.handleStreamablePost(w, r)

		var resp JSONRPCResponse
		if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
			t.Fatalf("%s: decode error: %v (body=%q)", tool, err, w.Body.String())
		}
		if resp.Error == nil || !strings.Contains(resp.Error.Message, "outside this key's scope") {
			t.Fatalf("%s: expected scope rejection on streamable+SSE path, got %+v", tool, resp)
		}
	}
}
