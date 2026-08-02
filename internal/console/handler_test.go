package console

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHandlerRoutesAndHeaders(t *testing.T) {
	handler := NewHandler()
	tests := []struct {
		path, contentType, cache string
	}{
		{"/", "text/html; charset=utf-8", "no-store"},
		{"/assets/berth.css", "text/css; charset=utf-8", "no-store"},
		{"/assets/berth.js", "application/javascript; charset=utf-8", "no-store"},
	}
	for _, test := range tests {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, test.path, nil))
		if response.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d", test.path, response.Code)
		}
		if got := response.Header().Get("Content-Type"); got != test.contentType {
			t.Fatalf("GET %s Content-Type = %q, want %q", test.path, got, test.contentType)
		}
		if got := response.Header().Get("Cache-Control"); got != test.cache {
			t.Fatalf("GET %s Cache-Control = %q, want %q", test.path, got, test.cache)
		}
		if response.Header().Get("X-Content-Type-Options") != "nosniff" || response.Header().Get("Content-Security-Policy") == "" {
			t.Fatalf("GET %s lacks security headers", test.path)
		}
	}
}

func TestHandlerMethodsAndUnknownPaths(t *testing.T) {
	handler := NewHandler()
	for _, test := range []struct {
		method, path string
		status       int
	}{
		{http.MethodHead, "/", http.StatusOK}, {http.MethodPost, "/", http.StatusMethodNotAllowed},
		{http.MethodGet, "/missing", http.StatusNotFound}, {http.MethodGet, "/assets/nope.css", http.StatusNotFound},
		{http.MethodGet, "/assets/%2e%2e/index.html", http.StatusNotFound},
	} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(test.method, test.path, nil))
		if response.Code != test.status {
			t.Errorf("%s %s status = %d, want %d", test.method, test.path, response.Code, test.status)
		}
	}
	head := httptest.NewRecorder()
	handler.ServeHTTP(head, httptest.NewRequest(http.MethodHead, "/", nil))
	if head.Body.Len() != 0 || head.Header().Get("Content-Length") == "" {
		t.Fatalf("HEAD response body/length = %q/%q", head.Body.String(), head.Header().Get("Content-Length"))
	}
}

func TestEmbeddedConsolePublicContract(t *testing.T) {
	index := loadAsset("assets/index.html", "").body
	javascript := loadAsset("assets/berth.js", "").body
	copy := string(index) + string(javascript)
	for _, required := range []string{"Drop the ack", "Kill pod-0", "Replay journal", "placement, player-seat capacity, fencing, and recovery", "No gameplay or client simulation"} {
		if !strings.Contains(copy, required) {
			t.Errorf("embedded copy is missing %q", required)
		}
	}
	for _, forbidden := range []string{"inner" + "HTML", "http://", "https://", "PENDING_" + "BASELINE"} {
		if strings.Contains(copy, forbidden) {
			t.Errorf("embedded copy contains forbidden pattern %q", forbidden)
		}
	}
	if !strings.Contains(string(javascript), "/api/v1/state") || !strings.Contains(string(javascript), "/api/v1/stream") || !strings.Contains(string(javascript), "/api/v1/journal") {
		t.Error("console does not use the required real API routes")
	}
	for _, required := range []string{
		"Return to head", "let liveHead;", "let displayedHead;", "let viewingHistorical = false;", "let historicalLoadActive = false;", "let historicalLoadGeneration = 0;",
		"let mutationInFlight = false;", "let mutationRefreshPending = false;", "let mutationRecoveryTimer;", "const mutationHeadTimeout = 2000;", "const mutationPending",
		"mutationInFlight = true;\n    mutationRefreshPending = false;\n    mutationExpectation = {",
		"mutationRefreshPending = false;\n    mutationInFlight = false;\n    mutationExpectation = undefined;\n    renderLiveState(state, \"LIVE\")",
		"failure.status = response.status", "function mutationExpectationSatisfied(state, expectation, source)", "version <= beforeVersion", "version < acknowledgedVersion", "epoch > beforeEpoch",
		"function reconcileMutationHead(generation)", "new AbortController()", "refresh.controller.abort(); }, mutationHeadTimeout)", "function scheduleMutationRecovery(generation)",
		"the submission outcome is ambiguous", "mutation controls remain locked while retrying", "Authoritative state is current; timeline refresh failed",
		"beforeVersion: liveHead.version", "beforeEpoch: pod.epoch", "mutationExpectation.acknowledgedVersion = response.version", "error.status >= 400 && error.status < 500",
		"finishMutationRecovery(state, generation, \"head\")", "finishMutationRecovery(state, generation, \"state event\")",
		"const canMutate", "!historicalLoadActive", "function renderHistoricalState", "function returnToHead",
		"const loadGeneration = ++historicalLoadGeneration", "historicalLoadActive = true", "if (loadGeneration === historicalLoadGeneration)", "Live view restored.",
		"async function restoreHead(successMessage)", "const generation = ++historicalLoadGeneration", "if (generation !== historicalLoadGeneration) return false", "Historical view remains read-only; retry is available.",
		"await restoreHead(\"Playback skipped; showing published head.\")",
		"const state = await api(\"/api/v1/state\");\n        if (generation !== playbackGeneration) return;\n        renderLiveState(state, \"HEAD\");\n        if (generation !== playbackGeneration) return;",
		"addEventListener(\"state\"", "state.version !== liveHead.version", "scheduleJournalRefresh()",
		"journalRefreshQueued", "journalRefreshTimer", "const journalPollInterval = 1500", "function stopJournalRefresh",
		"function scheduleJournalRefresh(delay = journalPollInterval)", "if (journalRefresh || journalRefreshTimer)", "if (canRefreshLiveJournal()) scheduleJournalRefresh(refreshAgain ? 100 : journalPollInterval)",
		"recordLabel(record)", "function findDropPair()", "function reserveWaterfall(session)", "const generation = reserveWaterfall(command.session_name)",
		"loadWaterfall(command.session_name, generation)", "generation !== waterfallGeneration || session !== selectedSession",
		"Requires the canonical dropped-ack incident metadata.", "Canonical dropped-ack incident metadata is not available; showing head state.",
		"removeAttribute(\"title\")", "disableAllControls()", "server capacity line remained unchanged: zero additional seats", "server capacity lines differ",
	} {
		if !strings.Contains(string(javascript), required) {
			t.Errorf("console is missing lifecycle guard %q", required)
		}
	}
	if strings.Contains(string(javascript), "function metadata(") {
		t.Error("dropped-ack detection must not treat note metadata as incident evidence")
	}
	for _, obsolete := range []string{"function hasStableBeat", "function hasDistinctBeats", "const accepted = new Map()"} {
		if strings.Contains(string(javascript), obsolete) {
			t.Errorf("P6 must not infer canonical incident metadata through %q", obsolete)
		}
	}
	for _, unsafe := range []string{"await loadHead(\"HEAD\")", "Crash command failed", "return finishMutationRecovery(state"} {
		if strings.Contains(string(javascript), unsafe) {
			t.Errorf("console retains unsafe runtime wording or transition %q", unsafe)
		}
	}
	for _, required := range []string{
		"allocation-ack-lost", "allocation-retry-replayed", "function findDropPair()", "function refreshDropPair()",
		"matches.length !== 1", "firstCommand.kind !== \"allocate\"", "firstResult.accepted", "firstResult.replayed",
		"firstCommand.session_name !== secondCommand.session_name", "firstCommand.key !== secondCommand.key",
		"BigInt(first.submission.sequence) >= BigInt(second.submission.sequence)", "/api/v1/state?at=${encodeURIComponent(record.result.version)}",
		"async function renderTimeline()", "await refreshDropPair();", "await renderTimeline();",
	} {
		if !strings.Contains(string(javascript), required) {
			t.Errorf("P7 dropped-ack discovery is missing %q", required)
		}
	}
	if !strings.Contains(string(javascript), "isFrozenMode() || historicalLoadActive || playbackActive") {
		t.Error("frozen, historical-loading, and playback views must disable interactive controls")
	}
	if strings.Contains(string(javascript), "${record.submission.sequence} /") {
		t.Error("timeline record label repeats the dedicated sequence column")
	}
}
