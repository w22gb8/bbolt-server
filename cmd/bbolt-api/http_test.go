package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/redis-bbolt/internal/store"
)

func postJSON(handler http.Handler, path, body, authHeader string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func decodeMap(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q; want application/json, body=%s", ct, rec.Body.String())
	}
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("invalid JSON response %q: %v", rec.Body.String(), err)
	}
	if int(m["code"].(float64)) != rec.Code {
		t.Fatalf("JSON code = %v; want HTTP status %d", m["code"], rec.Code)
	}
	status, ok := m["status"].(bool)
	if !ok {
		t.Fatalf("JSON status missing or not bool: %v", m)
	}
	if status {
		if _, hasMsg := m["msg"]; hasMsg {
			t.Fatalf("successful response (status=true) must not include msg: %v", m)
		}
	} else {
		msg, ok := m["msg"].(string)
		if !ok || msg == "" {
			t.Fatalf("failed response (status=false) must include non-empty msg: %v", m)
		}
	}
	return m
}

func TestHTTPAuthAndErrorJSON(t *testing.T) {
	s, err := store.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := NewHTTPHandler(s, HTTPConfig{Token: "secret"})

	// Healthz works without auth (both POST and GET).
	for _, method := range []string{http.MethodPost, http.MethodGet} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(method, "/healthz", nil))
		m := decodeMap(t, rec)
		if rec.Code != http.StatusOK || m["status"] != true {
			t.Fatalf("%s /healthz = %d %v", method, rec.Code, m)
		}
	}

	// Wrong method on /healthz returns JSON 405.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/healthz", nil))
	m := decodeMap(t, rec)
	if rec.Code != http.StatusMethodNotAllowed || m["status"] != false || m["msg"] == "" {
		t.Fatalf("DELETE /healthz = %d %v", rec.Code, m)
	}

	// Missing Authorization header must return JSON 401.
	unauth := postJSON(handler, "/v1/field/put", `{"hash":"key","field":"f1","value":"v1"}`, "")
	m = decodeMap(t, unauth)
	if unauth.Code != http.StatusUnauthorized || m["status"] != false {
		t.Fatalf("unauthorized = %d %v", unauth.Code, m)
	}

	// Token without "Bearer " prefix must return JSON 401.
	noPrefix := postJSON(handler, "/v1/hash/count", `{"hash":"key"}`, "secret")
	m = decodeMap(t, noPrefix)
	if noPrefix.Code != http.StatusUnauthorized || m["status"] != false {
		t.Fatalf("token without Bearer prefix = %d %v", noPrefix.Code, m)
	}

	// Non-POST method on API endpoint returns JSON 405.
	getReq := httptest.NewRequest(http.MethodGet, "/v1/field/get", nil)
	getReq.Header.Set("Authorization", "Bearer secret")
	getRec := httptest.NewRecorder()
	handler.ServeHTTP(getRec, getReq)
	m = decodeMap(t, getRec)
	if getRec.Code != http.StatusMethodNotAllowed || m["status"] != false || getRec.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("GET /v1/field/get = %d %v allow=%q", getRec.Code, m, getRec.Header().Get("Allow"))
	}

	// Unknown path returns JSON 404.
	notFoundRec := postJSON(handler, "/v1/no-such-route", `{}`, "Bearer secret")
	m = decodeMap(t, notFoundRec)
	if notFoundRec.Code != http.StatusNotFound || m["status"] != false {
		t.Fatalf("unknown route = %d %v", notFoundRec.Code, m)
	}
}

func TestHTTPFieldCRUDAndBase64Option(t *testing.T) {
	s, err := store.Open(filepath.Join(t.TempDir(), "crud.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := NewHTTPHandler(s, HTTPConfig{NoAuth: true})

	// Write raw binary bytes directly via store to verify hget base64=true lossless read.
	rawBin := []byte{0x00, 0x01, 0x02, 0xff, 0xfe}
	if err := s.Put("key", []byte("bin1"), rawBin); err != nil {
		t.Fatal(err)
	}

	// Put using "key" alias in JSON body.
	rec := postJSON(handler, "/v1/field/put", `{"hash":"key","key":"user001","value":"hello"}`, "")
	m := decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true {
		t.Fatalf("PUT = %d %v", rec.Code, m)
	}

	// Default get returns plain text.
	rec = postJSON(handler, "/v1/field/get", `{"hash":"key","key":"user001"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true || m["value"] != "hello" {
		t.Fatalf("GET plain = %d %v", rec.Code, m)
	}

	// Get with base64=true returns standard base64.
	rec = postJSON(handler, "/v1/field/get", `{"hash":"key","key":"user001","base64":true}`, "")
	m = decodeMap(t, rec)
	wantB64 := base64.StdEncoding.EncodeToString([]byte("hello"))
	if rec.Code != http.StatusOK || m["status"] != true || m["value"] != wantB64 {
		t.Fatalf("GET base64 = %d %v; want %q", rec.Code, m, wantB64)
	}

	// Get binary value with base64=true restores exact original bytes.
	rec = postJSON(handler, "/v1/field/get", `{"hash":"key","field":"bin1","base64":true}`, "")
	m = decodeMap(t, rec)
	wantBinB64 := base64.StdEncoding.EncodeToString(rawBin)
	if rec.Code != http.StatusOK || m["status"] != true || m["value"] != wantBinB64 {
		t.Fatalf("GET binary base64 = %d %v; want %q", rec.Code, m, wantBinB64)
	}

	// Missing field returns 200 with status=false and msg.
	rec = postJSON(handler, "/v1/field/get", `{"hash":"key","key":"missing"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != false || m["msg"] == "" {
		t.Fatalf("GET missing = %d %v", rec.Code, m)
	}
	if _, hasVal := m["value"]; hasVal {
		t.Fatalf("GET missing should not include value: %v", m)
	}

	// Delete existing -> status=true; delete again -> status=false.
	rec = postJSON(handler, "/v1/field/delete", `{"hash":"key","key":"user001"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true {
		t.Fatalf("DELETE existing = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/field/delete", `{"hash":"key","key":"user001"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != false || m["msg"] == "" {
		t.Fatalf("DELETE missing = %d %v", rec.Code, m)
	}
}

func TestHTTPExistsCountAndList(t *testing.T) {
	s, err := store.Open(filepath.Join(t.TempDir(), "exists.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := NewHTTPHandler(s, HTTPConfig{NoAuth: true})

	// Before writing.
	rec := postJSON(handler, "/v1/hash/exists", `{"hash":"key"}`, "")
	m := decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != false {
		t.Fatalf("hash exists before put = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/field/exists", `{"hash":"key","key":"u1"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != false {
		t.Fatalf("field exists before put = %d %v", rec.Code, m)
	}

	// Empty value still reports status=true and value="".
	rec = postJSON(handler, "/v1/field/put", `{"hash":"key","field":"u1","value":""}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true {
		t.Fatalf("put empty value = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/field/get", `{"hash":"key","field":"u1"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true || m["value"] != "" {
		t.Fatalf("get empty value = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/hash/exists", `{"hash":"key"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true {
		t.Fatalf("hash exists after put = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/field/exists", `{"hash":"key","field":"u1"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true {
		t.Fatalf("field exists after put = %d %v", rec.Code, m)
	}

	// Batch put + count + paginated list (with base64 option).
	rec = postJSON(handler, "/v1/field/batch_put", `{"hash":"key","items":[{"field":"pre1","value":"a"},{"key":"pre2","value":"bc"}]}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true || int(m["count"].(float64)) != 2 {
		t.Fatalf("batch_put = %d %v", rec.Code, m)
	}

	rec = postJSON(handler, "/v1/hash/count", `{"hash":"key"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true || int(m["count"].(float64)) != 3 {
		t.Fatalf("count = %d %v", rec.Code, m)
	}

	rec = postJSON(handler, "/v1/field/list", `{"hash":"key","prefix":"pre","limit":1}`, "")
	_ = decodeMap(t, rec)
	var page1 struct {
		Code       int            `json:"code"`
		Status     bool           `json:"status"`
		Items      []itemResponse `json:"items"`
		NextCursor string         `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page1); err != nil {
		t.Fatal(err)
	}
	if !page1.Status || len(page1.Items) != 1 || page1.Items[0].Field != "pre1" || page1.Items[0].Value != "a" || page1.NextCursor == "" {
		t.Fatalf("list page 1 = %+v", page1)
	}

	rec = postJSON(handler, "/v1/field/list", `{"hash":"key","prefix":"pre","limit":1,"cursor":"`+page1.NextCursor+`","base64":true}`, "")
	_ = decodeMap(t, rec)
	var page2 struct {
		Code       int            `json:"code"`
		Status     bool           `json:"status"`
		Items      []itemResponse `json:"items"`
		NextCursor string         `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page2); err != nil {
		t.Fatal(err)
	}
	if !page2.Status || len(page2.Items) != 1 || page2.Items[0].Field != "pre2" || page2.Items[0].Value != base64.StdEncoding.EncodeToString([]byte("bc")) || page2.NextCursor != "" {
		t.Fatalf("list page 2 = %+v", page2)
	}
}

func TestHTTPQueueEndpoints(t *testing.T) {
	s, err := store.Open(filepath.Join(t.TempDir(), "q.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := NewHTTPHandler(s, HTTPConfig{NoAuth: true})

	// Empty queue pop / batch_pop / peek / len.
	rec := postJSON(handler, "/v1/queue/len", `{"queue":"jobs"}`, "")
	m := decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true || int(m["count"].(float64)) != 0 {
		t.Fatalf("queue/len empty = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/queue/pop", `{"queue":"jobs"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != false || m["msg"] == "" {
		t.Fatalf("queue/pop empty = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/queue/batch_pop", `{"queue":"jobs","limit":5}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != false || int(m["count"].(float64)) != 0 {
		t.Fatalf("queue/batch_pop empty = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/queue/peek", `{"queue":"jobs","limit":5}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != false || int(m["count"].(float64)) != 0 {
		t.Fatalf("queue/peek empty = %d %v", rec.Code, m)
	}

	// Push + batch_push.
	rec = postJSON(handler, "/v1/queue/push", `{"queue":"jobs","value":"t1"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true || uint64(m["id"].(float64)) != 1 {
		t.Fatalf("queue/push = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/queue/batch_push", `{"queue":"jobs","items":["t2","t3","t4"]}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true || int(m["count"].(float64)) != 3 || uint64(m["first_id"].(float64)) != 2 || uint64(m["last_id"].(float64)) != 4 {
		t.Fatalf("queue/batch_push = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/queue/len", `{"queue":"jobs"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true || int(m["count"].(float64)) != 4 {
		t.Fatalf("queue/len = %d %v", rec.Code, m)
	}

	// Peek with base64=true.
	rec = postJSON(handler, "/v1/queue/peek", `{"queue":"jobs","limit":1,"base64":true}`, "")
	_ = decodeMap(t, rec)
	var peekResp struct {
		Status bool                `json:"status"`
		Count  int                 `json:"count"`
		Items  []queueItemResponse `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &peekResp); err != nil {
		t.Fatal(err)
	}
	if !peekResp.Status || peekResp.Count != 1 || peekResp.Items[0].ID != 1 || peekResp.Items[0].Value != base64.StdEncoding.EncodeToString([]byte("t1")) {
		t.Fatalf("queue/peek = %+v", peekResp)
	}

	// Single pop.
	rec = postJSON(handler, "/v1/queue/pop", `{"queue":"jobs"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true || uint64(m["id"].(float64)) != 1 || m["value"] != "t1" {
		t.Fatalf("queue/pop = %d %v", rec.Code, m)
	}

	// Batch pop 2 items.
	rec = postJSON(handler, "/v1/queue/batch_pop", `{"queue":"jobs","limit":2}`, "")
	_ = decodeMap(t, rec)
	var popResp struct {
		Status bool                `json:"status"`
		Count  int                 `json:"count"`
		Items  []queueItemResponse `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &popResp); err != nil {
		t.Fatal(err)
	}
	if !popResp.Status || popResp.Count != 2 || popResp.Items[0].Value != "t2" || popResp.Items[1].Value != "t3" {
		t.Fatalf("queue/batch_pop = %+v", popResp)
	}

	// Clear remaining item.
	rec = postJSON(handler, "/v1/queue/clear", `{"queue":"jobs"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true {
		t.Fatalf("queue/clear = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/queue/len", `{"queue":"jobs"}`, "")
	m = decodeMap(t, rec)
	if rec.Code != http.StatusOK || m["status"] != true || int(m["count"].(float64)) != 0 {
		t.Fatalf("queue/len after clear = %d %v", rec.Code, m)
	}
}

func TestHTTPValidationAndKeyLimits(t *testing.T) {
	s, err := store.Open(filepath.Join(t.TempDir(), "val.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := NewHTTPHandler(s, HTTPConfig{NoAuth: true})

	tooLongHash := strings.Repeat("h", store.MaxHashNameLen+1)
	tooLongField := strings.Repeat("f", store.MaxFieldNameLen+1)
	tooLongQueue := strings.Repeat("q", store.MaxQueueNameLen+1)

	cases := []struct {
		name string
		path string
		body string
		want int
	}{
		{"missing hash", "/v1/field/put", `{"field":"u1","value":"v1"}`, http.StatusBadRequest},
		{"empty hash", "/v1/hash/count", `{"hash":""}`, http.StatusBadRequest},
		{"too long hash", "/v1/field/put", `{"hash":"` + tooLongHash + `","field":"u1","value":"v1"}`, http.StatusBadRequest},
		{"missing field and key", "/v1/field/put", `{"hash":"key","value":"v1"}`, http.StatusBadRequest},
		{"both field and key", "/v1/field/put", `{"hash":"key","field":"u1","key":"u1","value":"v1"}`, http.StatusBadRequest},
		{"empty field", "/v1/field/put", `{"hash":"key","field":"","value":"v1"}`, http.StatusBadRequest},
		{"too long field", "/v1/field/put", `{"hash":"key","field":"` + tooLongField + `","value":"v1"}`, http.StatusBadRequest},
		{"missing value", "/v1/field/put", `{"hash":"key","field":"u1"}`, http.StatusBadRequest},
		{"batch missing field", "/v1/field/batch_put", `{"hash":"key","items":[{"value":"v1"}]}`, http.StatusBadRequest},
		{"batch too long field", "/v1/field/batch_put", `{"hash":"key","items":[{"field":"` + tooLongField + `","value":"v1"}]}`, http.StatusBadRequest},
		{"batch missing value", "/v1/field/batch_put", `{"hash":"key","items":[{"field":"u1"}]}`, http.StatusBadRequest},
		{"batch empty items", "/v1/field/batch_put", `{"hash":"key","items":[]}`, http.StatusBadRequest},
		{"unknown JSON field", "/v1/field/put", `{"hash":"key","field":"u1","value":"v1","extra":1}`, http.StatusBadRequest},
		{"trailing JSON", "/v1/field/put", `{"hash":"key","field":"u1","value":"v1"}{"x":1}`, http.StatusBadRequest},
		{"invalid limit", "/v1/field/list", `{"hash":"key","limit":0}`, http.StatusBadRequest},
		{"invalid cursor", "/v1/field/list", `{"hash":"key","cursor":"bad"}`, http.StatusBadRequest},
		{"missing queue", "/v1/queue/push", `{"value":"v1"}`, http.StatusBadRequest},
		{"too long queue", "/v1/queue/push", `{"queue":"` + tooLongQueue + `","value":"v1"}`, http.StatusBadRequest},
		{"queue push missing value", "/v1/queue/push", `{"queue":"jobs"}`, http.StatusBadRequest},
		{"queue batch_push empty", "/v1/queue/batch_push", `{"queue":"jobs","items":[]}`, http.StatusBadRequest},
		{"queue batch_push null item", "/v1/queue/batch_push", `{"queue":"jobs","items":[null]}`, http.StatusBadRequest},
		{"queue batch_pop invalid limit", "/v1/queue/batch_pop", `{"queue":"jobs","limit":5001}`, http.StatusBadRequest},
		{"queue delete missing id", "/v1/queue/delete", `{"queue":"jobs"}`, http.StatusBadRequest},
		{"queue delete zero id", "/v1/queue/delete", `{"queue":"jobs","id":0}`, http.StatusBadRequest},
		{"queue delete negative id", "/v1/queue/delete", `{"queue":"jobs","id":-1}`, http.StatusBadRequest},
		{"queue batch_delete empty ids", "/v1/queue/batch_delete", `{"queue":"jobs","ids":[]}`, http.StatusBadRequest},
		{"queue batch_delete zero id", "/v1/queue/batch_delete", `{"queue":"jobs","ids":[1,0]}`, http.StatusBadRequest},
		{"queue batch_delete null id", "/v1/queue/batch_delete", `{"queue":"jobs","ids":[null]}`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		rec := postJSON(handler, tc.path, tc.body, "")
		m := decodeMap(t, rec)
		if rec.Code != tc.want || m["status"] != false || m["msg"] == "" {
			t.Fatalf("%s: status = %d, want %d, body=%v", tc.name, rec.Code, tc.want, m)
		}
	}

	// Exact max lengths must succeed.
	maxHash := strings.Repeat("h", store.MaxHashNameLen)
	maxField := strings.Repeat("f", store.MaxFieldNameLen)
	maxQueue := strings.Repeat("q", store.MaxQueueNameLen)
	if rec := postJSON(handler, "/v1/field/put", `{"hash":"`+maxHash+`","field":"`+maxField+`","value":"ok"}`, ""); rec.Code != http.StatusOK {
		t.Fatalf("exact max hash/field len = %d %s", rec.Code, rec.Body.String())
	}
	if rec := postJSON(handler, "/v1/queue/push", `{"queue":"`+maxQueue+`","value":"ok"}`, ""); rec.Code != http.StatusOK {
		t.Fatalf("exact max queue len = %d %s", rec.Code, rec.Body.String())
	}

	// Oversized request body (>32 MiB) must return JSON 413.
	oversized := `{"hash":"key","field":"big","value":"` + strings.Repeat("a", maxRequestBodyBytes) + `"}`
	rec := postJSON(handler, "/v1/field/put", oversized, "")
	m := decodeMap(t, rec)
	if rec.Code != http.StatusRequestEntityTooLarge || m["status"] != false {
		t.Fatalf("oversized body = %d %v; want 413", rec.Code, m)
	}
}

func TestParseServeConfig(t *testing.T) {
	// Neither token nor --no-auth must fail.
	if _, err := parseServeConfig(nil, ""); err == nil {
		t.Fatalf("expected error when neither token nor --no-auth is set")
	}

	// --no-auth overrides env API_TOKEN.
	cfg, err := parseServeConfig([]string{"--no-auth"}, "env-secret")
	if err != nil || !cfg.noAuth || cfg.token != "" {
		t.Fatalf("--no-auth with env token = %+v, %v", cfg, err)
	}

	// --no-auth together with explicit --token must fail.
	if _, err := parseServeConfig([]string{"--no-auth", "--token", "secret"}, ""); err == nil {
		t.Fatalf("expected error when --no-auth and --token are both set")
	}

	// Token via env works.
	cfg, err = parseServeConfig(nil, "env-secret")
	if err != nil || cfg.noAuth || cfg.token != "env-secret" {
		t.Fatalf("env token = %+v, %v", cfg, err)
	}

	// Extra positional arguments must fail.
	if _, err := parseServeConfig([]string{"--no-auth", "extra"}, ""); err == nil {
		t.Fatalf("expected error on positional args")
	}

	// Default batch-delay is store.DefaultMaxBatchDelay (1ms).
	if cfg.batchDelay != store.DefaultMaxBatchDelay {
		t.Fatalf("default batchDelay = %v; want %v", cfg.batchDelay, store.DefaultMaxBatchDelay)
	}

	// --batch-delay 0 enables direct write without waiting.
	cfg, err = parseServeConfig([]string{"--no-auth", "--batch-delay", "0"}, "")
	if err != nil || cfg.batchDelay != 0 {
		t.Fatalf("--batch-delay 0 = %+v, %v", cfg, err)
	}

	// Custom positive --batch-delay works.
	cfg, err = parseServeConfig([]string{"--no-auth", "--batch-delay", "5ms"}, "")
	if err != nil || cfg.batchDelay != 5*time.Millisecond {
		t.Fatalf("--batch-delay 5ms = %+v, %v", cfg, err)
	}

	// Negative --batch-delay must fail.
	if _, err := parseServeConfig([]string{"--no-auth", "--batch-delay", "-1ms"}, ""); err == nil {
		t.Fatalf("expected error on negative --batch-delay")
	}

	// -h returns flag.ErrHelp.
	if _, err := parseServeConfig([]string{"-h"}, ""); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("-h err = %v; want flag.ErrHelp", err)
	}
}

func TestHTTPDeleteLastFieldClearsHashAndResponseByteLimit(t *testing.T) {
	s, err := store.Open(filepath.Join(t.TempDir(), "edge.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := NewHTTPHandler(s, HTTPConfig{NoAuth: true})

	// 1. Deleting the last field in a hash makes /v1/hash/exists return status=false.
	rec := postJSON(handler, "/v1/field/put", `{"hash":"ephemeral","key":"only","value":"v"}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != true {
		t.Fatalf("put = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/hash/exists", `{"hash":"ephemeral"}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != true {
		t.Fatalf("hash/exists before delete = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/field/delete", `{"hash":"ephemeral","key":"only"}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != true {
		t.Fatalf("delete last field = %d %v", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/hash/exists", `{"hash":"ephemeral"}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != false {
		t.Fatalf("hash/exists after deleting last field = %d %v; want status=false", rec.Code, m)
	}
	rec = postJSON(handler, "/v1/hash/count", `{"hash":"ephemeral"}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || int(m["count"].(float64)) != 0 {
		t.Fatalf("hash/count after deleting last field = %d %v; want 0", rec.Code, m)
	}

	// 2. HTTP list/queue batch reads honor the 4 MiB response byte cap.
	chunk := []byte(strings.Repeat("x", 2<<20)) // 2 MiB each
	if err := s.PutMany("big", []store.KV{
		{Field: []byte("k1"), Value: chunk},
		{Field: []byte("k2"), Value: chunk},
		{Field: []byte("k3"), Value: chunk},
	}); err != nil {
		t.Fatal(err)
	}
	rec = postJSON(handler, "/v1/field/list", `{"hash":"big","limit":100}`, "")
	_ = decodeMap(t, rec)
	var listPage1 struct {
		Status     bool           `json:"status"`
		Items      []itemResponse `json:"items"`
		NextCursor string         `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listPage1); err != nil {
		t.Fatal(err)
	}
	// k1 (2 MiB + 2B) fits; k1+k2 exceeds 4 MiB so page 1 returns 1 item and a cursor.
	if !listPage1.Status || len(listPage1.Items) != 1 || listPage1.Items[0].Field != "k1" || listPage1.NextCursor == "" {
		t.Fatalf("list byte cap page1 = len=%d next=%q", len(listPage1.Items), listPage1.NextCursor)
	}

	if _, _, err := s.QueuePushMany("bigq", [][]byte{chunk, chunk, chunk}); err != nil {
		t.Fatal(err)
	}
	// 2 items = exactly 4 MiB -> fits; 3rd item exceeds 4 MiB -> stays in queue.
	rec = postJSON(handler, "/v1/queue/peek", `{"queue":"bigq","limit":100}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != true || int(m["count"].(float64)) != 2 {
		t.Fatalf("queue/peek byte cap = %d count=%v; want 2", rec.Code, m["count"])
	}
	rec = postJSON(handler, "/v1/queue/batch_pop", `{"queue":"bigq","limit":100}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != true || int(m["count"].(float64)) != 2 {
		t.Fatalf("queue/batch_pop byte cap = %d count=%v; want 2", rec.Code, m["count"])
	}
	rec = postJSON(handler, "/v1/queue/len", `{"queue":"bigq"}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || int(m["count"].(float64)) != 1 {
		t.Fatalf("queue/len remaining = %d count=%v; want 1", rec.Code, m["count"])
	}
}

func TestHTTPQueuePeekAndDeleteByID(t *testing.T) {
	s, err := store.Open(filepath.Join(t.TempDir(), "qdel_http.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := NewHTTPHandler(s, HTTPConfig{NoAuth: true})

	// Push 4 items (IDs 1..4).
	rec := postJSON(handler, "/v1/queue/batch_push", `{"queue":"jobs","items":["a","b","c","d"]}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != true || int(m["count"].(float64)) != 4 {
		t.Fatalf("batch_push = %d %v", rec.Code, m)
	}

	// Peek head 2 items.
	rec = postJSON(handler, "/v1/queue/peek", `{"queue":"jobs","limit":2}`, "")
	_ = decodeMap(t, rec)

	// Delete ID 1 via /v1/queue/delete.
	rec = postJSON(handler, "/v1/queue/delete", `{"queue":"jobs","id":1}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != true || uint64(m["id"].(float64)) != 1 {
		t.Fatalf("queue/delete(1) = %d %v", rec.Code, m)
	}

	// Deleting ID 1 again returns 200 with status=false and msg.
	rec = postJSON(handler, "/v1/queue/delete", `{"queue":"jobs","id":1}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != false || uint64(m["id"].(float64)) != 1 {
		t.Fatalf("queue/delete(1) missing = %d %v", rec.Code, m)
	}

	// Batch delete IDs 2, 4, 2 (dup), 99 (missing) -> count=2, status=true.
	rec = postJSON(handler, "/v1/queue/batch_delete", `{"queue":"jobs","ids":[2,4,2,99]}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != true || int(m["count"].(float64)) != 2 {
		t.Fatalf("queue/batch_delete = %d %v", rec.Code, m)
	}

	// Batch delete when none exist -> count=0, status=false, msg present.
	rec = postJSON(handler, "/v1/queue/batch_delete", `{"queue":"jobs","ids":[2,99]}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != false || int(m["count"].(float64)) != 0 {
		t.Fatalf("queue/batch_delete missing = %d %v", rec.Code, m)
	}

	// Only ID 3 ("c") should remain.
	rec = postJSON(handler, "/v1/queue/pop", `{"queue":"jobs"}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != true || uint64(m["id"].(float64)) != 3 || m["value"] != "c" {
		t.Fatalf("queue/pop remaining = %d %v", rec.Code, m)
	}
}

func TestHTTPQueueRPeek(t *testing.T) {
	s, err := store.OpenWithOptions(filepath.Join(t.TempDir(), "rpeek.db"), store.Options{MaxBatchDelay: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := NewHTTPHandler(s, HTTPConfig{NoAuth: true})

	// Empty queue rpeek returns status=false with msg.
	rec := postJSON(handler, "/v1/queue/rpeek", `{"queue":"jobs","limit":5}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != false || int(m["count"].(float64)) != 0 {
		t.Fatalf("queue/rpeek empty = %d %v", rec.Code, m)
	}

	// Push 4 items (IDs 1..4).
	rec = postJSON(handler, "/v1/queue/batch_push", `{"queue":"jobs","items":["t1","t2","t3","t4"]}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || m["status"] != true {
		t.Fatalf("batch_push = %d %v", rec.Code, m)
	}

	// RPeek tail 2 items with base64=false -> returns [ID 4 ("t4"), ID 3 ("t3")].
	rec = postJSON(handler, "/v1/queue/rpeek", `{"queue":"jobs","limit":2}`, "")
	_ = decodeMap(t, rec)
	var rpeekResp struct {
		Status bool                `json:"status"`
		Count  int                 `json:"count"`
		Items  []queueItemResponse `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &rpeekResp); err != nil {
		t.Fatal(err)
	}
	if !rpeekResp.Status || rpeekResp.Count != 2 || rpeekResp.Items[0].ID != 4 || rpeekResp.Items[0].Value != "t4" || rpeekResp.Items[1].ID != 3 || rpeekResp.Items[1].Value != "t3" {
		t.Fatalf("queue/rpeek = %+v", rpeekResp)
	}

	// RPeek with base64=true.
	rec = postJSON(handler, "/v1/queue/rpeek", `{"queue":"jobs","limit":1,"base64":true}`, "")
	_ = decodeMap(t, rec)
	var b64Resp struct {
		Status bool                `json:"status"`
		Count  int                 `json:"count"`
		Items  []queueItemResponse `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &b64Resp); err != nil {
		t.Fatal(err)
	}
	if !b64Resp.Status || b64Resp.Count != 1 || b64Resp.Items[0].ID != 4 || b64Resp.Items[0].Value != base64.StdEncoding.EncodeToString([]byte("t4")) {
		t.Fatalf("queue/rpeek base64 = %+v", b64Resp)
	}

	// Queue length must remain untouched (still 4).
	rec = postJSON(handler, "/v1/queue/len", `{"queue":"jobs"}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusOK || int(m["count"].(float64)) != 4 {
		t.Fatalf("queue/len after rpeek = %d %v; want 4", rec.Code, m)
	}

	// Invalid limit returns 400.
	rec = postJSON(handler, "/v1/queue/rpeek", `{"queue":"jobs","limit":0}`, "")
	if m := decodeMap(t, rec); rec.Code != http.StatusBadRequest || m["status"] != false {
		t.Fatalf("queue/rpeek invalid limit = %d %v", rec.Code, m)
	}
}
