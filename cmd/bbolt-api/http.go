package main

import (
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"

	"example.com/redis-bbolt/internal/store"
)

const (
	maxRequestBodyBytes = 32 << 20 // 32 MiB
	maxResponseBytes    = 4 << 20  // 4 MiB per page / batch read
)

type HTTPConfig struct {
	Token  string
	NoAuth bool
}

type API struct {
	store  *store.Store
	token  string
	noAuth bool
}

type hashRequest struct {
	Hash *string `json:"hash"`
}

type fieldRequest struct {
	Hash  *string `json:"hash"`
	Field *string `json:"field"`
	Key   *string `json:"key"`
}

type getRequest struct {
	Hash   *string `json:"hash"`
	Field  *string `json:"field"`
	Key    *string `json:"key"`
	Base64 bool    `json:"base64"`
}

type putRequest struct {
	Hash  *string `json:"hash"`
	Field *string `json:"field"`
	Key   *string `json:"key"`
	Value *string `json:"value"`
}

type batchPutItem struct {
	Field *string `json:"field"`
	Key   *string `json:"key"`
	Value *string `json:"value"`
}

type batchPutRequest struct {
	Hash  *string        `json:"hash"`
	Items []batchPutItem `json:"items"`
}

type listRequest struct {
	Hash   *string `json:"hash"`
	Prefix string  `json:"prefix"`
	Limit  *int    `json:"limit"`
	Cursor string  `json:"cursor"`
	Base64 bool    `json:"base64"`
}

type queueRequest struct {
	Queue *string `json:"queue"`
}

type queuePushRequest struct {
	Queue *string `json:"queue"`
	Value *string `json:"value"`
}

type queueBatchPushRequest struct {
	Queue *string   `json:"queue"`
	Items []*string `json:"items"`
}

type queuePopRequest struct {
	Queue  *string `json:"queue"`
	Base64 bool    `json:"base64"`
}

type queueBatchReadRequest struct {
	Queue  *string `json:"queue"`
	Limit  *int    `json:"limit"`
	Base64 bool    `json:"base64"`
}

type queueDeleteRequest struct {
	Queue *string `json:"queue"`
	ID    *uint64 `json:"id"`
}

type queueBatchDeleteRequest struct {
	Queue *string   `json:"queue"`
	IDs   []*uint64 `json:"ids"`
}

type itemResponse struct {
	Field string `json:"field"`
	Value string `json:"value"`
}

type queueItemResponse struct {
	ID    uint64 `json:"id"`
	Value string `json:"value"`
}

func NewHTTPHandler(s *store.Store, cfg HTTPConfig) http.Handler {
	a := &API{
		store:  s,
		token:  cfg.Token,
		noAuth: cfg.NoAuth,
	}
	h := http.HandlerFunc(a.serveRoute)
	if a.noAuth {
		return h
	}
	return a.auth(h)
}

func (a *API) serveRoute(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/healthz":
		if r.Method != http.MethodPost && r.Method != http.MethodGet {
			writeMethodNotAllowed(w, "GET, POST")
			return
		}
		a.health(w, r)
	case "/v1/hash/exists":
		a.handlePost(w, r, a.hashExists)
	case "/v1/hash/count":
		a.handlePost(w, r, a.count)
	case "/v1/field/exists":
		a.handlePost(w, r, a.fieldExists)
	case "/v1/field/get":
		a.handlePost(w, r, a.get)
	case "/v1/field/put":
		a.handlePost(w, r, a.put)
	case "/v1/field/batch_put":
		a.handlePost(w, r, a.batchPut)
	case "/v1/field/delete":
		a.handlePost(w, r, a.delete)
	case "/v1/field/list":
		a.handlePost(w, r, a.list)
	case "/v1/queue/push":
		a.handlePost(w, r, a.queuePush)
	case "/v1/queue/batch_push":
		a.handlePost(w, r, a.queueBatchPush)
	case "/v1/queue/pop":
		a.handlePost(w, r, a.queuePop)
	case "/v1/queue/batch_pop":
		a.handlePost(w, r, a.queueBatchPop)
	case "/v1/queue/peek":
		a.handlePost(w, r, a.queuePeek)
	case "/v1/queue/rpeek":
		a.handlePost(w, r, a.queueRPeek)
	case "/v1/queue/delete":
		a.handlePost(w, r, a.queueDelete)
	case "/v1/queue/batch_delete":
		a.handlePost(w, r, a.queueBatchDelete)
	case "/v1/queue/len":
		a.handlePost(w, r, a.queueLen)
	case "/v1/queue/clear":
		a.handlePost(w, r, a.queueClear)
	default:
		writeError(w, http.StatusNotFound, "not found")
	}
}

func (a *API) handlePost(w http.ResponseWriter, r *http.Request, fn http.HandlerFunc) {
	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}
	fn(w, r)
}

func (a *API) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || a.token == "" || subtle.ConstantTimeCompare([]byte(got), []byte(a.token)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *API) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
	})
}

func (a *API) hashExists(w http.ResponseWriter, r *http.Request) {
	var req hashRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	hash, ok := requireHash(w, req.Hash)
	if !ok {
		return
	}
	exists, err := a.store.HasHash(hash)
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	if !exists {
		writeJSON(w, http.StatusOK, map[string]any{
			"code":   http.StatusOK,
			"status": false,
			"msg":    "hash not found",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
	})
}

func (a *API) count(w http.ResponseWriter, r *http.Request) {
	var req hashRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	hash, ok := requireHash(w, req.Hash)
	if !ok {
		return
	}
	count, err := a.store.Count(hash)
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
		"count":  count,
	})
}

func (a *API) fieldExists(w http.ResponseWriter, r *http.Request) {
	var req fieldRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	hash, ok := requireHash(w, req.Hash)
	if !ok {
		return
	}
	field, ok := requireField(w, req.Field, req.Key)
	if !ok {
		return
	}
	exists, err := a.store.Exists(hash, []byte(field))
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	if !exists {
		writeJSON(w, http.StatusOK, map[string]any{
			"code":   http.StatusOK,
			"status": false,
			"msg":    "field not found",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
	})
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	var req getRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	hash, ok := requireHash(w, req.Hash)
	if !ok {
		return
	}
	field, ok := requireField(w, req.Field, req.Key)
	if !ok {
		return
	}
	value, err := a.store.Get(hash, []byte(field))
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusOK, map[string]any{
			"code":   http.StatusOK,
			"status": false,
			"field":  field,
			"msg":    "field not found",
		})
		return
	}
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
		"field":  field,
		"value":  formatValue(value, req.Base64),
	})
}

func (a *API) put(w http.ResponseWriter, r *http.Request) {
	var req putRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	hash, ok := requireHash(w, req.Hash)
	if !ok {
		return
	}
	field, ok := requireField(w, req.Field, req.Key)
	if !ok {
		return
	}
	if req.Value == nil {
		writeError(w, http.StatusBadRequest, "value must be a string")
		return
	}
	if err := a.store.Put(hash, []byte(field), []byte(*req.Value)); err != nil {
		writeInternalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
	})
}

func (a *API) delete(w http.ResponseWriter, r *http.Request) {
	var req fieldRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	hash, ok := requireHash(w, req.Hash)
	if !ok {
		return
	}
	field, ok := requireField(w, req.Field, req.Key)
	if !ok {
		return
	}
	err := a.store.Delete(hash, []byte(field))
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusOK, map[string]any{
			"code":   http.StatusOK,
			"status": false,
			"msg":    "field not found",
		})
		return
	}
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
	})
}

func (a *API) list(w http.ResponseWriter, r *http.Request) {
	var req listRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	hash, ok := requireHash(w, req.Hash)
	if !ok {
		return
	}
	limit, ok := resolveLimit(w, req.Limit)
	if !ok {
		return
	}
	cursor, err := decodeCursor(req.Cursor)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	items, next, err := a.store.Scan(hash, []byte(req.Prefix), cursor, limit, maxResponseBytes)
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	resp := make([]itemResponse, 0, len(items))
	for _, item := range items {
		resp = append(resp, itemResponse{
			Field: string(item.Field),
			Value: formatValue(item.Value, req.Base64),
		})
	}
	nextCursor := ""
	if next != nil {
		nextCursor = encodeCursor(next)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":        http.StatusOK,
		"status":      true,
		"items":       resp,
		"next_cursor": nextCursor,
	})
}

func (a *API) batchPut(w http.ResponseWriter, r *http.Request) {
	var req batchPutRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	hash, ok := requireHash(w, req.Hash)
	if !ok {
		return
	}
	if len(req.Items) == 0 || len(req.Items) > 5000 {
		writeError(w, http.StatusBadRequest, "items must contain between 1 and 5000 entries")
		return
	}
	items := make([]store.KV, 0, len(req.Items))
	for _, item := range req.Items {
		field, ok := resolveField(item.Field, item.Key)
		if !ok {
			writeError(w, http.StatusBadRequest, "each item must set a non-empty field (or key), not both")
			return
		}
		if len(field) > store.MaxFieldNameLen {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("field exceeds maximum length of %d bytes", store.MaxFieldNameLen))
			return
		}
		if item.Value == nil {
			writeError(w, http.StatusBadRequest, "each item must set a string value")
			return
		}
		items = append(items, store.KV{Field: []byte(field), Value: []byte(*item.Value)})
	}
	if err := a.store.PutMany(hash, items); err != nil {
		writeInternalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
		"count":  len(items),
	})
}

func (a *API) queuePush(w http.ResponseWriter, r *http.Request) {
	var req queuePushRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	queue, ok := requireQueue(w, req.Queue)
	if !ok {
		return
	}
	if req.Value == nil {
		writeError(w, http.StatusBadRequest, "value must be a string")
		return
	}
	id, err := a.store.QueuePush(queue, []byte(*req.Value))
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
		"id":     id,
	})
}

func (a *API) queueBatchPush(w http.ResponseWriter, r *http.Request) {
	var req queueBatchPushRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	queue, ok := requireQueue(w, req.Queue)
	if !ok {
		return
	}
	if len(req.Items) == 0 || len(req.Items) > 5000 {
		writeError(w, http.StatusBadRequest, "items must contain between 1 and 5000 entries")
		return
	}
	values := make([][]byte, 0, len(req.Items))
	for _, item := range req.Items {
		if item == nil {
			writeError(w, http.StatusBadRequest, "each item must be a string")
			return
		}
		values = append(values, []byte(*item))
	}
	firstID, lastID, err := a.store.QueuePushMany(queue, values)
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":     http.StatusOK,
		"status":   true,
		"count":    len(values),
		"first_id": firstID,
		"last_id":  lastID,
	})
}

func (a *API) queuePop(w http.ResponseWriter, r *http.Request) {
	var req queuePopRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	queue, ok := requireQueue(w, req.Queue)
	if !ok {
		return
	}
	item, found, err := a.store.QueuePop(queue)
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	if !found {
		writeJSON(w, http.StatusOK, map[string]any{
			"code":   http.StatusOK,
			"status": false,
			"msg":    "queue is empty",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
		"id":     item.ID,
		"value":  formatValue(item.Value, req.Base64),
	})
}

func (a *API) queueBatchPop(w http.ResponseWriter, r *http.Request) {
	var req queueBatchReadRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	queue, ok := requireQueue(w, req.Queue)
	if !ok {
		return
	}
	limit, ok := resolveLimit(w, req.Limit)
	if !ok {
		return
	}
	items, err := a.store.QueuePopMany(queue, limit, maxResponseBytes)
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	resp := make([]queueItemResponse, 0, len(items))
	for _, item := range items {
		resp = append(resp, queueItemResponse{
			ID:    item.ID,
			Value: formatValue(item.Value, req.Base64),
		})
	}
	if len(resp) == 0 {
		writeJSON(w, http.StatusOK, map[string]any{
			"code":   http.StatusOK,
			"status": false,
			"count":  0,
			"items":  resp,
			"msg":    "queue is empty",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
		"count":  len(resp),
		"items":  resp,
	})
}

func (a *API) queuePeek(w http.ResponseWriter, r *http.Request) {
	a.handleQueuePeek(w, r, false)
}

func (a *API) queueRPeek(w http.ResponseWriter, r *http.Request) {
	a.handleQueuePeek(w, r, true)
}

func (a *API) handleQueuePeek(w http.ResponseWriter, r *http.Request, reverse bool) {
	var req queueBatchReadRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	queue, ok := requireQueue(w, req.Queue)
	if !ok {
		return
	}
	limit, ok := resolveLimit(w, req.Limit)
	if !ok {
		return
	}
	var (
		items []store.QueueItem
		err   error
	)
	if reverse {
		items, err = a.store.QueueRPeek(queue, limit, maxResponseBytes)
	} else {
		items, err = a.store.QueuePeek(queue, limit, maxResponseBytes)
	}
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	resp := make([]queueItemResponse, 0, len(items))
	for _, item := range items {
		resp = append(resp, queueItemResponse{
			ID:    item.ID,
			Value: formatValue(item.Value, req.Base64),
		})
	}
	if len(resp) == 0 {
		writeJSON(w, http.StatusOK, map[string]any{
			"code":   http.StatusOK,
			"status": false,
			"count":  0,
			"items":  resp,
			"msg":    "queue is empty",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
		"count":  len(resp),
		"items":  resp,
	})
}

func (a *API) queueDelete(w http.ResponseWriter, r *http.Request) {
	var req queueDeleteRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	queue, ok := requireQueue(w, req.Queue)
	if !ok {
		return
	}
	if req.ID == nil || *req.ID == 0 {
		writeError(w, http.StatusBadRequest, "id must be a positive integer")
		return
	}
	found, err := a.store.QueueDelete(queue, *req.ID)
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	if !found {
		writeJSON(w, http.StatusOK, map[string]any{
			"code":   http.StatusOK,
			"status": false,
			"id":     *req.ID,
			"msg":    "item not found",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
		"id":     *req.ID,
	})
}

func (a *API) queueBatchDelete(w http.ResponseWriter, r *http.Request) {
	var req queueBatchDeleteRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	queue, ok := requireQueue(w, req.Queue)
	if !ok {
		return
	}
	if len(req.IDs) == 0 || len(req.IDs) > 5000 {
		writeError(w, http.StatusBadRequest, "ids must contain between 1 and 5000 entries")
		return
	}
	ids := make([]uint64, 0, len(req.IDs))
	for _, id := range req.IDs {
		if id == nil || *id == 0 {
			writeError(w, http.StatusBadRequest, "each id must be a positive integer")
			return
		}
		ids = append(ids, *id)
	}
	deleted, err := a.store.QueueDeleteMany(queue, ids)
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	if deleted == 0 {
		writeJSON(w, http.StatusOK, map[string]any{
			"code":   http.StatusOK,
			"status": false,
			"count":  0,
			"msg":    "no items found",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
		"count":  deleted,
	})
}

func (a *API) queueLen(w http.ResponseWriter, r *http.Request) {
	var req queueRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	queue, ok := requireQueue(w, req.Queue)
	if !ok {
		return
	}
	count, err := a.store.QueueLen(queue)
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
		"count":  count,
	})
}

func (a *API) queueClear(w http.ResponseWriter, r *http.Request) {
	var req queueRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	queue, ok := requireQueue(w, req.Queue)
	if !ok {
		return
	}
	if err := a.store.QueueClear(queue); err != nil {
		writeInternalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":   http.StatusOK,
		"status": true,
	})
}

func requireHash(w http.ResponseWriter, hash *string) (string, bool) {
	if hash == nil || *hash == "" {
		writeError(w, http.StatusBadRequest, "hash must be a non-empty string")
		return "", false
	}
	if len(*hash) > store.MaxHashNameLen {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("hash exceeds maximum length of %d bytes", store.MaxHashNameLen))
		return "", false
	}
	return *hash, true
}

func requireQueue(w http.ResponseWriter, queue *string) (string, bool) {
	if queue == nil || *queue == "" {
		writeError(w, http.StatusBadRequest, "queue must be a non-empty string")
		return "", false
	}
	if len(*queue) > store.MaxQueueNameLen {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("queue exceeds maximum length of %d bytes", store.MaxQueueNameLen))
		return "", false
	}
	return *queue, true
}

func resolveField(field, key *string) (string, bool) {
	if (field == nil) == (key == nil) {
		return "", false
	}
	var chosen string
	if field != nil {
		chosen = *field
	} else {
		chosen = *key
	}
	if chosen == "" {
		return "", false
	}
	return chosen, true
}

func requireField(w http.ResponseWriter, field, key *string) (string, bool) {
	chosen, ok := resolveField(field, key)
	if !ok {
		writeError(w, http.StatusBadRequest, "set a non-empty field (or key), not both")
		return "", false
	}
	if len(chosen) > store.MaxFieldNameLen {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("field exceeds maximum length of %d bytes", store.MaxFieldNameLen))
		return "", false
	}
	return chosen, true
}

func resolveLimit(w http.ResponseWriter, raw *int) (int, bool) {
	if raw == nil {
		return 100, true
	}
	if *raw < 1 || *raw > 5000 {
		writeError(w, http.StatusBadRequest, "limit must be between 1 and 5000")
		return 0, false
	}
	return *raw, true
}

func formatValue(value []byte, asBase64 bool) string {
	if asBase64 {
		return base64.StdEncoding.EncodeToString(value)
	}
	return string(value)
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	defer r.Body.Close()
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return false
		}
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return false
		}
		writeError(w, http.StatusBadRequest, "invalid JSON body: unexpected trailing data")
		return false
	}
	return true
}

func encodeCursor(field []byte) string {
	return "c" + base64.RawURLEncoding.EncodeToString(field)
}

func decodeCursor(s string) ([]byte, error) {
	if len(s) == 0 {
		return nil, nil
	}
	if s[0] != 'c' {
		return nil, fmt.Errorf("invalid cursor")
	}
	b, err := base64.RawURLEncoding.DecodeString(s[1:])
	if err != nil {
		return nil, fmt.Errorf("invalid cursor: %w", err)
	}
	return b, nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{
		"code":   status,
		"status": false,
		"msg":    msg,
	})
}

func writeMethodNotAllowed(w http.ResponseWriter, allow string) {
	w.Header().Set("Allow", allow)
	writeError(w, http.StatusMethodNotAllowed, "method not allowed")
}

func writeInternalError(w http.ResponseWriter, r *http.Request, err error) {
	log.Printf("HTTP %s %s internal error: %v", r.Method, r.URL.Path, err)
	writeError(w, http.StatusInternalServerError, "internal server error")
}
