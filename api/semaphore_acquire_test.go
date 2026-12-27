// Copyright (c) HashiCorp, Inc.
// SPDX-License-Identifier: MPL-2.0

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// semaphoreFakeConsul is a small in-memory Consul HTTP API for the semaphore
// tests. It implements the session, KV and transaction endpoints used by
// Semaphore.Acquire and Release, so the tests do not need a consul binary.
type semaphoreFakeConsul struct {
	mu        sync.Mutex
	index     uint64
	notify    chan struct{}
	closed    chan struct{}
	closeOnce sync.Once

	sessions    map[string]*semaphoreFakeSession
	nextSession int
	kv          map[string]*KVPair
}

type semaphoreFakeSession struct {
	ID       string
	Name     string
	TTL      string
	Behavior string
}

func newSemaphoreFakeConsul(t *testing.T) (*semaphoreFakeConsul, *Client) {
	t.Helper()
	f := &semaphoreFakeConsul{
		notify:   make(chan struct{}),
		closed:   make(chan struct{}),
		sessions: make(map[string]*semaphoreFakeSession),
		kv:       make(map[string]*KVPair),
	}
	ts := httptest.NewServer(f)
	t.Cleanup(func() {
		f.closeOnce.Do(func() { close(f.closed) })
		ts.Close()
	})

	cfg := DefaultConfig()
	cfg.Address = ts.URL
	c, err := NewClient(cfg)
	require.NoError(t, err)
	return f, c
}

func (f *semaphoreFakeConsul) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodPut && r.URL.Path == "/v1/session/create":
		f.handleSessionCreate(w, r)
	case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/session/destroy/"):
		f.handleSessionDestroy(w, r)
	case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/session/renew/"):
		f.handleSessionRenew(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/kv/"):
		f.handleKVGet(w, r)
	case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/kv/"):
		f.handleKVPut(w, r)
	case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/kv/"):
		f.handleKVDelete(w, r)
	case r.Method == http.MethodPut && r.URL.Path == "/v1/txn":
		f.handleTxn(w, r)
	default:
		http.Error(w, "unexpected request "+r.Method+" "+r.URL.Path, http.StatusNotFound)
	}
}

func (f *semaphoreFakeConsul) bumpLocked() {
	f.index++
	close(f.notify)
	f.notify = make(chan struct{})
}

func (f *semaphoreFakeConsul) nextIndexLocked() uint64 {
	f.bumpLocked()
	return f.index
}

func (f *semaphoreFakeConsul) cloneKVPairLocked(p *KVPair) *KVPair {
	if p == nil {
		return nil
	}
	clone := *p
	clone.Value = append([]byte(nil), p.Value...)
	return &clone
}

func (f *semaphoreFakeConsul) setKVPairLocked(key string, value []byte, flags uint64, session string) {
	existing, ok := f.kv[key]
	idx := f.nextIndexLocked()
	pair := &KVPair{
		Key:         key,
		Value:       append([]byte(nil), value...),
		Flags:       flags,
		Session:     session,
		ModifyIndex: idx,
	}
	if ok {
		pair.CreateIndex = existing.CreateIndex
		pair.LockIndex = existing.LockIndex
	} else {
		pair.CreateIndex = idx
	}
	f.kv[key] = pair
}

func (f *semaphoreFakeConsul) handleSessionCreate(w http.ResponseWriter, r *http.Request) {
	var body map[string]interface{}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil && err != io.EOF {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextSession++
	id := fmt.Sprintf("session-%d", f.nextSession)
	sess := &semaphoreFakeSession{ID: id}
	if v, ok := body["Name"].(string); ok {
		sess.Name = v
	}
	if v, ok := body["TTL"].(string); ok {
		sess.TTL = v
	}
	if v, ok := body["Behavior"].(string); ok {
		sess.Behavior = v
	}
	f.sessions[id] = sess
	_ = json.NewEncoder(w).Encode(map[string]string{"ID": id})
}

func (f *semaphoreFakeConsul) handleSessionDestroy(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/session/destroy/")
	f.mu.Lock()
	defer f.mu.Unlock()
	sess := f.sessions[id]
	delete(f.sessions, id)
	changed := false
	for key, pair := range f.kv {
		if pair.Session != id {
			continue
		}
		if sess != nil && sess.Behavior == SessionBehaviorDelete {
			delete(f.kv, key)
		} else {
			clone := f.cloneKVPairLocked(pair)
			clone.Session = ""
			f.kv[key] = clone
		}
		changed = true
	}
	if changed {
		f.bumpLocked()
	}
	_, _ = w.Write([]byte("true"))
}

func (f *semaphoreFakeConsul) handleSessionRenew(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/session/renew/")
	f.mu.Lock()
	defer f.mu.Unlock()
	sess := f.sessions[id]
	if sess == nil {
		http.Error(w, "session not found", http.StatusNotFound)
		return
	}
	_ = json.NewEncoder(w).Encode([]*SessionEntry{{
		ID:       sess.ID,
		Name:     sess.Name,
		TTL:      sess.TTL,
		Behavior: sess.Behavior,
	}})
}

func (f *semaphoreFakeConsul) handleKVGet(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if idxStr := q.Get("index"); idxStr != "" {
		if idx, err := strconv.ParseUint(idxStr, 10, 64); err == nil && idx > 0 {
			wait, err := time.ParseDuration(q.Get("wait"))
			if err != nil || wait <= 0 {
				wait = 250 * time.Millisecond
			}
			f.waitForIndex(r.Context(), idx, wait)
		}
	}

	key := strings.TrimPrefix(r.URL.Path, "/v1/kv/")
	recurse := q.Has("recurse")

	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("X-Consul-Index", strconv.FormatUint(f.index, 10))
	w.Header().Set("X-Consul-KnownLeader", "true")
	w.Header().Set("X-Consul-LastContact", "0")

	out := make([]*KVPair, 0)
	if recurse {
		keys := make([]string, 0)
		for k := range f.kv {
			if strings.HasPrefix(k, key) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			out = append(out, f.cloneKVPairLocked(f.kv[k]))
		}
	} else {
		pair, ok := f.kv[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		out = append(out, f.cloneKVPairLocked(pair))
	}
	_ = json.NewEncoder(w).Encode(out)
}

func (f *semaphoreFakeConsul) waitForIndex(ctx context.Context, idx uint64, wait time.Duration) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		f.mu.Lock()
		if f.index > idx {
			f.mu.Unlock()
			return
		}
		ch := f.notify
		f.mu.Unlock()
		select {
		case <-ch:
		case <-timer.C:
			return
		case <-ctx.Done():
			return
		case <-f.closed:
			return
		}
	}
}

func (f *semaphoreFakeConsul) handleKVPut(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/v1/kv/")
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	q := r.URL.Query()
	var flags uint64
	if v := q.Get("flags"); v != "" {
		if parsed, err := strconv.ParseUint(v, 10, 64); err == nil {
			flags = parsed
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	switch {
	case q.Has("acquire"):
		sess := q.Get("acquire")
		if _, ok := f.sessions[sess]; !ok {
			http.Error(w, "invalid session", http.StatusInternalServerError)
			return
		}
		if existing, ok := f.kv[key]; ok && existing.Session != "" && existing.Session != sess {
			_, _ = w.Write([]byte("false"))
			return
		}
		f.setKVPairLocked(key, body, flags, sess)
		_, _ = w.Write([]byte("true"))

	case q.Has("release"):
		sess := q.Get("release")
		existing, ok := f.kv[key]
		if !ok || existing.Session != sess {
			_, _ = w.Write([]byte("false"))
			return
		}
		clone := f.cloneKVPairLocked(existing)
		clone.Value = append([]byte(nil), body...)
		clone.Flags = flags
		clone.Session = ""
		clone.ModifyIndex = f.nextIndexLocked()
		f.kv[key] = clone
		_, _ = w.Write([]byte("true"))

	case q.Has("cas"):
		cas, err := strconv.ParseUint(q.Get("cas"), 10, 64)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		existing, ok := f.kv[key]
		var existingIdx uint64
		if ok {
			existingIdx = existing.ModifyIndex
		}
		if existingIdx != cas {
			_, _ = w.Write([]byte("false"))
			return
		}
		idx := f.nextIndexLocked()
		pair := &KVPair{
			Key:         key,
			Value:       append([]byte(nil), body...),
			Flags:       flags,
			ModifyIndex: idx,
		}
		if ok {
			pair.CreateIndex = existing.CreateIndex
			pair.LockIndex = existing.LockIndex
		} else {
			pair.CreateIndex = idx
		}
		f.kv[key] = pair
		_, _ = w.Write([]byte("true"))

	default:
		f.setKVPairLocked(key, body, flags, "")
		_, _ = w.Write([]byte("true"))
	}
}

func (f *semaphoreFakeConsul) handleKVDelete(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/v1/kv/")
	q := r.URL.Query()

	f.mu.Lock()
	defer f.mu.Unlock()

	if q.Has("recurse") {
		changed := false
		for k := range f.kv {
			if strings.HasPrefix(k, key) {
				delete(f.kv, k)
				changed = true
			}
		}
		if changed {
			f.bumpLocked()
		}
		_, _ = w.Write([]byte("true"))
		return
	}

	if v := q.Get("cas"); v != "" {
		cas, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		existing, ok := f.kv[key]
		if !ok || existing.ModifyIndex != cas {
			_, _ = w.Write([]byte("false"))
			return
		}
	}

	if _, ok := f.kv[key]; ok {
		delete(f.kv, key)
		f.bumpLocked()
	}
	_, _ = w.Write([]byte("true"))
}

func (f *semaphoreFakeConsul) handleTxn(w http.ResponseWriter, r *http.Request) {
	var ops TxnOps
	if err := json.NewDecoder(r.Body).Decode(&ops); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	txnErrors := make(TxnErrors, 0)
	for i, op := range ops {
		if op == nil || op.KV == nil {
			txnErrors = append(txnErrors, &TxnError{OpIndex: i, What: "unsupported operation"})
			continue
		}
		kvOp := op.KV
		switch kvOp.Verb {
		case KVCheckSession:
			entry, ok := f.kv[kvOp.Key]
			switch {
			case !ok:
				txnErrors = append(txnErrors, &TxnError{OpIndex: i, What: fmt.Sprintf("failed to check session, key %q doesn't exist", kvOp.Key)})
			case entry.Session != kvOp.Session:
				txnErrors = append(txnErrors, &TxnError{OpIndex: i, What: fmt.Sprintf("failed session check for key %q, current session %q != %q", kvOp.Key, entry.Session, kvOp.Session)})
			}
		case KVCAS:
			entry, ok := f.kv[kvOp.Key]
			var existingIdx uint64
			if ok {
				existingIdx = entry.ModifyIndex
			}
			if existingIdx != kvOp.Index {
				txnErrors = append(txnErrors, &TxnError{OpIndex: i, What: fmt.Sprintf("failed to set key %q, index is stale", kvOp.Key)})
			}
		default:
			txnErrors = append(txnErrors, &TxnError{OpIndex: i, What: fmt.Sprintf("unsupported KV verb %q", kvOp.Verb)})
		}
	}

	if len(txnErrors) > 0 {
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(TxnResponse{Errors: txnErrors})
		return
	}

	for _, op := range ops {
		kvOp := op.KV
		if kvOp.Verb != KVCAS {
			continue
		}
		existing, ok := f.kv[kvOp.Key]
		idx := f.nextIndexLocked()
		pair := &KVPair{
			Key:         kvOp.Key,
			Value:       append([]byte(nil), kvOp.Value...),
			Flags:       kvOp.Flags,
			Session:     kvOp.Session,
			ModifyIndex: idx,
		}
		if ok {
			pair.CreateIndex = existing.CreateIndex
			pair.LockIndex = existing.LockIndex
		} else {
			pair.CreateIndex = idx
		}
		f.kv[kvOp.Key] = pair
	}

	_ = json.NewEncoder(w).Encode(TxnResponse{})
}

func (f *semaphoreFakeConsul) sessionIDByName(name string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, sess := range f.sessions {
		if sess.Name == name {
			return id
		}
	}
	return ""
}

func (f *semaphoreFakeConsul) hasKV(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.kv[key]
	return ok
}

func (f *semaphoreFakeConsul) lockHolders(key string) map[string]bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	holders := make(map[string]bool)
	pair, ok := f.kv[key]
	if !ok || len(pair.Value) == 0 {
		return holders
	}
	var lock semaphoreLock
	if err := json.Unmarshal(pair.Value, &lock); err != nil {
		return holders
	}
	for holder := range lock.Holders {
		holders[holder] = true
	}
	return holders
}

func TestAPI_SemaphoreAcquireSessionExpiredWhileWaiting(t *testing.T) {
	f, c := newSemaphoreFakeConsul(t)

	prefix := "test/semaphore/session-expired"
	holder, err := c.SemaphoreOpts(&SemaphoreOptions{
		Prefix:            prefix,
		Limit:             1,
		SessionName:       "holder",
		SessionTTL:        "20s",
		SemaphoreWaitTime: 100 * time.Millisecond,
	})
	require.NoError(t, err)
	holderCh, err := holder.Acquire(nil)
	require.NoError(t, err)
	require.NotNil(t, holderCh)

	waiter, err := c.SemaphoreOpts(&SemaphoreOptions{
		Prefix:            prefix,
		Limit:             1,
		SessionName:       "waiter",
		SessionTTL:        "20s",
		SemaphoreWaitTime: 100 * time.Millisecond,
	})
	require.NoError(t, err)

	type acquireResult struct {
		ch  <-chan struct{}
		err error
	}
	resultCh := make(chan acquireResult, 1)
	go func() {
		ch, err := waiter.Acquire(nil)
		resultCh <- acquireResult{ch: ch, err: err}
	}()

	// Wait until the waiter has made its contender entry and is blocked on
	// the held slot.
	var waiterSession string
	require.Eventually(t, func() bool {
		id := f.sessionIDByName("waiter")
		if id == "" || !f.hasKV(prefix+"/"+id) {
			return false
		}
		waiterSession = id
		return true
	}, 2*time.Second, 10*time.Millisecond)

	select {
	case res := <-resultCh:
		t.Fatalf("Acquire returned while the only slot was held: err=%v ch=%v", res.err, res.ch)
	default:
	}

	// End the waiter's session while it is waiting, then free the slot.
	_, err = c.Session().Destroy(waiterSession, nil)
	require.NoError(t, err)
	require.NoError(t, holder.Release())

	select {
	case res := <-resultCh:
		require.ErrorIs(t, res.err, ErrSessionExpired)
		require.Nil(t, res.ch)
	case <-time.After(2 * time.Second):
		t.Fatal("Acquire did not return after its session ended")
	}

	// The dead session must not have been added as a holder.
	holders := f.lockHolders(prefix + "/" + DefaultSemaphoreKey)
	require.NotContains(t, holders, waiterSession)
}
