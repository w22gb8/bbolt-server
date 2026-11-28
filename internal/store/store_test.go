package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func TestStoreEmptyAndPrefixPagination(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if exists, err := s.HasHash("hash"); err != nil || exists {
		t.Fatalf("HasHash(hash) before put = %v, %v; want false, nil", exists, err)
	}

	items := []KV{
		{Field: []byte(""), Value: []byte("")},
		{Field: []byte("pre-a"), Value: []byte("one")},
		{Field: []byte("pre-b"), Value: []byte("two")},
		{Field: []byte("z"), Value: []byte{0, 1, 2}},
	}
	if err := s.PutMany("hash", items); err != nil {
		t.Fatal(err)
	}
	if exists, err := s.HasHash("hash"); err != nil || !exists {
		t.Fatalf("HasHash(hash) after put = %v, %v; want true, nil", exists, err)
	}

	value, err := s.Get("hash", []byte(""))
	if err != nil || len(value) != 0 {
		t.Fatalf("empty field/value round trip: value=%v err=%v", value, err)
	}
	count, err := s.Count("hash")
	if err != nil || count != 4 {
		t.Fatalf("Count() = %d, %v; want 4, nil", count, err)
	}

	// Full scan starting from empty field cursor.
	firstPage, firstCursor, err := s.Scan("hash", nil, nil, 1, 0)
	if err != nil || len(firstPage) != 1 || len(firstPage[0].Field) != 0 || firstCursor == nil {
		t.Fatalf("empty field first page = %#v cursor=%#v err=%v", firstPage, firstCursor, err)
	}
	secondPage, _, err := s.Scan("hash", nil, firstCursor, 1, 0)
	if err != nil || len(secondPage) != 1 || string(secondPage[0].Field) != "pre-a" {
		t.Fatalf("after empty cursor = %#v err=%v", secondPage, err)
	}

	// Prefix scan.
	page1, cursor, err := s.Scan("hash", []byte("pre-"), nil, 1, 0)
	if err != nil || len(page1) != 1 || string(page1[0].Field) != "pre-a" || cursor == nil {
		t.Fatalf("first page = %#v cursor=%q err=%v", page1, cursor, err)
	}
	page2, next, err := s.Scan("hash", []byte("pre-"), cursor, 1, 0)
	if err != nil || len(page2) != 1 || string(page2[0].Field) != "pre-b" || next != nil {
		t.Fatalf("second page = %#v next=%q err=%v", page2, next, err)
	}
}

func TestStoreO1CountAndLegacyFallback(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "count.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Unrelated hash that must remain untouched when another hash is deleted.
	if err := s.Put("keep", []byte("x"), []byte("1")); err != nil {
		t.Fatal(err)
	}

	// Duplicate fields within PutMany must only count once.
	if err := s.PutMany("h1", []KV{
		{Field: []byte("a"), Value: []byte("1")},
		{Field: []byte("b"), Value: []byte("2")},
		{Field: []byte("a"), Value: []byte("3")},
	}); err != nil {
		t.Fatal(err)
	}
	if c, err := s.Count("h1"); err != nil || c != 2 {
		t.Fatalf("Count after PutMany with dup = %d, %v; want 2", c, err)
	}

	// Overwrite via Put should not increment count.
	if err := s.Put("h1", []byte("a"), []byte("4")); err != nil {
		t.Fatal(err)
	}
	if c, err := s.Count("h1"); err != nil || c != 2 {
		t.Fatalf("Count after overwrite Put = %d, %v; want 2", c, err)
	}

	// Delete missing key returns ErrNotFound and keeps count intact.
	if err := s.Delete("h1", []byte("missing")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Delete missing err = %v; want ErrNotFound", err)
	}
	if c, err := s.Count("h1"); err != nil || c != 2 {
		t.Fatalf("Count after missing Delete = %d, %v; want 2", c, err)
	}

	// Simulate legacy database without meta:counts bucket.
	if err := s.db.Update(func(tx *bolt.Tx) error {
		return tx.DeleteBucket(metaCountBucket)
	}); err != nil {
		t.Fatal(err)
	}
	if c, err := s.Count("h1"); err != nil || c != 2 {
		t.Fatalf("Count fallback on legacy DB = %d, %v; want 2", c, err)
	}

	// Subsequent write should backfill meta:counts accurately.
	if err := s.Put("h1", []byte("c"), []byte("5")); err != nil {
		t.Fatal(err)
	}
	if c, err := s.Count("h1"); err != nil || c != 3 {
		t.Fatalf("Count after backfill Put = %d, %v; want 3", c, err)
	}

	// Concurrent Put/Delete via db.Batch.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			f := []byte(fmt.Sprintf("k-%d", idx))
			if err := s.Put("h1", f, []byte("v")); err != nil {
				t.Errorf("concurrent Put: %v", err)
			}
			_ = s.Delete("h1", []byte("nonexistent"))
		}(i)
	}
	wg.Wait()
	if c, err := s.Count("h1"); err != nil || c != 19 {
		t.Fatalf("Count after concurrent Put = %d, %v; want 19", c, err)
	}

	if err := s.DeleteHash("h1"); err != nil {
		t.Fatal(err)
	}
	if exists, err := s.HasHash("h1"); err != nil || exists {
		t.Fatalf("HasHash(h1) after DeleteHash = %v, %v; want false, nil", exists, err)
	}
	// Unrelated hash must still be intact.
	if v, err := s.Get("keep", []byte("x")); err != nil || string(v) != "1" {
		t.Fatalf("unrelated hash keep = %q, %v; want 1, nil", v, err)
	}
}

func TestStoreReadOnlyAndForEachBatch(t *testing.T) {
	dir := t.TempDir()
	missingPath := filepath.Join(dir, "does-not-exist.db")
	if s, err := OpenReadOnly(missingPath); err == nil {
		s.Close()
		t.Fatalf("expected error opening nonexistent DB read-only")
	}
	if _, err := os.Stat(missingPath); !os.IsNotExist(err) {
		t.Fatalf("OpenReadOnly created missing file: stat err=%v", err)
	}

	dbPath := filepath.Join(dir, "batch.db")
	s, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PutMany("h", []KV{
		{Field: []byte("f1"), Value: []byte("v1")},
		{Field: []byte("f2"), Value: []byte("v2")},
		{Field: []byte("f3"), Value: []byte("v3")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	ro, err := OpenReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()

	if err := ro.CheckHashesExist([]string{"h"}); err != nil {
		t.Fatalf("CheckHashesExist(h) = %v; want nil", err)
	}
	if err := ro.CheckHashesExist([]string{"h", "missing"}); err == nil {
		t.Fatalf("CheckHashesExist with missing hash should fail")
	}

	batches := 0
	total := 0
	err = ro.ForEachBatch("h", 2, 0, func(batch []KV) error {
		batches++
		total += len(batch)
		return nil
	})
	if err != nil || batches != 2 || total != 3 {
		t.Fatalf("ForEachBatch = batches=%d total=%d err=%v; want 2, 3, nil", batches, total, err)
	}
	if err := ro.ForEachBatch("missing", 2, 0, func([]KV) error { return nil }); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ForEachBatch missing err = %v; want ErrNotFound", err)
	}
}

func TestStoreExists(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "exists.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if ok, err := s.Exists("h1", []byte("k1")); err != nil || ok {
		t.Fatalf("Exists on missing hash = %v, %v; want false, nil", ok, err)
	}
	if err := s.Put("h1", []byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := s.Put("h1", []byte("emptyVal"), []byte("")); err != nil {
		t.Fatal(err)
	}

	if ok, err := s.Exists("h1", []byte("k1")); err != nil || !ok {
		t.Fatalf("Exists(k1) = %v, %v; want true, nil", ok, err)
	}
	if ok, err := s.Exists("h1", []byte("emptyVal")); err != nil || !ok {
		t.Fatalf("Exists(emptyVal) = %v, %v; want true, nil", ok, err)
	}
	if ok, err := s.Exists("h1", []byte("missing")); err != nil || ok {
		t.Fatalf("Exists(missing) = %v, %v; want false, nil", ok, err)
	}

	if err := s.Delete("h1", []byte("k1")); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Exists("h1", []byte("k1")); err != nil || ok {
		t.Fatalf("Exists(k1) after Delete = %v, %v; want false, nil", ok, err)
	}
}

func TestStoreQueueFIFOAndConcurrency(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Empty queue checks.
	if n, err := s.QueueLen("jobs"); err != nil || n != 0 {
		t.Fatalf("QueueLen empty = %d, %v; want 0, nil", n, err)
	}
	if _, ok, err := s.QueuePop("jobs"); err != nil || ok {
		t.Fatalf("QueuePop empty = ok=%v err=%v; want false, nil", ok, err)
	}

	// Same name as hash must stay completely isolated.
	if err := s.Put("jobs", []byte("f1"), []byte("hv1")); err != nil {
		t.Fatal(err)
	}

	id1, err := s.QueuePush("jobs", []byte("m1"))
	if err != nil || id1 != 1 {
		t.Fatalf("QueuePush #1 = %d, %v; want 1, nil", id1, err)
	}
	firstID, lastID, err := s.QueuePushMany("jobs", [][]byte{[]byte("m2"), []byte(""), []byte("m4")})
	if err != nil || firstID != 2 || lastID != 4 {
		t.Fatalf("QueuePushMany = %d..%d, %v; want 2..4, nil", firstID, lastID, err)
	}
	if n, err := s.QueueLen("jobs"); err != nil || n != 4 {
		t.Fatalf("QueueLen = %d, %v; want 4, nil", n, err)
	}

	// Peek does not remove items.
	peeked, err := s.QueuePeek("jobs", 2, 0)
	if err != nil || len(peeked) != 2 || peeked[0].ID != 1 || string(peeked[0].Value) != "m1" || peeked[1].ID != 2 || string(peeked[1].Value) != "m2" {
		t.Fatalf("QueuePeek = %+v, %v", peeked, err)
	}
	if n, err := s.QueueLen("jobs"); err != nil || n != 4 {
		t.Fatalf("QueueLen after Peek = %d, %v; want 4, nil", n, err)
	}

	// Single Pop.
	item, ok, err := s.QueuePop("jobs")
	if err != nil || !ok || item.ID != 1 || string(item.Value) != "m1" {
		t.Fatalf("QueuePop = %+v, %v, %v", item, ok, err)
	}

	// Batch Pop (including empty string value).
	popped, err := s.QueuePopMany("jobs", 2, 0)
	if err != nil || len(popped) != 2 || popped[0].ID != 2 || string(popped[0].Value) != "m2" || popped[1].ID != 3 || string(popped[1].Value) != "" {
		t.Fatalf("QueuePopMany = %+v, %v", popped, err)
	}
	if n, err := s.QueueLen("jobs"); err != nil || n != 1 {
		t.Fatalf("QueueLen after PopMany = %d, %v; want 1, nil", n, err)
	}

	// Concurrent Push + Pop via db.Batch.
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if _, err := s.QueuePush("jobs", []byte(fmt.Sprintf("c-%d", idx))); err != nil {
				t.Errorf("concurrent QueuePush: %v", err)
			}
		}(i)
	}
	wg.Wait()
	if n, err := s.QueueLen("jobs"); err != nil || n != 21 {
		t.Fatalf("QueueLen after concurrent push = %d, %v; want 21, nil", n, err)
	}

	// Clear queue must not affect hash with same name.
	if err := s.QueueClear("jobs"); err != nil {
		t.Fatal(err)
	}
	if n, err := s.QueueLen("jobs"); err != nil || n != 0 {
		t.Fatalf("QueueLen after Clear = %d, %v; want 0, nil", n, err)
	}
	if v, err := s.Get("jobs", []byte("f1")); err != nil || string(v) != "hv1" {
		t.Fatalf("hash jobs affected by QueueClear: %q, %v", v, err)
	}
}

func TestStoreDeleteLastFieldRemovesBucket(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "del_last.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.PutMany("h1", []KV{
		{Field: []byte("f1"), Value: []byte("v1")},
		{Field: []byte("f2"), Value: []byte("v2")},
	}); err != nil {
		t.Fatal(err)
	}

	// Delete first field: bucket must still exist with count=1.
	if err := s.Delete("h1", []byte("f1")); err != nil {
		t.Fatal(err)
	}
	if exists, err := s.HasHash("h1"); err != nil || !exists {
		t.Fatalf("HasHash after deleting 1 of 2 = %v, %v; want true", exists, err)
	}
	if c, err := s.Count("h1"); err != nil || c != 1 {
		t.Fatalf("Count after deleting 1 of 2 = %d, %v; want 1", c, err)
	}

	// Delete last field: bucket and meta:counts entry must both be removed.
	if err := s.Delete("h1", []byte("f2")); err != nil {
		t.Fatal(err)
	}
	if exists, err := s.HasHash("h1"); err != nil || exists {
		t.Fatalf("HasHash after deleting last field = %v, %v; want false", exists, err)
	}
	if c, err := s.Count("h1"); err != nil || c != 0 {
		t.Fatalf("Count after deleting last field = %d, %v; want 0", c, err)
	}

	// Re-inserting into the same hash works cleanly with count=1.
	if err := s.Put("h1", []byte("f3"), []byte("v3")); err != nil {
		t.Fatal(err)
	}
	if exists, err := s.HasHash("h1"); err != nil || !exists {
		t.Fatalf("HasHash after re-put = %v, %v; want true", exists, err)
	}
	if c, err := s.Count("h1"); err != nil || c != 1 {
		t.Fatalf("Count after re-put = %d, %v; want 1", c, err)
	}
}

func TestStoreScanAndQueueByteLimits(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "limits.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 1. Scan byte limit: 3 items of 6 bytes each + 1 oversized item of 15 bytes, limit maxBytes=12.
	if err := s.PutMany("big", []KV{
		{Field: []byte("a"), Value: []byte("12345")},          // 6 bytes
		{Field: []byte("b"), Value: []byte("12345")},          // 6 bytes (total 12)
		{Field: []byte("c"), Value: []byte("12345678901234")}, // 15 bytes (> maxBytes, must still make progress)
		{Field: []byte("d"), Value: []byte("12345")},          // 6 bytes
	}); err != nil {
		t.Fatal(err)
	}

	p1, cur1, err := s.Scan("big", nil, nil, 100, 12)
	if err != nil || len(p1) != 2 || string(p1[0].Field) != "a" || string(p1[1].Field) != "b" || string(cur1) != "b" {
		t.Fatalf("Scan page1 = %#v cur=%q err=%v", p1, cur1, err)
	}
	// Oversized single entry must be returned alone instead of stalling.
	p2, cur2, err := s.Scan("big", nil, cur1, 100, 12)
	if err != nil || len(p2) != 1 || string(p2[0].Field) != "c" || string(cur2) != "c" {
		t.Fatalf("Scan page2 (oversized) = %#v cur=%q err=%v", p2, cur2, err)
	}
	p3, cur3, err := s.Scan("big", nil, cur2, 100, 12)
	if err != nil || len(p3) != 1 || string(p3[0].Field) != "d" || cur3 != nil {
		t.Fatalf("Scan page3 = %#v cur=%q err=%v", p3, cur3, err)
	}

	// 2. QueuePeek / QueuePopMany byte limits & sequence preservation on empty queue.
	if _, _, err := s.QueuePushMany("q", [][]byte{
		[]byte("123456"),          // 6 bytes
		[]byte("123456"),          // 6 bytes
		[]byte("123456789012345"), // 15 bytes (> 12)
		[]byte("123456"),          // 6 bytes
	}); err != nil {
		t.Fatal(err)
	}

	peeked, err := s.QueuePeek("q", 100, 12)
	if err != nil || len(peeked) != 2 || peeked[0].ID != 1 || peeked[1].ID != 2 {
		t.Fatalf("QueuePeek byte limit = %+v, %v", peeked, err)
	}

	pop1, err := s.QueuePopMany("q", 100, 12)
	if err != nil || len(pop1) != 2 || pop1[0].ID != 1 || pop1[1].ID != 2 {
		t.Fatalf("QueuePopMany #1 = %+v, %v", pop1, err)
	}
	// Next head is 15 bytes (>12), must pop that 1 item and leave item 4 in queue.
	pop2, err := s.QueuePopMany("q", 100, 12)
	if err != nil || len(pop2) != 1 || pop2[0].ID != 3 {
		t.Fatalf("QueuePopMany #2 (oversized head) = %+v, %v", pop2, err)
	}
	pop3, err := s.QueuePopMany("q", 100, 12)
	if err != nil || len(pop3) != 1 || pop3[0].ID != 4 {
		t.Fatalf("QueuePopMany #3 = %+v, %v", pop3, err)
	}

	// Queue is now empty; pushing again must continue sequence at ID 5 (not reset to 1).
	nextID, err := s.QueuePush("q", []byte("after-empty"))
	if err != nil || nextID != 5 {
		t.Fatalf("QueuePush after draining = %d, %v; want 5, nil", nextID, err)
	}
}

func TestStoreQueueDeleteByID(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "qdel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Delete on missing queue returns false, nil.
	if ok, err := s.QueueDelete("jobs", 1); err != nil || ok {
		t.Fatalf("QueueDelete missing queue = %v, %v; want false, nil", ok, err)
	}
	if n, err := s.QueueDeleteMany("jobs", []uint64{1, 2}); err != nil || n != 0 {
		t.Fatalf("QueueDeleteMany missing queue = %d, %v; want 0, nil", n, err)
	}

	firstID, lastID, err := s.QueuePushMany("jobs", [][]byte{
		[]byte("m1"), []byte("m2"), []byte("m3"), []byte("m4"), []byte("m5"),
	})
	if err != nil || firstID != 1 || lastID != 5 {
		t.Fatalf("QueuePushMany = %d..%d, %v", firstID, lastID, err)
	}

	// Delete middle item by ID (e.g. after peek).
	if ok, err := s.QueueDelete("jobs", 2); err != nil || !ok {
		t.Fatalf("QueueDelete(2) = %v, %v; want true, nil", ok, err)
	}
	// Deleting same ID again returns false without touching count.
	if ok, err := s.QueueDelete("jobs", 2); err != nil || ok {
		t.Fatalf("QueueDelete(2) again = %v, %v; want false, nil", ok, err)
	}
	if n, err := s.QueueLen("jobs"); err != nil || n != 4 {
		t.Fatalf("QueueLen after QueueDelete = %d, %v; want 4", n, err)
	}

	// Batch delete with duplicate, missing, and 0 IDs.
	deleted, err := s.QueueDeleteMany("jobs", []uint64{0, 1, 3, 3, 99})
	if err != nil || deleted != 2 {
		t.Fatalf("QueueDeleteMany = %d, %v; want 2, nil", deleted, err)
	}
	if n, err := s.QueueLen("jobs"); err != nil || n != 2 {
		t.Fatalf("QueueLen after QueueDeleteMany = %d, %v; want 2", n, err)
	}

	// Remaining items must be 4 and 5 in FIFO order.
	peeked, err := s.QueuePeek("jobs", 10, 0)
	if err != nil || len(peeked) != 2 || peeked[0].ID != 4 || peeked[1].ID != 5 {
		t.Fatalf("QueuePeek remaining = %+v, %v", peeked, err)
	}

	// Delete last two items concurrently via QueueDelete (db.Batch).
	var wg sync.WaitGroup
	for _, id := range []uint64{4, 5, 999} {
		wg.Add(1)
		go func(target uint64) {
			defer wg.Done()
			if _, err := s.QueueDelete("jobs", target); err != nil {
				t.Errorf("concurrent QueueDelete(%d): %v", target, err)
			}
		}(id)
	}
	wg.Wait()

	if n, err := s.QueueLen("jobs"); err != nil || n != 0 {
		t.Fatalf("QueueLen after deleting all = %d, %v; want 0", n, err)
	}

	// Sequence ID must continue at 6 rather than resetting to 1.
	nextID, err := s.QueuePush("jobs", []byte("m6"))
	if err != nil || nextID != 6 {
		t.Fatalf("QueuePush after deleting all = %d, %v; want 6, nil", nextID, err)
	}
}

func TestStoreDirectWriteAndQueueRPeek(t *testing.T) {
	s, err := OpenWithOptions(filepath.Join(t.TempDir(), "direct.db"), Options{MaxBatchDelay: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if !s.directWrite || s.db.MaxBatchDelay != 0 {
		t.Fatalf("directWrite=%v MaxBatchDelay=%v; want true, 0", s.directWrite, s.db.MaxBatchDelay)
	}

	// Verify single-item hash & queue writes work under direct-write mode.
	if err := s.Put("h", []byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if v, err := s.Get("h", []byte("k1")); err != nil || string(v) != "v1" {
		t.Fatalf("Get = %q, %v; want v1, nil", v, err)
	}
	if err := s.Delete("h", []byte("k1")); err != nil {
		t.Fatal(err)
	}
	if exists, err := s.HasHash("h"); err != nil || exists {
		t.Fatalf("HasHash after deleting last field = %v, %v; want false, nil", exists, err)
	}

	// Empty queue rpeek.
	if items, err := s.QueueRPeek("q", 5, 0); err != nil || len(items) != 0 {
		t.Fatalf("QueueRPeek empty = %+v, %v; want empty, nil", items, err)
	}

	// Push 4 items (IDs 1..4) including an oversized tail item test.
	if _, err := s.QueuePush("q", []byte("first")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.QueuePushMany("q", [][]byte{
		[]byte("123456"),          // ID 2 (6B)
		[]byte("123456"),          // ID 3 (6B)
		[]byte("123456789012345"), // ID 4 (15B)
	}); err != nil {
		t.Fatal(err)
	}

	// RPeek returns newest (highest ID) first without deleting.
	ritems, err := s.QueueRPeek("q", 2, 0)
	if err != nil || len(ritems) != 2 || ritems[0].ID != 4 || string(ritems[0].Value) != "123456789012345" || ritems[1].ID != 3 || string(ritems[1].Value) != "123456" {
		t.Fatalf("QueueRPeek(2) = %+v, %v", ritems, err)
	}
	if n, err := s.QueueLen("q"); err != nil || n != 4 {
		t.Fatalf("QueueLen after QueueRPeek = %d, %v; want 4", n, err)
	}

	// Byte limit with oversized tail item still returns that 1 item.
	rOne, err := s.QueueRPeek("q", 10, 12)
	if err != nil || len(rOne) != 1 || rOne[0].ID != 4 {
		t.Fatalf("QueueRPeek byte cap (oversized tail) = %+v, %v", rOne, err)
	}

	// Delete tail item ID 4 under direct-write mode; then byte cap 12 fits IDs 3 & 2 (6+6=12), excludes ID 1.
	if ok, err := s.QueueDelete("q", 4); err != nil || !ok {
		t.Fatalf("QueueDelete(4) = %v, %v; want true, nil", ok, err)
	}
	rTwo, err := s.QueueRPeek("q", 10, 12)
	if err != nil || len(rTwo) != 2 || rTwo[0].ID != 3 || rTwo[1].ID != 2 {
		t.Fatalf("QueueRPeek byte cap after deleting tail = %+v, %v", rTwo, err)
	}

	// Custom positive batch delay option.
	s2, err := OpenWithOptions(filepath.Join(t.TempDir(), "batch.db"), Options{MaxBatchDelay: 3 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s2.directWrite || s2.db.MaxBatchDelay != 3*time.Millisecond {
		t.Fatalf("batch store directWrite=%v MaxBatchDelay=%v; want false, 3ms", s2.directWrite, s2.db.MaxBatchDelay)
	}
}
