package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	maxBoltKeySize    = 32768
	hashBucketPrefix  = "hash:"
	queueBucketPrefix = "queue:"

	MaxHashNameLen  = maxBoltKeySize - len(hashBucketPrefix)  // 32763 bytes
	MaxFieldNameLen = maxBoltKeySize - 1                      // 32767 bytes
	MaxQueueNameLen = maxBoltKeySize - len(queueBucketPrefix) // 32762 bytes

	DefaultMaxBatchDelay = time.Millisecond
)

var (
	ErrNotFound     = errors.New("hash or field not found")
	metaCountBucket = []byte("meta:counts")
)

// Store keeps each Redis Hash in a "hash:<name>" bucket and each FIFO queue in
// a "queue:<name>" bucket. Hash field names and values are stored as raw bytes
// with a leading zero byte so empty fields and empty values remain valid and
// distinguishable from missing keys.
type Store struct {
	db          *bolt.DB
	directWrite bool
}

type Options struct {
	// MaxBatchDelay controls how long single-item writes wait to coalesce via
	// db.Batch. Set to 0 (or negative) to disable waiting and execute every
	// single-item write immediately via db.Update.
	MaxBatchDelay time.Duration
}

type KV struct {
	Field []byte
	Value []byte
}

type QueueItem struct {
	ID    uint64
	Value []byte
}

func Open(path string) (*Store, error) {
	return OpenWithOptions(path, Options{MaxBatchDelay: DefaultMaxBatchDelay})
}

func OpenWithOptions(path string, opts Options) (*Store, error) {
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("open bbolt database: %w", err)
	}
	directWrite := opts.MaxBatchDelay <= 0
	if directWrite {
		db.MaxBatchDelay = 0
	} else {
		db.MaxBatchDelay = opts.MaxBatchDelay
	}
	return &Store{db: db, directWrite: directWrite}, nil
}

func OpenReadOnly(path string) (*Store, error) {
	db, err := bolt.Open(path, 0600, &bolt.Options{
		Timeout:  2 * time.Second,
		ReadOnly: true,
	})
	if err != nil {
		return nil, fmt.Errorf("open bbolt database (read-only): %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) writeSingle(fn func(tx *bolt.Tx) error) error {
	if s.directWrite {
		return s.db.Update(fn)
	}
	return s.db.Batch(fn)
}

func bucketName(hash string) []byte {
	return append([]byte(hashBucketPrefix), []byte(hash)...)
}

func queueBucketName(queue string) []byte {
	return append([]byte(queueBucketPrefix), []byte(queue)...)
}

func encodeField(field []byte) []byte {
	out := make([]byte, len(field)+1)
	copy(out[1:], field)
	return out
}

func decodeField(field []byte) []byte {
	if len(field) == 0 {
		return nil
	}
	return field[1:]
}

// Prefix every hash value so an empty Redis value remains distinguishable from
// a missing bbolt field (Bucket.Get returns nil for a missing key).
func encodeValue(value []byte) []byte {
	out := make([]byte, len(value)+1)
	copy(out[1:], value)
	return out
}

func decodeStoredValue(value []byte) []byte {
	if len(value) == 0 {
		return nil
	}
	return value[1:]
}

func encodeSeq(id uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], id)
	return buf[:]
}

func readMetaCountKey(tx *bolt.Tx, key []byte) (uint64, bool) {
	meta := tx.Bucket(metaCountBucket)
	if meta == nil {
		return 0, false
	}
	raw := meta.Get(key)
	if len(raw) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(raw), true
}

func writeMetaCountKey(tx *bolt.Tx, key []byte, count uint64) error {
	meta, err := tx.CreateBucketIfNotExists(metaCountBucket)
	if err != nil {
		return err
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], count)
	return meta.Put(key, buf[:])
}

func deleteMetaCountKey(tx *bolt.Tx, key []byte) error {
	meta := tx.Bucket(metaCountBucket)
	if meta == nil {
		return nil
	}
	return meta.Delete(key)
}

func putItemsInTx(tx *bolt.Tx, hash string, items []KV) error {
	bName := bucketName(hash)
	b := tx.Bucket(bName)
	var count uint64
	if b == nil {
		var err error
		b, err = tx.CreateBucket(bName)
		if err != nil {
			return err
		}
		count = 0
	} else {
		var ok bool
		count, ok = readMetaCountKey(tx, bName)
		if !ok {
			// Backfill count once for databases created before meta:counts existed.
			count = uint64(b.Stats().KeyN)
		}
	}

	var added uint64
	for _, item := range items {
		k := encodeField(item.Field)
		if b.Get(k) == nil {
			added++
		}
		if err := b.Put(k, encodeValue(item.Value)); err != nil {
			return err
		}
	}
	return writeMetaCountKey(tx, bName, count+added)
}

func (s *Store) HasHash(hash string) (bool, error) {
	exists := false
	err := s.db.View(func(tx *bolt.Tx) error {
		exists = tx.Bucket(bucketName(hash)) != nil
		return nil
	})
	return exists, err
}

func (s *Store) CheckHashesExist(hashes []string) error {
	return s.db.View(func(tx *bolt.Tx) error {
		for _, hash := range hashes {
			if tx.Bucket(bucketName(hash)) == nil {
				return fmt.Errorf("source bbolt bucket %q does not exist", hash)
			}
		}
		return nil
	})
}

// Put writes a single field using db.Batch so concurrent HTTP single-key writes
// can share fsync commits.
func (s *Store) Put(hash string, field, value []byte) error {
	items := []KV{{Field: field, Value: value}}
	return s.writeSingle(func(tx *bolt.Tx) error {
		return putItemsInTx(tx, hash, items)
	})
}

func (s *Store) PutMany(hash string, items []KV) error {
	if len(items) == 0 {
		return nil
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		return putItemsInTx(tx, hash, items)
	})
}

// Exists reports whether field exists in hash without copying its value.
func (s *Store) Exists(hash string, field []byte) (bool, error) {
	exists := false
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketName(hash))
		if b == nil {
			return nil
		}
		exists = b.Get(encodeField(field)) != nil
		return nil
	})
	return exists, err
}

func (s *Store) Get(hash string, field []byte) ([]byte, error) {
	var value []byte
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketName(hash))
		if b == nil {
			return ErrNotFound
		}
		v := b.Get(encodeField(field))
		if v == nil {
			return ErrNotFound
		}
		value = bytes.Clone(decodeStoredValue(v))
		return nil
	})
	return value, err
}

// Delete removes a single field using db.Batch. Missing keys return nil inside
// the transaction closure so not-found deletes do not roll back concurrent batch writers.
func (s *Store) Delete(hash string, field []byte) error {
	found := false
	err := s.writeSingle(func(tx *bolt.Tx) error {
		found = false
		bName := bucketName(hash)
		b := tx.Bucket(bName)
		if b == nil {
			return nil
		}
		key := encodeField(field)
		if b.Get(key) == nil {
			return nil
		}
		count, ok := readMetaCountKey(tx, bName)
		if !ok {
			count = uint64(b.Stats().KeyN)
		}
		if err := b.Delete(key); err != nil {
			return err
		}
		if k, _ := b.Cursor().First(); k == nil {
			if err := tx.DeleteBucket(bName); err != nil {
				return err
			}
			if err := deleteMetaCountKey(tx, bName); err != nil {
				return err
			}
		} else {
			if count > 0 {
				count--
			}
			if err := writeMetaCountKey(tx, bName, count); err != nil {
				return err
			}
		}
		found = true
		return nil
	})
	if err != nil {
		return err
	}
	if !found {
		return ErrNotFound
	}
	return nil
}

// Count returns the field count in O(1) via meta:counts, falling back to
// b.Stats().KeyN for legacy databases without metadata.
func (s *Store) Count(hash string) (int, error) {
	count := 0
	err := s.db.View(func(tx *bolt.Tx) error {
		bName := bucketName(hash)
		b := tx.Bucket(bName)
		if b == nil {
			return nil
		}
		if c, ok := readMetaCountKey(tx, bName); ok {
			count = int(c)
			return nil
		}
		count = b.Stats().KeyN
		return nil
	})
	return count, err
}

func (s *Store) DeleteHash(hash string) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		bName := bucketName(hash)
		if err := tx.DeleteBucket(bName); err != nil && !errors.Is(err, bolt.ErrBucketNotFound) {
			return err
		}
		return deleteMetaCountKey(tx, bName)
	})
}

// Scan returns at most limit entries and caps total field+value bytes at
// maxBytes when maxBytes > 0 (always returning at least one matching entry if
// available so oversized values never stall pagination). cursor is the last
// field from the previous page, exclusive.
func (s *Store) Scan(hash string, prefix, cursor []byte, limit, maxBytes int) ([]KV, []byte, error) {
	if limit <= 0 || limit > 5000 {
		limit = 100
	}
	if len(prefix) == 0 {
		prefix = nil
	}
	initCap := limit
	if initCap > 64 {
		initCap = 64
	}
	items := make([]KV, 0, initCap)
	var next []byte
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketName(hash))
		if b == nil {
			return nil
		}
		c := b.Cursor()
		var seek []byte
		skipEqual := false
		if cursor != nil {
			seek = cursor
			skipEqual = true
		}
		if prefix != nil && (seek == nil || bytes.Compare(seek, prefix) < 0) {
			seek = prefix
			skipEqual = false
		}

		var k, v []byte
		if seek == nil {
			k, v = c.First()
		} else {
			k, v = c.Seek(encodeField(seek))
			if skipEqual && k != nil && bytes.Equal(decodeField(k), cursor) {
				k, v = c.Next()
			}
		}

		totalBytes := 0
		for ; k != nil; k, v = c.Next() {
			field := decodeField(k)
			if prefix != nil && !bytes.HasPrefix(field, prefix) {
				if bytes.Compare(field, prefix) > 0 {
					break
				}
				continue
			}
			val := decodeStoredValue(v)
			entryBytes := len(field) + len(val)
			if len(items) == limit || (maxBytes > 0 && len(items) > 0 && totalBytes+entryBytes > maxBytes) {
				next = bytes.Clone(items[len(items)-1].Field)
				break
			}
			items = append(items, KV{Field: bytes.Clone(field), Value: bytes.Clone(val)})
			totalBytes += entryBytes
		}
		return nil
	})
	return items, next, err
}

// ForEachBatch streams all fields in hash in batches capped by maxItems and
// maxBytes inside a single read transaction. Slices inside batch are backed by
// bbolt's mmap and are only valid for the duration of the fn callback.
func (s *Store) ForEachBatch(hash string, maxItems, maxBytes int, fn func(batch []KV) error) error {
	if maxItems < 1 {
		maxItems = 1000
	}
	return s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketName(hash))
		if b == nil {
			return ErrNotFound
		}
		batch := make([]KV, 0, min(maxItems, 1024))
		batchBytes := 0
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			field := decodeField(k)
			val := decodeStoredValue(v)
			batch = append(batch, KV{Field: field, Value: val})
			batchBytes += len(field) + len(val)
			if len(batch) >= maxItems || (maxBytes > 0 && batchBytes >= maxBytes) {
				if err := fn(batch); err != nil {
					return err
				}
				clear(batch)
				batch = batch[:0]
				batchBytes = 0
			}
		}
		if len(batch) > 0 {
			if err := fn(batch); err != nil {
				return err
			}
			clear(batch)
		}
		return nil
	})
}

// QueuePush appends one item to the tail of queue using db.Batch and returns
// its monotonically increasing sequence ID.
func (s *Store) QueuePush(queue string, value []byte) (uint64, error) {
	var id uint64
	err := s.writeSingle(func(tx *bolt.Tx) error {
		bName := queueBucketName(queue)
		b := tx.Bucket(bName)
		var count uint64
		if b == nil {
			var err error
			b, err = tx.CreateBucket(bName)
			if err != nil {
				return err
			}
			count = 0
		} else {
			var ok bool
			count, ok = readMetaCountKey(tx, bName)
			if !ok {
				count = uint64(b.Stats().KeyN)
			}
		}
		seq, err := b.NextSequence()
		if err != nil {
			return err
		}
		if err := b.Put(encodeSeq(seq), value); err != nil {
			return err
		}
		if err := writeMetaCountKey(tx, bName, count+1); err != nil {
			return err
		}
		id = seq
		return nil
	})
	return id, err
}

// QueuePushMany appends multiple items in a single write transaction and
// returns the first and last assigned sequence IDs.
func (s *Store) QueuePushMany(queue string, values [][]byte) (uint64, uint64, error) {
	if len(values) == 0 {
		return 0, 0, nil
	}
	var firstID, lastID uint64
	err := s.db.Update(func(tx *bolt.Tx) error {
		bName := queueBucketName(queue)
		b := tx.Bucket(bName)
		var count uint64
		if b == nil {
			var err error
			b, err = tx.CreateBucket(bName)
			if err != nil {
				return err
			}
			count = 0
		} else {
			var ok bool
			count, ok = readMetaCountKey(tx, bName)
			if !ok {
				count = uint64(b.Stats().KeyN)
			}
		}
		for i, v := range values {
			seq, err := b.NextSequence()
			if err != nil {
				return err
			}
			if i == 0 {
				firstID = seq
			}
			lastID = seq
			if err := b.Put(encodeSeq(seq), v); err != nil {
				return err
			}
		}
		return writeMetaCountKey(tx, bName, count+uint64(len(values)))
	})
	return firstID, lastID, err
}

// QueuePop removes and returns the head item of queue using db.Batch.
// An empty queue returns found=false without aborting concurrent batch writers.
func (s *Store) QueuePop(queue string) (QueueItem, bool, error) {
	var item QueueItem
	found := false
	err := s.writeSingle(func(tx *bolt.Tx) error {
		item = QueueItem{}
		found = false
		bName := queueBucketName(queue)
		b := tx.Bucket(bName)
		if b == nil {
			return nil
		}
		c := b.Cursor()
		k, v := c.First()
		if k == nil {
			return nil
		}
		count, ok := readMetaCountKey(tx, bName)
		if !ok {
			count = uint64(b.Stats().KeyN)
		}
		var id uint64
		if len(k) == 8 {
			id = binary.BigEndian.Uint64(k)
		}
		val := bytes.Clone(v)
		if err := c.Delete(); err != nil {
			return err
		}
		if count > 0 {
			count--
		}
		if err := writeMetaCountKey(tx, bName, count); err != nil {
			return err
		}
		item = QueueItem{ID: id, Value: val}
		found = true
		return nil
	})
	if err != nil {
		return QueueItem{}, false, err
	}
	return item, found, nil
}

// QueuePopMany atomically removes and returns up to limit items from the head
// of queue, capping total value bytes at maxBytes when maxBytes > 0 (always
// popping at least one item if available so oversized items never block head).
func (s *Store) QueuePopMany(queue string, limit, maxBytes int) ([]QueueItem, error) {
	if limit <= 0 || limit > 5000 {
		limit = 100
	}
	initCap := min(limit, 64)
	items := make([]QueueItem, 0, initCap)
	err := s.db.Update(func(tx *bolt.Tx) error {
		bName := queueBucketName(queue)
		b := tx.Bucket(bName)
		if b == nil {
			return nil
		}
		count, ok := readMetaCountKey(tx, bName)
		if !ok {
			count = uint64(b.Stats().KeyN)
		}
		totalBytes := 0
		c := b.Cursor()
		for k, v := c.First(); k != nil && len(items) < limit; k, v = c.First() {
			if maxBytes > 0 && len(items) > 0 && totalBytes+len(v) > maxBytes {
				break
			}
			var id uint64
			if len(k) == 8 {
				id = binary.BigEndian.Uint64(k)
			}
			items = append(items, QueueItem{ID: id, Value: bytes.Clone(v)})
			totalBytes += len(v)
			if err := c.Delete(); err != nil {
				return err
			}
		}
		if len(items) == 0 {
			return nil
		}
		popped := uint64(len(items))
		if count >= popped {
			count -= popped
		} else {
			count = 0
		}
		return writeMetaCountKey(tx, bName, count)
	})
	return items, err
}

func (s *Store) queuePeek(queue string, limit, maxBytes int, reverse bool) ([]QueueItem, error) {
	if limit <= 0 || limit > 5000 {
		limit = 100
	}
	initCap := min(limit, 64)
	items := make([]QueueItem, 0, initCap)
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(queueBucketName(queue))
		if b == nil {
			return nil
		}
		totalBytes := 0
		c := b.Cursor()
		var k, v []byte
		if reverse {
			k, v = c.Last()
		} else {
			k, v = c.First()
		}
		for k != nil && len(items) < limit {
			if maxBytes > 0 && len(items) > 0 && totalBytes+len(v) > maxBytes {
				break
			}
			var id uint64
			if len(k) == 8 {
				id = binary.BigEndian.Uint64(k)
			}
			items = append(items, QueueItem{ID: id, Value: bytes.Clone(v)})
			totalBytes += len(v)
			if reverse {
				k, v = c.Prev()
			} else {
				k, v = c.Next()
			}
		}
		return nil
	})
	return items, err
}

// QueuePeek returns up to limit items from the head of queue without removing
// them, capping total value bytes at maxBytes when maxBytes > 0 (always
// returning at least one item if available).
func (s *Store) QueuePeek(queue string, limit, maxBytes int) ([]QueueItem, error) {
	return s.queuePeek(queue, limit, maxBytes, false)
}

// QueueRPeek returns up to limit items from the tail of queue in reverse order
// (newest / highest ID first) without removing them, capping total value bytes
// at maxBytes when maxBytes > 0 (always returning at least one item if available).
func (s *Store) QueueRPeek(queue string, limit, maxBytes int) ([]QueueItem, error) {
	return s.queuePeek(queue, limit, maxBytes, true)
}

// QueueLen returns the number of items in queue in O(1) via meta:counts.
func (s *Store) QueueLen(queue string) (int, error) {
	count := 0
	err := s.db.View(func(tx *bolt.Tx) error {
		bName := queueBucketName(queue)
		b := tx.Bucket(bName)
		if b == nil {
			return nil
		}
		if c, ok := readMetaCountKey(tx, bName); ok {
			count = int(c)
			return nil
		}
		count = b.Stats().KeyN
		return nil
	})
	return count, err
}

// QueueDelete removes a single item from queue by its sequence ID using db.Batch.
// Missing items return found=false without aborting concurrent batch writers.
// Empty queue buckets are preserved so NextSequence never resets to 1.
func (s *Store) QueueDelete(queue string, id uint64) (bool, error) {
	if id == 0 {
		return false, nil
	}
	found := false
	err := s.writeSingle(func(tx *bolt.Tx) error {
		found = false
		bName := queueBucketName(queue)
		b := tx.Bucket(bName)
		if b == nil {
			return nil
		}
		k := encodeSeq(id)
		if b.Get(k) == nil {
			return nil
		}
		count, ok := readMetaCountKey(tx, bName)
		if !ok {
			count = uint64(b.Stats().KeyN)
		}
		if err := b.Delete(k); err != nil {
			return err
		}
		if count > 0 {
			count--
		}
		if err := writeMetaCountKey(tx, bName, count); err != nil {
			return err
		}
		found = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return found, nil
}

// QueueDeleteMany atomically removes multiple items from queue by sequence ID
// in a single write transaction and returns the number of items actually deleted.
// Duplicate or missing IDs are safely ignored. Empty queue buckets are preserved
// so NextSequence never resets to 1.
func (s *Store) QueueDeleteMany(queue string, ids []uint64) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	deleted := 0
	err := s.db.Update(func(tx *bolt.Tx) error {
		bName := queueBucketName(queue)
		b := tx.Bucket(bName)
		if b == nil {
			return nil
		}
		count, ok := readMetaCountKey(tx, bName)
		if !ok {
			count = uint64(b.Stats().KeyN)
		}
		for _, id := range ids {
			if id == 0 {
				continue
			}
			k := encodeSeq(id)
			if b.Get(k) == nil {
				continue
			}
			if err := b.Delete(k); err != nil {
				return err
			}
			deleted++
		}
		if deleted == 0 {
			return nil
		}
		d := uint64(deleted)
		if count >= d {
			count -= d
		} else {
			count = 0
		}
		return writeMetaCountKey(tx, bName, count)
	})
	return deleted, err
}

// QueueClear deletes the entire queue bucket and its cached count.
func (s *Store) QueueClear(queue string) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		bName := queueBucketName(queue)
		if err := tx.DeleteBucket(bName); err != nil && !errors.Is(err, bolt.ErrBucketNotFound) {
			return err
		}
		return deleteMetaCountKey(tx, bName)
	})
}
