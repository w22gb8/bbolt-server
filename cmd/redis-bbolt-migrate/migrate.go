package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"strings"
	"time"

	"example.com/redis-bbolt/internal/store"
	"github.com/redis/go-redis/v9"
)

const (
	maxBatchSize      = 10000
	maxRedisBatchByte = 4 << 20 // 4 MiB per HSET command
	cleanupTimeout    = 3 * time.Second
)

// atomicPublishHashesScript atomically verifies that none of the target keys
// exist in Redis and every staged temporary hash still matches its expected
// HLEN, then publishes all staged hashes together with RENAME (all-or-nothing).
var atomicPublishHashesScript = redis.NewScript(`
local n = #KEYS / 2
for i = 1, n do
	local target = KEYS[2*i - 1]
	local temp = KEYS[2*i]
	local expected = tonumber(ARGV[i])
	if redis.call('EXISTS', target) ~= 0 then
		return redis.error_reply('ERR target key already exists: ' .. target)
	end
	local actual = redis.call('HLEN', temp)
	if actual ~= expected then
		return redis.error_reply('ERR temporary hash count mismatch for ' .. target .. ': expected=' .. expected .. ' actual=' .. actual)
	end
end
for i = 1, n do
	redis.call('RENAME', KEYS[2*i], KEYS[2*i - 1])
end
return 'OK'
`)

type stagedRedisHash struct {
	hash    string
	tempKey string
	written int64
}

func newRedisClient(redisURL string) (*redis.Client, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse Redis URL: %w", err)
	}
	return redis.NewClient(opts), nil
}

func parseHashNames(raw string) ([]string, error) {
	seen := make(map[string]struct{})
	var names []string
	for _, part := range strings.Split(raw, ",") {
		name := strings.TrimSpace(part)
		if name == "" {
			continue
		}
		if _, ok := seen[name]; !ok {
			seen[name] = struct{}{}
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("--keys must contain at least one Redis Hash key")
	}
	return names, nil
}

func validateBatchSize(batchSize int) error {
	if batchSize < 1 || batchSize > maxBatchSize {
		return fmt.Errorf("batch size must be between 1 and %d", maxBatchSize)
	}
	return nil
}

func checkSourceRedisHash(hash, typ string) error {
	if typ == "none" {
		return fmt.Errorf("source Redis hash %q does not exist", hash)
	}
	if typ != "hash" {
		return fmt.Errorf("source Redis key %q has type %q, expected hash", hash, typ)
	}
	return nil
}

func checkTargetRedisAbsent(hash, typ string) error {
	if typ != "none" {
		return fmt.Errorf("target Redis key %q already exists (type=%s); target hashes must not exist", hash, typ)
	}
	return nil
}

func validateExactHashCounts(hash string, startCount, endCount, bboltCount int64) error {
	if startCount != endCount {
		return fmt.Errorf("Redis hash %q field count changed during export (before=%d after=%d bbolt=%d); pause Redis writes and rerun", hash, startCount, endCount, bboltCount)
	}
	if bboltCount != endCount {
		return fmt.Errorf("field count mismatched for %q (redis=%d bbolt=%d); pause Redis writes and rerun", hash, endCount, bboltCount)
	}
	return nil
}

func validateRedisImportCount(hash string, expected, actual int64) error {
	if expected != actual {
		return fmt.Errorf("temporary Redis hash %q field count mismatch (expected=%d actual=%d); refusing to publish", hash, expected, actual)
	}
	return nil
}

func tempRedisKey(hash string) string {
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	return fmt.Sprintf("__bbolt_import_tmp__:%d:%s:%s", time.Now().UnixNano(), hex.EncodeToString(rnd[:]), hash)
}

func cleanupTempKeys(client *redis.Client, keys []string) {
	if len(keys) == 0 {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	_ = client.Del(cleanupCtx, keys...).Err()
}

func buildAtomicPublishArgs(staged []stagedRedisHash) ([]string, []any) {
	keys := make([]string, 0, len(staged)*2)
	argv := make([]any, 0, len(staged))
	for _, item := range staged {
		keys = append(keys, item.hash, item.tempKey)
		argv = append(argv, item.written)
	}
	return keys, argv
}

// redisToBbolt exports the specified Redis Hashes into bbolt.
// Other existing buckets in bbolt are preserved. Every target hash MUST NOT
// already exist in bbolt. If any error occurs mid-run, buckets created by this
// run are rolled back so pre-existing data stays untouched.
func redisToBbolt(ctx context.Context, client *redis.Client, s *store.Store, hashes []string, batchSize int) error {
	if err := validateBatchSize(batchSize); err != nil {
		return err
	}

	// Phase 1: pre-check all source and destination hashes before writing anything.
	for _, hash := range hashes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(hash) > store.MaxHashNameLen {
			return fmt.Errorf("hash %q exceeds maximum bbolt bucket name length of %d bytes", hash, store.MaxHashNameLen)
		}
		typ, err := client.Type(ctx, hash).Result()
		if err != nil {
			return fmt.Errorf("TYPE %q: %w", hash, err)
		}
		if err := checkSourceRedisHash(hash, typ); err != nil {
			return err
		}
		exists, err := s.HasHash(hash)
		if err != nil {
			return fmt.Errorf("check bbolt bucket %q: %w", hash, err)
		}
		if exists {
			return fmt.Errorf("target bbolt bucket %q already exists; target hashes must not exist", hash)
		}
	}

	// Phase 2: migrate all hashes; roll back newly created buckets on any failure.
	created := make([]string, 0, len(hashes))
	succeeded := false
	defer func() {
		if succeeded {
			return
		}
		for _, h := range created {
			if err := s.DeleteHash(h); err != nil {
				log.Printf("WARN: rollback bbolt bucket %q failed: %v", h, err)
			}
		}
	}()

	for _, hash := range hashes {
		if err := ctx.Err(); err != nil {
			return err
		}
		startCount, err := client.HLen(ctx, hash).Result()
		if err != nil {
			return fmt.Errorf("HLEN %q before export: %w", hash, err)
		}

		created = append(created, hash)
		var cursor uint64
		var scanned int64
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			pairs, next, err := client.HScan(ctx, hash, cursor, "", int64(batchSize)).Result()
			if err != nil {
				return fmt.Errorf("HSCAN %q: %w", hash, err)
			}
			if len(pairs)%2 != 0 {
				return fmt.Errorf("HSCAN %q returned an invalid field/value list", hash)
			}
			items := make([]store.KV, 0, len(pairs)/2)
			for i := 0; i < len(pairs); i += 2 {
				field := []byte(pairs[i])
				if len(field) > store.MaxFieldNameLen {
					return fmt.Errorf("Redis hash %q contains a field exceeding bbolt limit of %d bytes", hash, store.MaxFieldNameLen)
				}
				items = append(items, store.KV{Field: field, Value: []byte(pairs[i+1])})
			}
			if err := s.PutMany(hash, items); err != nil {
				return fmt.Errorf("write bbolt bucket %q: %w", hash, err)
			}
			scanned += int64(len(items))
			cursor = next
			if cursor == 0 {
				break
			}
		}

		count, err := s.Count(hash)
		if err != nil {
			return err
		}
		endCount, err := client.HLen(ctx, hash).Result()
		if err != nil {
			return fmt.Errorf("HLEN %q after export: %w", hash, err)
		}
		fmt.Printf("Redis -> bbolt: hash=%q scanned=%d bbolt_fields=%d redis_hlen_before=%d redis_hlen_after=%d\n", hash, scanned, count, startCount, endCount)
		if err := validateExactHashCounts(hash, startCount, endCount, int64(count)); err != nil {
			return err
		}
	}

	succeeded = true
	return nil
}

// bboltToRedis imports the specified bbolt buckets into Redis as Hashes.
// Other existing Redis keys are preserved. Every target key MUST NOT already
// exist in Redis. All hashes are staged into temporary keys and verified first,
// then published together atomically via a single Redis Lua script (all-or-nothing).
func bboltToRedis(ctx context.Context, client *redis.Client, s *store.Store, hashes []string, batchSize int) error {
	if err := validateBatchSize(batchSize); err != nil {
		return err
	}

	// Phase 1: pre-check all source buckets in bbolt and confirm targets do not exist in Redis.
	if err := s.CheckHashesExist(hashes); err != nil {
		return err
	}
	for _, hash := range hashes {
		if err := ctx.Err(); err != nil {
			return err
		}
		typ, err := client.Type(ctx, hash).Result()
		if err != nil {
			return fmt.Errorf("TYPE %q: %w", hash, err)
		}
		if err := checkTargetRedisAbsent(hash, typ); err != nil {
			return err
		}
	}

	// Phase 2: stage ALL hashes to temporary keys and verify each HLEN before publishing anything.
	staged := make([]stagedRedisHash, 0, len(hashes))
	tempKeys := make([]string, 0, len(hashes))
	published := false
	defer func() {
		if !published {
			cleanupTempKeys(client, tempKeys)
		}
	}()

	for _, hash := range hashes {
		if err := ctx.Err(); err != nil {
			return err
		}
		tempKey := tempRedisKey(hash)
		var written int64
		var wroteTemp bool
		args := make([]any, 0, min(batchSize, 1024)*2)

		err := s.ForEachBatch(hash, batchSize, maxRedisBatchByte, func(batch []store.KV) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			args = args[:0]
			for _, item := range batch {
				args = append(args, item.Field, item.Value)
			}
			if !wroteTemp {
				wroteTemp = true
				tempKeys = append(tempKeys, tempKey)
			}
			if err := client.HSet(ctx, tempKey, args...).Err(); err != nil {
				return fmt.Errorf("write Redis batch for %q: %w", tempKey, err)
			}
			written += int64(len(batch))
			clear(args)
			return nil
		})
		if err != nil {
			return fmt.Errorf("export bbolt bucket %q: %w", hash, err)
		}

		if written == 0 {
			fmt.Printf("bbolt -> Redis: hash=%q fields_written=0 (empty bucket; Redis does not store empty hashes)\n", hash)
			continue
		}

		// Fail fast if Redis evicted or truncated this temporary hash while staging.
		actual, err := client.HLen(ctx, tempKey).Result()
		if err != nil {
			return fmt.Errorf("HLEN temporary Redis hash %q: %w", tempKey, err)
		}
		if err := validateRedisImportCount(hash, written, actual); err != nil {
			return err
		}

		staged = append(staged, stagedRedisHash{
			hash:    hash,
			tempKey: tempKey,
			written: written,
		})
	}

	if len(staged) == 0 {
		published = true
		return nil
	}

	// Phase 3: atomically verify all targets are absent & all temp HLENs match,
	// then publish every staged hash together via Lua (all-or-nothing).
	keys, argv := buildAtomicPublishArgs(staged)
	if err := atomicPublishHashesScript.Run(ctx, client, keys, argv...).Err(); err != nil {
		return fmt.Errorf("atomic publish to Redis failed (no target keys were published): %w", err)
	}
	published = true

	for _, item := range staged {
		fmt.Printf("bbolt -> Redis: hash=%q fields_written=%d\n", item.hash, item.written)
	}
	return nil
}

func checkRedis(ctx context.Context, client *redis.Client) error {
	if err := client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("connect to Redis: %w", err)
	}
	return nil
}
