package main

import (
	"errors"
	"flag"
	"strings"
	"testing"
)

func TestMigrateStrictChecks(t *testing.T) {
	// Exact count validation for Redis -> bbolt.
	if err := validateExactHashCounts("key", 10, 10, 10); err != nil {
		t.Fatalf("equal counts failed: %v", err)
	}
	if err := validateExactHashCounts("key", 10, 10, 9); err == nil {
		t.Fatalf("bbolt count mismatch should fail")
	}
	if err := validateExactHashCounts("key", 10, 11, 11); err == nil {
		t.Fatalf("changed Redis HLEN during export should fail")
	}

	// Before publishing a bbolt -> Redis import, the temporary Redis Hash
	// must contain exactly the number of fields read from bbolt.
	if err := validateRedisImportCount("key", 10, 10); err != nil {
		t.Fatalf("matching temporary Redis HLEN rejected: %v", err)
	}
	if err := validateRedisImportCount("key", 10, 9); err == nil {
		t.Fatalf("temporary Redis HLEN mismatch should fail")
	}

	// Source Redis hash must exist and be of type hash.
	if err := checkSourceRedisHash("k", "hash"); err != nil {
		t.Fatalf("valid hash rejected: %v", err)
	}
	for _, bad := range []string{"none", "string", "list", "set", "zset", "stream"} {
		if err := checkSourceRedisHash("k", bad); err == nil {
			t.Fatalf("expected source type %q to be rejected", bad)
		}
	}

	// Target Redis key must not exist.
	if err := checkTargetRedisAbsent("k", "none"); err != nil {
		t.Fatalf("absent target key rejected: %v", err)
	}
	for _, existing := range []string{"hash", "string", "list", "set", "zset"} {
		if err := checkTargetRedisAbsent("k", existing); err == nil {
			t.Fatalf("expected existing target type %q to be rejected", existing)
		}
	}

	// Temp key prefix and uniqueness.
	k1 := tempRedisKey("user")
	k2 := tempRedisKey("user")
	if !strings.HasPrefix(k1, "__bbolt_import_tmp__:") || !strings.HasSuffix(k1, ":user") {
		t.Fatalf("tempRedisKey(user) = %q", k1)
	}
	if k1 == k2 {
		t.Fatalf("tempRedisKey returned duplicate keys: %q", k1)
	}

	// Atomic publish script argument ordering.
	keys, argv := buildAtomicPublishArgs([]stagedRedisHash{
		{hash: "key", tempKey: "tmp1", written: 100},
		{hash: "user", tempKey: "tmp2", written: 200},
	})
	if len(keys) != 4 || keys[0] != "key" || keys[1] != "tmp1" || keys[2] != "user" || keys[3] != "tmp2" {
		t.Fatalf("buildAtomicPublishArgs keys = %v", keys)
	}
	if len(argv) != 2 || argv[0] != int64(100) || argv[1] != int64(200) {
		t.Fatalf("buildAtomicPublishArgs argv = %v", argv)
	}

	// parseHashNames deduplication and validation.
	names, err := parseHashNames(" key , user , key , ")
	if err != nil || len(names) != 2 || names[0] != "key" || names[1] != "user" {
		t.Fatalf("parseHashNames = %v, %v; want [key user], nil", names, err)
	}
	if _, err := parseHashNames(" , "); err == nil {
		t.Fatalf("expected error on empty --keys")
	}

	// Subcommand -h returns flag.ErrHelp.
	if err := runRedisToBbolt([]string{"-h"}); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("redis-to-bbolt -h err = %v; want flag.ErrHelp", err)
	}
	if err := runBboltToRedis([]string{"-h"}); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("bbolt-to-redis -h err = %v; want flag.ErrHelp", err)
	}
}
