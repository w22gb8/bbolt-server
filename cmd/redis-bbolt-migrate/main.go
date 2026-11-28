package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"example.com/redis-bbolt/internal/store"
)

func usage() {
	fmt.Fprintf(os.Stderr, `redis-bbolt-migrate - strict Redis Hash <-> bbolt bidirectional migration tool

Usage:
  redis-bbolt-migrate redis-to-bbolt [flags]
  redis-bbolt-migrate bbolt-to-redis [flags]

Run "redis-bbolt-migrate <command> -h" for command flags.
`)
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "redis-to-bbolt":
		err = runRedisToBbolt(os.Args[2:])
	case "bbolt-to-redis":
		err = runBboltToRedis(os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		usage()
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		log.Printf("ERROR: %v", err)
		os.Exit(1)
	}
}

func runRedisToBbolt(args []string) error {
	fs := flag.NewFlagSet("redis-to-bbolt", flag.ContinueOnError)
	redisURL := fs.String("redis", "redis://127.0.0.1:6379/0", "Redis URL, e.g. redis://:pass@127.0.0.1:6379/0")
	dbPath := fs.String("db", "./data.db", "bbolt database file")
	keys := fs.String("keys", "key,user", "comma-separated Redis Hash key names")
	batch := fs.Int("batch", 1000, "HSCAN and bbolt batch size (1..10000)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if err := validateBatchSize(*batch); err != nil {
		return err
	}
	hashes, err := parseHashNames(*keys)
	if err != nil {
		return err
	}
	client, err := newRedisClient(*redisURL)
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := checkRedis(ctx, client); err != nil {
		return err
	}
	s, err := store.Open(*dbPath)
	if err != nil {
		return err
	}
	defer s.Close()
	return redisToBbolt(ctx, client, s, hashes, *batch)
}

func runBboltToRedis(args []string) error {
	fs := flag.NewFlagSet("bbolt-to-redis", flag.ContinueOnError)
	redisURL := fs.String("redis", "redis://127.0.0.1:6379/0", "Redis URL, e.g. redis://:pass@127.0.0.1:6379/0")
	dbPath := fs.String("db", "./data.db", "bbolt database file")
	keys := fs.String("keys", "key,user", "comma-separated bbolt bucket names")
	batch := fs.Int("batch", 1000, "Redis HSET batch size (1..10000, capped at 4MiB/batch)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if err := validateBatchSize(*batch); err != nil {
		return err
	}
	hashes, err := parseHashNames(*keys)
	if err != nil {
		return err
	}
	client, err := newRedisClient(*redisURL)
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := checkRedis(ctx, client); err != nil {
		return err
	}
	s, err := store.OpenReadOnly(*dbPath)
	if err != nil {
		return err
	}
	defer s.Close()
	return bboltToRedis(ctx, client, s, hashes, *batch)
}

func init() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
	log.SetOutput(os.Stderr)
}
