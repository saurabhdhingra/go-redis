package server

import (
	"testing"

	"github.com/saurabhdhingra/go-redis/resp"
	"github.com/saurabhdhingra/go-redis/store"
)

func a(items ...string) []resp.Value {
	out := make([]resp.Value, len(items))
	for i, s := range items {
		out[i] = resp.Value{Type: "bulk", Bulk: s}
	}
	return out
}

func run(t *testing.T, kv *store.KeyValueStore, cmd string, args ...string) resp.Value {
	t.Helper()
	return executeCommand(&ServerInfo{Role: "master"}, kv, cmd, a(args...))
}

func TestStringCommands(t *testing.T) {
	kv := store.NewKeyValueStore()

	if got := run(t, kv, "SET", "k", "v"); got.Str != "OK" {
		t.Fatalf("SET => %+v", got)
	}
	if got := run(t, kv, "GET", "k"); got.Bulk != "v" {
		t.Fatalf("GET => %+v", got)
	}
	if got := run(t, kv, "GET", "missing"); got.Type != "nil" {
		t.Fatalf("GET missing => %+v", got)
	}
	if got := run(t, kv, "APPEND", "k", "x"); got.Num != 2 {
		t.Fatalf("APPEND => %+v", got)
	}
	if got := run(t, kv, "STRLEN", "k"); got.Num != 2 {
		t.Fatalf("STRLEN => %+v", got)
	}
	if got := run(t, kv, "SET", "n", "10"); got.Str != "OK" {
		t.Fatal(got)
	}
	if got := run(t, kv, "INCR", "n"); got.Num != 11 {
		t.Fatalf("INCR => %+v", got)
	}
	if got := run(t, kv, "INCRBY", "n", "5"); got.Num != 16 {
		t.Fatalf("INCRBY => %+v", got)
	}
	if got := run(t, kv, "DECR", "n"); got.Num != 15 {
		t.Fatalf("DECR => %+v", got)
	}
	if got := run(t, kv, "SETNX", "k", "nope"); got.Num != 0 {
		t.Fatalf("SETNX existing => %+v", got)
	}
}

func TestKeyspace(t *testing.T) {
	kv := store.NewKeyValueStore()
	run(t, kv, "SET", "a", "1")
	run(t, kv, "SET", "b", "2")

	if got := run(t, kv, "EXISTS", "a", "b", "c"); got.Num != 2 {
		t.Fatalf("EXISTS => %+v", got)
	}
	if got := run(t, kv, "DBSIZE"); got.Num != 2 {
		t.Fatalf("DBSIZE => %+v", got)
	}
	if got := run(t, kv, "DEL", "a", "c"); got.Num != 1 {
		t.Fatalf("DEL => %+v", got)
	}
	if got := run(t, kv, "EXPIRE", "b", "100"); got.Num != 1 {
		t.Fatalf("EXPIRE => %+v", got)
	}
	if got := run(t, kv, "TTL", "b"); got.Num <= 0 || got.Num > 100 {
		t.Fatalf("TTL => %+v", got)
	}
	if got := run(t, kv, "PERSIST", "b"); got.Num != 1 {
		t.Fatalf("PERSIST => %+v", got)
	}
	if got := run(t, kv, "TTL", "b"); got.Num != -1 {
		t.Fatalf("TTL after persist => %+v", got)
	}
	if got := run(t, kv, "TYPE", "b"); got.Str != "string" {
		t.Fatalf("TYPE => %+v", got)
	}
}

func TestListHashSet(t *testing.T) {
	kv := store.NewKeyValueStore()

	run(t, kv, "RPUSH", "l", "a", "b", "c")
	if got := run(t, kv, "LLEN", "l"); got.Num != 3 {
		t.Fatalf("LLEN => %+v", got)
	}
	if got := run(t, kv, "LRANGE", "l", "0", "-1"); len(got.Array) != 3 || got.Array[0].Bulk != "a" {
		t.Fatalf("LRANGE => %+v", got)
	}
	if got := run(t, kv, "RPOP", "l"); got.Bulk != "c" {
		t.Fatalf("RPOP => %+v", got)
	}

	if got := run(t, kv, "HSET", "h", "f1", "v1", "f2", "v2"); got.Num != 2 {
		t.Fatalf("HSET => %+v", got)
	}
	if got := run(t, kv, "HGET", "h", "f1"); got.Bulk != "v1" {
		t.Fatalf("HGET => %+v", got)
	}
	if got := run(t, kv, "HLEN", "h"); got.Num != 2 {
		t.Fatalf("HLEN => %+v", got)
	}

	if got := run(t, kv, "SADD", "s", "x", "y", "x"); got.Num != 2 {
		t.Fatalf("SADD => %+v", got)
	}
	if got := run(t, kv, "SCARD", "s"); got.Num != 2 {
		t.Fatalf("SCARD => %+v", got)
	}
	if got := run(t, kv, "SISMEMBER", "s", "x"); got.Num != 1 {
		t.Fatalf("SISMEMBER => %+v", got)
	}
	if got := run(t, kv, "SISMEMBER", "s", "z"); got.Num != 0 {
		t.Fatalf("SISMEMBER absent => %+v", got)
	}
}

func TestWrongType(t *testing.T) {
	kv := store.NewKeyValueStore()
	run(t, kv, "SET", "k", "v")
	// A hash op against a string key must return a WRONGTYPE error.
	got := run(t, kv, "HGET", "k", "f")
	if got.Type != "error" {
		t.Fatalf("expected WRONGTYPE error, got %+v", got)
	}
}
