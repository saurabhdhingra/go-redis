# go-redis — a Redis server, from scratch, in Go

A working subset of Redis: it speaks the real **RESP** wire protocol, so you can point
`redis-cli` (or any Redis client) at it and run strings, lists, hashes, sets, streams,
transactions, TTLs, and more. It's small enough to read in one sitting — this README is written to
be a **study guide** to the code.

```bash
go run .                 # starts on :6379
redis-cli -p 6379        # talk to it with the real Redis CLI
```

```
127.0.0.1:6379> SET name saurabh
OK
127.0.0.1:6379> GET name
"saurabh"
127.0.0.1:6379> RPUSH tasks a b c
(integer) 3
127.0.0.1:6379> HSET user:1 name Ada age 30
(integer) 2
127.0.0.1:6379> MULTI
OK
127.0.0.1:6379> INCR counter
QUEUED
127.0.0.1:6379> EXEC
1) (integer) 1
```

---

## How to study this repo (read in this order)

The whole server is **four small packages**. Read them in this order and you'll understand the
entire thing:

| # | File | What it teaches |
|---|------|-----------------|
| 1 | `resp/value.go` | The `Value` type — one struct that represents every RESP type (string, error, integer, bulk, array). |
| 2 | `resp/resp.go` | **The protocol.** `Read()` parses bytes off the wire into a `Value`; `Respond()` serializes a `Value` back. This is the heart of Redis compatibility. |
| 3 | `store/` | **The database.** `Data` is a tagged union (one struct, a `Type` field). `kvstore.go` + `extra.go` are the data-structure operations (strings, lists, hashes, sets, streams, TTL), each guarded by a `sync.RWMutex`. |
| 4 | `server/commands.go` | **The command layer.** `executeCommand(cmd, args)` is a big `switch` mapping a command name to a store call and a RESP reply. |
| 5 | `server/server.go` | **The connection loop.** One goroutine per client: read a `Value`, dispatch it, write the reply. Also handles `MULTI`/`EXEC` and blocking `BLPOP`. |
| 6 | `main.go` | Wires it together: parse flags, open a TCP listener, `go` a handler per connection. |

### The RESP protocol in 60 seconds
Every Redis message is one of five types, each prefixed by a byte and terminated by `\r\n`:

```
+OK\r\n                      simple string   → Value{Type:"string"}
-ERR something\r\n           error           → Value{Type:"error"}
:42\r\n                      integer         → Value{Type:"integer"}
$3\r\nfoo\r\n                 bulk string     → Value{Type:"bulk"}
*2\r\n$3\r\nGET\r\n$1\r\nx\r\n  array         → Value{Type:"array"}  (how commands arrive)
```

A client sends a command as an **array of bulk strings** (`*2 $3 GET $1 x` = `GET x`).
`resp.Read()` parses that recursively; `executeCommand` runs it; `resp.Respond()` writes the reply.

### Concurrency model
- One **goroutine per connection** (`go server.HandleConnectionWithRole(...)` in `main.go`).
- A single shared `KeyValueStore` protected by a `sync.RWMutex` — reads take `RLock`, writes take
  `Lock`. That's what makes concurrent clients safe.

---

## Supported commands

**Strings:** `SET` (with `EX`/`PX`/`NX`/`XX`), `GET`, `SETNX`, `APPEND`, `STRLEN`, `INCR`, `DECR`,
`INCRBY`, `DECRBY`, `MGET`, `MSET`.

**Keyspace:** `DEL`, `EXISTS`, `EXPIRE`, `TTL`, `PTTL`, `PERSIST`, `KEYS` (glob `*`/`?`), `TYPE`,
`DBSIZE`, `FLUSHALL`/`FLUSHDB`.

**Lists:** `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `BLPOP` (blocking).

**Hashes:** `HSET`, `HGET`, `HGETALL`, `HDEL`, `HLEN`.

**Sets:** `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`.

**Streams:** `XADD`, `XRANGE`, `XREAD`.

**Transactions:** `MULTI`, `EXEC`, `DISCARD` (every command runs inside `EXEC`, not just `INCR`).

**Server / connection:** `PING`, `ECHO`, `INFO`, `COMMAND`, `CONFIG`, `SELECT`.

TTLs are enforced **lazily** — an expired key is removed the next time it's touched.

---

## Run, test, and poke at it

```bash
go run .                         # start the server (:6379)
go run . --port 6400             # custom port
go run . --replicaof host:port   # advertise as a replica in INFO (role only)

go test ./...                    # unit tests over the command layer
go vet ./...
```

With a client:
```bash
redis-cli -p 6379 ping
redis-cli -p 6379 set k v
redis-cli -p 6379 keys '*'
```

Without a client, raw RESP works too:
```bash
printf '*1\r\n$4\r\nPING\r\n' | nc 127.0.0.1 6379
# +PONG
```

---

## What's intentionally simplified (good exercises)

This is a learning server, not production Redis. Notable gaps — each is a nice next step:

- **No persistence** (RDB/AOF). State lives in memory; a restart clears it.
- **Replication is cosmetic** — `--replicaof` only changes what `INFO` reports; there's no real
  master→replica stream.
- **`XREAD BLOCK` and sorted sets (`ZADD`…) aren't implemented.**
- **No pub/sub, scripting, or clustering.**
- `BLPOP` blocks by polling (simple, not the most efficient design).

If you want to extend it, the shape makes it easy: add a store method in `store/`, then a `case`
in `server/commands.go` — the protocol and connection layers don't need to change.

---

## Layout

```
main.go              # listener + per-connection goroutines
resp/
  value.go           # the RESP Value type
  resp.go            # Read() / Respond() — the wire protocol
store/
  data.go            # Data (tagged union) + StreamEntry
  kvstore.go         # strings, lists, streams (original)
  extra.go           # keyspace, hashes, sets, more string/list ops
  errors.go          # Redis-style error values
server/
  server.go          # connection loop, MULTI/EXEC, BLPOP
  commands.go        # executeCommand — the command dispatch
  commands_test.go   # command-layer tests
```
