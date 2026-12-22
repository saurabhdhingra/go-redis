package server

import (
	"strconv"
	"strings"
	"time"

	"github.com/saurabhdhingra/go-redis/resp"
	"github.com/saurabhdhingra/go-redis/store"
)

func str(s string) resp.Value  { return resp.Value{Type: "string", Str: s} }
func errv(s string) resp.Value { return resp.Value{Type: "error", Str: s} }
func bulk(s string) resp.Value { return resp.Value{Type: "bulk", Bulk: s} }
func intv(n int) resp.Value    { return resp.Value{Type: "integer", Num: n} }
func nilv() resp.Value         { return resp.Value{Type: "nil"} }
func arr(a []resp.Value) resp.Value {
	return resp.Value{Type: "array", Array: a}
}

func wrongArgs(cmd string) resp.Value {
	return errv("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
}

// executeCommand runs a single command against the store and returns its RESP
// reply. Both the normal request path and MULTI/EXEC go through here, so every
// command behaves identically inside and outside a transaction.
func executeCommand(info *ServerInfo, kv *store.KeyValueStore, cmd string, args []resp.Value) resp.Value {
	switch cmd {

	// ---- Connection / server ----
	case "PING":
		if len(args) == 1 {
			return bulk(args[0].Bulk)
		}
		return str("PONG")
	case "ECHO":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		return bulk(args[0].Bulk)
	case "COMMAND":
		// redis-cli sends COMMAND DOCS on connect; reply with an empty array.
		return arr([]resp.Value{})
	case "CONFIG":
		// Minimal CONFIG GET so clients that probe it don't error.
		if len(args) >= 1 && strings.ToUpper(args[0].Bulk) == "GET" {
			return arr([]resp.Value{})
		}
		return str("OK")
	case "SELECT":
		return str("OK")
	case "DBSIZE":
		return intv(kv.DBSIZE())
	case "FLUSHALL", "FLUSHDB":
		kv.FLUSHALL()
		return str("OK")
	case "INFO":
		lines := []string{"role:" + info.Role}
		if info.Role == "master" {
			lines = append(lines,
				"connected_slaves:0",
				"master_replid:0000000000000000000000000000000000000000",
				"master_repl_offset:0")
		} else {
			lines = append(lines, "master_host:"+info.MasterAddr, "master_link_status:up")
		}
		return bulk(strings.Join(lines, "\r\n"))

	// ---- Strings ----
	case "SET":
		return cmdSet(kv, args)
	case "GET":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		if v, ok := kv.GET(args[0].Bulk); ok {
			return bulk(v)
		}
		return nilv()
	case "SETNX":
		if len(args) != 2 {
			return wrongArgs(cmd)
		}
		if kv.SETNX(args[0].Bulk, args[1].Bulk) {
			return intv(1)
		}
		return intv(0)
	case "APPEND":
		if len(args) != 2 {
			return wrongArgs(cmd)
		}
		n, err := kv.APPEND(args[0].Bulk, args[1].Bulk)
		if err != nil {
			return errv(err.Error())
		}
		return intv(n)
	case "STRLEN":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		n, err := kv.STRLEN(args[0].Bulk)
		if err != nil {
			return errv(err.Error())
		}
		return intv(n)
	case "INCR":
		return incrBy(kv, args, 1, cmd)
	case "DECR":
		return incrBy(kv, args, -1, cmd)
	case "INCRBY":
		return incrByN(kv, args, 1, cmd)
	case "DECRBY":
		return incrByN(kv, args, -1, cmd)
	case "MGET":
		if len(args) < 1 {
			return wrongArgs(cmd)
		}
		out := make([]resp.Value, len(args))
		for i, a := range args {
			if v, ok := kv.GET(a.Bulk); ok {
				out[i] = bulk(v)
			} else {
				out[i] = nilv()
			}
		}
		return arr(out)
	case "MSET":
		if len(args) < 2 || len(args)%2 != 0 {
			return wrongArgs(cmd)
		}
		for i := 0; i < len(args); i += 2 {
			kv.SET(args[i].Bulk, args[i+1].Bulk, time.Time{})
		}
		return str("OK")

	// ---- Keyspace ----
	case "DEL":
		if len(args) < 1 {
			return wrongArgs(cmd)
		}
		return intv(kv.DEL(bulks(args)))
	case "EXISTS":
		if len(args) < 1 {
			return wrongArgs(cmd)
		}
		return intv(kv.EXISTS(bulks(args)))
	case "EXPIRE":
		if len(args) != 2 {
			return wrongArgs(cmd)
		}
		secs, err := strconv.Atoi(args[1].Bulk)
		if err != nil {
			return errv("ERR value is not an integer or out of range")
		}
		if kv.EXPIRE(args[0].Bulk, secs) {
			return intv(1)
		}
		return intv(0)
	case "TTL":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		return intv(kv.TTL(args[0].Bulk))
	case "PTTL":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		return intv(kv.PTTL(args[0].Bulk))
	case "PERSIST":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		if kv.PERSIST(args[0].Bulk) {
			return intv(1)
		}
		return intv(0)
	case "KEYS":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		return arrOfBulks(kv.KEYS(args[0].Bulk))
	case "TYPE":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		t := kv.TYPE(args[0].Bulk)
		if t == "" {
			t = "none"
		}
		return str(t)

	// ---- Lists ----
	case "LPUSH":
		if len(args) < 2 {
			return wrongArgs(cmd)
		}
		n, err := kv.LPUSH(args[0].Bulk, bulks(args[1:]))
		return intOrErr(n, err)
	case "RPUSH":
		if len(args) < 2 {
			return wrongArgs(cmd)
		}
		n, err := kv.RPUSH(args[0].Bulk, bulks(args[1:]))
		return intOrErr(n, err)
	case "LPOP":
		return popCmd(kv.LPOP, args, cmd)
	case "RPOP":
		return popCmd(kv.RPOP, args, cmd)
	case "LLEN":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		n, err := kv.LLEN(args[0].Bulk)
		return intOrErr(n, err)
	case "LRANGE":
		if len(args) != 3 {
			return wrongArgs(cmd)
		}
		start, e1 := strconv.Atoi(args[1].Bulk)
		end, e2 := strconv.Atoi(args[2].Bulk)
		if e1 != nil || e2 != nil {
			return errv("ERR value is not an integer or out of range")
		}
		list, err := kv.LRANGE(args[0].Bulk, start, end)
		if err != nil {
			return errv(err.Error())
		}
		return arrOfBulks(list)

	// ---- Hashes ----
	case "HSET":
		if len(args) < 3 || (len(args)-1)%2 != 0 {
			return wrongArgs(cmd)
		}
		pairs := map[string]string{}
		for i := 1; i < len(args); i += 2 {
			pairs[args[i].Bulk] = args[i+1].Bulk
		}
		n, err := kv.HSET(args[0].Bulk, pairs)
		return intOrErr(n, err)
	case "HGET":
		if len(args) != 2 {
			return wrongArgs(cmd)
		}
		v, ok, err := kv.HGET(args[0].Bulk, args[1].Bulk)
		if err != nil {
			return errv(err.Error())
		}
		if !ok {
			return nilv()
		}
		return bulk(v)
	case "HGETALL":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		m, err := kv.HGETALL(args[0].Bulk)
		if err != nil {
			return errv(err.Error())
		}
		out := []resp.Value{}
		for k, v := range m {
			out = append(out, bulk(k), bulk(v))
		}
		return arr(out)
	case "HDEL":
		if len(args) < 2 {
			return wrongArgs(cmd)
		}
		n, err := kv.HDEL(args[0].Bulk, bulks(args[1:]))
		return intOrErr(n, err)
	case "HLEN":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		n, err := kv.HLEN(args[0].Bulk)
		return intOrErr(n, err)

	// ---- Sets ----
	case "SADD":
		if len(args) < 2 {
			return wrongArgs(cmd)
		}
		n, err := kv.SADD(args[0].Bulk, bulks(args[1:]))
		return intOrErr(n, err)
	case "SREM":
		if len(args) < 2 {
			return wrongArgs(cmd)
		}
		n, err := kv.SREM(args[0].Bulk, bulks(args[1:]))
		return intOrErr(n, err)
	case "SMEMBERS":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		m, err := kv.SMEMBERS(args[0].Bulk)
		if err != nil {
			return errv(err.Error())
		}
		return arrOfBulks(m)
	case "SISMEMBER":
		if len(args) != 2 {
			return wrongArgs(cmd)
		}
		ok, err := kv.SISMEMBER(args[0].Bulk, args[1].Bulk)
		if err != nil {
			return errv(err.Error())
		}
		if ok {
			return intv(1)
		}
		return intv(0)
	case "SCARD":
		if len(args) != 1 {
			return wrongArgs(cmd)
		}
		n, err := kv.SCARD(args[0].Bulk)
		return intOrErr(n, err)

	// ---- Streams ----
	case "XADD":
		return cmdXAdd(kv, args)
	case "XRANGE":
		return cmdXRange(kv, args)
	case "XREAD":
		return cmdXRead(kv, args)

	default:
		return errv("ERR unknown command '" + strings.ToLower(cmd) + "'")
	}
}

// ---- helpers ----

func bulks(args []resp.Value) []string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = a.Bulk
	}
	return out
}

func arrOfBulks(items []string) resp.Value {
	out := make([]resp.Value, len(items))
	for i, s := range items {
		out[i] = bulk(s)
	}
	return arr(out)
}

func intOrErr(n int, err error) resp.Value {
	if err != nil {
		return errv(err.Error())
	}
	return intv(n)
}

func popCmd(fn func(string) (string, bool, error), args []resp.Value, cmd string) resp.Value {
	if len(args) != 1 {
		return wrongArgs(cmd)
	}
	v, ok, err := fn(args[0].Bulk)
	if err != nil {
		return errv(err.Error())
	}
	if !ok {
		return nilv()
	}
	return bulk(v)
}

func incrBy(kv *store.KeyValueStore, args []resp.Value, delta int, cmd string) resp.Value {
	if len(args) != 1 {
		return wrongArgs(cmd)
	}
	n, err := kv.INCRBY(args[0].Bulk, delta)
	return intOrErr(n, err)
}

func incrByN(kv *store.KeyValueStore, args []resp.Value, sign int, cmd string) resp.Value {
	if len(args) != 2 {
		return wrongArgs(cmd)
	}
	amt, err := strconv.Atoi(args[1].Bulk)
	if err != nil {
		return errv("ERR value is not an integer or out of range")
	}
	n, err := kv.INCRBY(args[0].Bulk, sign*amt)
	return intOrErr(n, err)
}

func cmdSet(kv *store.KeyValueStore, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return wrongArgs("SET")
	}
	key, val := args[0].Bulk, args[1].Bulk
	expiration := time.Time{}
	nx, xx := false, false

	for i := 2; i < len(args); i++ {
		switch strings.ToUpper(args[i].Bulk) {
		case "EX", "PX":
			unit := strings.ToUpper(args[i].Bulk)
			if i+1 >= len(args) {
				return errv("ERR syntax error")
			}
			n, err := strconv.Atoi(args[i+1].Bulk)
			if err != nil || n <= 0 {
				return errv("ERR invalid expire time in 'set' command")
			}
			if unit == "EX" {
				expiration = time.Now().Add(time.Duration(n) * time.Second)
			} else {
				expiration = time.Now().Add(time.Duration(n) * time.Millisecond)
			}
			i++
		case "NX":
			nx = true
		case "XX":
			xx = true
		default:
			return errv("ERR syntax error")
		}
	}

	_, exists := kv.GET(key)
	if nx && exists {
		return nilv()
	}
	if xx && !exists {
		return nilv()
	}
	kv.SET(key, val, expiration)
	return str("OK")
}

func cmdXAdd(kv *store.KeyValueStore, args []resp.Value) resp.Value {
	if len(args) < 3 || (len(args)-2)%2 != 0 {
		return wrongArgs("XADD")
	}
	fields := map[string]string{}
	for i := 2; i < len(args); i += 2 {
		fields[args[i].Bulk] = args[i+1].Bulk
	}
	id, err := kv.XADD(args[0].Bulk, args[1].Bulk, fields)
	if err != nil {
		return errv(err.Error())
	}
	return bulk(id)
}

func cmdXRange(kv *store.KeyValueStore, args []resp.Value) resp.Value {
	if len(args) < 3 || len(args) > 5 {
		return wrongArgs("XRANGE")
	}
	count := 0
	if len(args) == 5 && strings.ToUpper(args[3].Bulk) == "COUNT" {
		count, _ = strconv.Atoi(args[4].Bulk)
	}
	entries, err := kv.XRANGE(args[0].Bulk, args[1].Bulk, args[2].Bulk, count)
	if err != nil {
		return errv(err.Error())
	}
	out := make([]resp.Value, len(entries))
	for i, e := range entries {
		fields := []resp.Value{bulk(e.ID)}
		for k, v := range e.Fields {
			fields = append(fields, bulk(k), bulk(v))
		}
		out[i] = arr(fields)
	}
	return arr(out)
}

func cmdXRead(kv *store.KeyValueStore, args []resp.Value) resp.Value {
	count := 0
	var streamsIdx int = -1
	for i := 0; i < len(args); i++ {
		u := strings.ToUpper(args[i].Bulk)
		if u == "COUNT" && i+1 < len(args) {
			count, _ = strconv.Atoi(args[i+1].Bulk)
			i++
		} else if u == "BLOCK" && i+1 < len(args) {
			i++ // blocking is not supported in this build; ignore the value
		} else if u == "STREAMS" {
			streamsIdx = i
			break
		}
	}
	if streamsIdx < 0 || streamsIdx+1 >= len(args) {
		return errv("ERR syntax error in 'xread' command")
	}
	rest := args[streamsIdx+1:]
	if len(rest)%2 != 0 {
		return errv("ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified.")
	}
	half := len(rest) / 2
	streamsMap := map[string]string{}
	for i := 0; i < half; i++ {
		streamsMap[rest[i].Bulk] = rest[half+i].Bulk
	}
	entriesMap, err := kv.XREAD(streamsMap, count, 0)
	if err != nil {
		return errv(err.Error())
	}
	out := []resp.Value{}
	for stream, entries := range entriesMap {
		re := make([]resp.Value, len(entries))
		for i, e := range entries {
			fields := []resp.Value{bulk(e.ID)}
			for k, v := range e.Fields {
				fields = append(fields, bulk(k), bulk(v))
			}
			re[i] = arr(fields)
		}
		out = append(out, arr([]resp.Value{bulk(stream), arr(re)}))
	}
	return arr(out)
}
