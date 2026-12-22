package store

import (
	"strconv"
	"time"
)

// expired reports whether a Data has a set, past expiration.
func expired(d Data) bool {
	return !d.Expiration.IsZero() && time.Now().After(d.Expiration)
}

// live fetches a key's Data, lazily deleting it if expired. Caller must hold the lock.
func (kv *KeyValueStore) live(key string) (Data, bool) {
	d, ok := kv.data[key]
	if !ok {
		return Data{}, false
	}
	if expired(d) {
		delete(kv.data, key)
		return Data{}, false
	}
	return d, true
}

// ---------------------------------------------------------------------------
// Keyspace
// ---------------------------------------------------------------------------

// DEL removes the given keys, returning the number actually removed.
func (kv *KeyValueStore) DEL(keys []string) int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	n := 0
	for _, k := range keys {
		if _, ok := kv.live(k); ok {
			delete(kv.data, k)
			n++
		}
	}
	return n
}

// EXISTS returns how many of the given keys exist (counting duplicates).
func (kv *KeyValueStore) EXISTS(keys []string) int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	n := 0
	for _, k := range keys {
		if _, ok := kv.live(k); ok {
			n++
		}
	}
	return n
}

// EXPIRE sets a key's TTL in seconds. Returns true if the key existed.
func (kv *KeyValueStore) EXPIRE(key string, seconds int) bool {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return false
	}
	d.Expiration = time.Now().Add(time.Duration(seconds) * time.Second)
	kv.data[key] = d
	return true
}

// TTL returns remaining seconds, -1 if no expiry, -2 if no key.
func (kv *KeyValueStore) TTL(key string) int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return -2
	}
	if d.Expiration.IsZero() {
		return -1
	}
	return int(time.Until(d.Expiration).Seconds())
}

// PTTL returns remaining milliseconds, -1 if no expiry, -2 if no key.
func (kv *KeyValueStore) PTTL(key string) int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return -2
	}
	if d.Expiration.IsZero() {
		return -1
	}
	return int(time.Until(d.Expiration).Milliseconds())
}

// PERSIST removes a key's TTL. Returns true if a TTL was removed.
func (kv *KeyValueStore) PERSIST(key string) bool {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok || d.Expiration.IsZero() {
		return false
	}
	d.Expiration = time.Time{}
	kv.data[key] = d
	return true
}

// KEYS returns all live keys matching a glob-ish pattern ("*" supported).
func (kv *KeyValueStore) KEYS(pattern string) []string {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	out := []string{}
	for k, d := range kv.data {
		if expired(d) {
			delete(kv.data, k)
			continue
		}
		if matchPattern(pattern, k) {
			out = append(out, k)
		}
	}
	return out
}

// DBSIZE returns the number of live keys.
func (kv *KeyValueStore) DBSIZE() int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	n := 0
	for k, d := range kv.data {
		if expired(d) {
			delete(kv.data, k)
			continue
		}
		n++
	}
	return n
}

// FLUSHALL removes all keys.
func (kv *KeyValueStore) FLUSHALL() {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.data = make(map[string]Data)
}

// matchPattern supports '*' (any run) and '?' (one char) — enough for KEYS.
func matchPattern(pattern, s string) bool {
	// Fast path.
	if pattern == "*" {
		return true
	}
	return globMatch([]rune(pattern), []rune(s))
}

func globMatch(p, s []rune) bool {
	for len(p) > 0 {
		switch p[0] {
		case '*':
			if globMatch(p[1:], s) {
				return true
			}
			if len(s) > 0 {
				return globMatch(p, s[1:])
			}
			return false
		case '?':
			if len(s) == 0 {
				return false
			}
			p, s = p[1:], s[1:]
		default:
			if len(s) == 0 || p[0] != s[0] {
				return false
			}
			p, s = p[1:], s[1:]
		}
	}
	return len(s) == 0
}

// ---------------------------------------------------------------------------
// Strings
// ---------------------------------------------------------------------------

// INCRBY increments (or creates) an integer key by n.
func (kv *KeyValueStore) INCRBY(key string, n int) (int, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	cur := 0
	if d, ok := kv.live(key); ok {
		if d.Type != "string" {
			return 0, errWrongType
		}
		v, err := strconv.Atoi(d.Value)
		if err != nil {
			return 0, errNotInt
		}
		cur = v
	}
	cur += n
	kv.data[key] = Data{Type: "string", Value: strconv.Itoa(cur)}
	return cur, nil
}

// APPEND appends to a string value (creating it), returning the new length.
func (kv *KeyValueStore) APPEND(key, suffix string) (int, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if ok && d.Type != "string" {
		return 0, errWrongType
	}
	d.Type = "string"
	d.Value += suffix
	kv.data[key] = d
	return len(d.Value), nil
}

// STRLEN returns the length of a string value (0 if absent).
func (kv *KeyValueStore) STRLEN(key string) (int, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return 0, nil
	}
	if d.Type != "string" {
		return 0, errWrongType
	}
	return len(d.Value), nil
}

// SETNX sets a key only if it does not already exist. Returns true if set.
func (kv *KeyValueStore) SETNX(key, value string) bool {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if _, ok := kv.live(key); ok {
		return false
	}
	kv.data[key] = Data{Type: "string", Value: value}
	return true
}

// ---------------------------------------------------------------------------
// Lists (RPUSH / RPOP complement the existing LPUSH / LPOP)
// ---------------------------------------------------------------------------

func (kv *KeyValueStore) RPUSH(key string, elements []string) (int, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok || d.Type != "list" {
		d = Data{Type: "list", List: []string{}}
	}
	d.List = append(d.List, elements...)
	kv.data[key] = d
	return len(d.List), nil
}

func (kv *KeyValueStore) RPOP(key string) (string, bool, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok || d.Type != "list" || len(d.List) == 0 {
		return "", false, nil
	}
	val := d.List[len(d.List)-1]
	d.List = d.List[:len(d.List)-1]
	kv.data[key] = d
	return val, true, nil
}

// ---------------------------------------------------------------------------
// Hashes
// ---------------------------------------------------------------------------

// HSET sets field/value pairs, returning the number of NEW fields added.
func (kv *KeyValueStore) HSET(key string, pairs map[string]string) (int, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok || d.Type != "hash" {
		d = Data{Type: "hash", Hash: map[string]string{}}
	}
	if d.Hash == nil {
		d.Hash = map[string]string{}
	}
	added := 0
	for f, v := range pairs {
		if _, exists := d.Hash[f]; !exists {
			added++
		}
		d.Hash[f] = v
	}
	kv.data[key] = d
	return added, nil
}

func (kv *KeyValueStore) HGET(key, field string) (string, bool, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return "", false, nil
	}
	if d.Type != "hash" {
		return "", false, errWrongType
	}
	v, exists := d.Hash[field]
	return v, exists, nil
}

func (kv *KeyValueStore) HGETALL(key string) (map[string]string, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return map[string]string{}, nil
	}
	if d.Type != "hash" {
		return nil, errWrongType
	}
	return d.Hash, nil
}

func (kv *KeyValueStore) HDEL(key string, fields []string) (int, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return 0, nil
	}
	if d.Type != "hash" {
		return 0, errWrongType
	}
	n := 0
	for _, f := range fields {
		if _, exists := d.Hash[f]; exists {
			delete(d.Hash, f)
			n++
		}
	}
	kv.data[key] = d
	return n, nil
}

func (kv *KeyValueStore) HLEN(key string) (int, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return 0, nil
	}
	if d.Type != "hash" {
		return 0, errWrongType
	}
	return len(d.Hash), nil
}

// ---------------------------------------------------------------------------
// Sets
// ---------------------------------------------------------------------------

// SADD adds members, returning the number of NEW members added.
func (kv *KeyValueStore) SADD(key string, members []string) (int, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok || d.Type != "set" {
		d = Data{Type: "set", Set: map[string]struct{}{}}
	}
	if d.Set == nil {
		d.Set = map[string]struct{}{}
	}
	added := 0
	for _, m := range members {
		if _, exists := d.Set[m]; !exists {
			d.Set[m] = struct{}{}
			added++
		}
	}
	kv.data[key] = d
	return added, nil
}

func (kv *KeyValueStore) SREM(key string, members []string) (int, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return 0, nil
	}
	if d.Type != "set" {
		return 0, errWrongType
	}
	n := 0
	for _, m := range members {
		if _, exists := d.Set[m]; exists {
			delete(d.Set, m)
			n++
		}
	}
	kv.data[key] = d
	return n, nil
}

func (kv *KeyValueStore) SMEMBERS(key string) ([]string, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return []string{}, nil
	}
	if d.Type != "set" {
		return nil, errWrongType
	}
	out := make([]string, 0, len(d.Set))
	for m := range d.Set {
		out = append(out, m)
	}
	return out, nil
}

func (kv *KeyValueStore) SISMEMBER(key, member string) (bool, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return false, nil
	}
	if d.Type != "set" {
		return false, errWrongType
	}
	_, exists := d.Set[member]
	return exists, nil
}

func (kv *KeyValueStore) SCARD(key string) (int, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	d, ok := kv.live(key)
	if !ok {
		return 0, nil
	}
	if d.Type != "set" {
		return 0, errWrongType
	}
	return len(d.Set), nil
}
