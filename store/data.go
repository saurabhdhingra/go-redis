package store

import "time"

type StreamEntry struct {
	ID     string
	Fields map[string]string
}

// Data is the value held at a key. Only the field matching Type is meaningful.
type Data struct {
	Value      string
	List       []string
	Hash       map[string]string
	Set        map[string]struct{}
	Stream     []StreamEntry
	Type       string // "string", "list", "hash", "set", "stream"
	Expiration time.Time
}
