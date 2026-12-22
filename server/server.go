package server

import (
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/saurabhdhingra/go-redis/resp"
	"github.com/saurabhdhingra/go-redis/store"
)

// ServerInfo carries replication role info into command handling (used by INFO).
type ServerInfo struct {
	Role       string
	MasterAddr string
}

func HandleConnectionWithRole(conn net.Conn, store *store.KeyValueStore, role, masterAddr string) {
	HandleConnectionWithInfo(conn, store, &ServerInfo{Role: role, MasterAddr: masterAddr})
}

func HandleConnectionWithInfo(conn net.Conn, kv *store.KeyValueStore, info *ServerInfo) {
	defer conn.Close()

	respReader := resp.NewResp(conn)

	// Per-connection transaction state.
	inTransaction := false
	var queued [][]resp.Value

	for {
		value, err := respReader.Read()
		if err != nil {
			if err != io.EOF {
				fmt.Println("Error reading RESP:", err)
			}
			return
		}

		if value.Type != "array" || len(value.Array) == 0 {
			resp.Respond(conn, resp.Value{Type: "error", Str: "ERR invalid command format"})
			continue
		}

		cmd := strings.ToUpper(value.Array[0].Bulk)
		args := value.Array[1:]

		// Queue commands while in a transaction (except the control commands).
		if inTransaction && cmd != "EXEC" && cmd != "DISCARD" && cmd != "MULTI" {
			queued = append(queued, value.Array)
			resp.Respond(conn, resp.Value{Type: "string", Str: "QUEUED"})
			continue
		}

		switch cmd {
		case "MULTI":
			if inTransaction {
				resp.Respond(conn, resp.Value{Type: "error", Str: "ERR MULTI calls can not be nested"})
				continue
			}
			inTransaction = true
			queued = nil
			resp.Respond(conn, resp.Value{Type: "string", Str: "OK"})

		case "DISCARD":
			if !inTransaction {
				resp.Respond(conn, resp.Value{Type: "error", Str: "ERR DISCARD without MULTI"})
				continue
			}
			inTransaction = false
			queued = nil
			resp.Respond(conn, resp.Value{Type: "string", Str: "OK"})

		case "EXEC":
			if !inTransaction {
				resp.Respond(conn, resp.Value{Type: "error", Str: "ERR EXEC without MULTI"})
				continue
			}
			results := make([]resp.Value, len(queued))
			for i, c := range queued {
				results[i] = executeCommand(info, kv, strings.ToUpper(c[0].Bulk), c[1:])
			}
			inTransaction = false
			queued = nil
			resp.Respond(conn, resp.Value{Type: "array", Array: results})

		case "BLPOP":
			resp.Respond(conn, blpop(kv, args))

		default:
			resp.Respond(conn, executeCommand(info, kv, cmd, args))
		}
	}
}

// blpop implements a blocking LPOP by polling the store until an element is
// available or the timeout elapses (timeout 0 blocks indefinitely).
func blpop(kv *store.KeyValueStore, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return wrongArgs("BLPOP")
	}
	keys := bulks(args[:len(args)-1])
	timeoutSecs, err := strconv.Atoi(args[len(args)-1].Bulk)
	if err != nil || timeoutSecs < 0 {
		return errv("ERR timeout is not a float or out of range")
	}

	deadline := time.Time{}
	if timeoutSecs > 0 {
		deadline = time.Now().Add(time.Duration(timeoutSecs) * time.Second)
	}

	for {
		result, poppedKey, err := kv.BLPOP(keys, 0)
		if err != nil {
			return errv(err.Error())
		}
		if result != nil {
			return arr([]resp.Value{bulk(poppedKey), bulk(result[0])})
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return nilv()
		}
		time.Sleep(50 * time.Millisecond)
	}
}
