// Package integration holds redimos' end-to-end tests that exercise the real
// redimo -> DynamoDB path (not the in-memory fakes) and, where an oracle is
// configured, compare the proxy byte-for-byte against a live Redis 3.2.
//
// They are gated on environment so a bare `go test ./...` skips them cleanly, and
// they RUN under the Docker harness that provides the endpoints:
//
//	REDIMOS_PROXY_ADDR   host:port of a running redimos proxy (required; else skip)
//	REDIMOS_REDIS_ORACLE host:port of a real Redis 3.2 (optional; differential only)
//	REDIMOS_INTEGRATION_COMMAND_TIMEOUT per-command deadline (default 10s)
//	REDIMOS_INTEGRATION_TTL_TOLERANCE extra TTL/PTTL clock tolerance (default 0)
//
// Three properties are covered, one file each:
//   - charset_test.go      — every value/member/key is byte-for-byte binary-safe
//     across all redimo-backed command families (all 256 byte values).
//   - atomicity_test.go    — concurrent SETNX / INCR are atomic (matching Redis'
//     single-threaded semantics) on the redimo-backed store.
//   - differential_test.go — redimo-backed commands reply byte-for-byte identically
//     to a live Redis 3.2 oracle.
package integration

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"testing"
	"time"
)

// requireIntegrationEnv centralizes the skip-vs-fail decision for an env var that a
// suite in this package needs. It is the single gate every proxyAddr/oracleAddr
// lookup routes through so a misconfigured CI job can never pass green having
// tested nothing:
//
//   - under `go test -short` the suite is skipped fast (no live endpoints touched);
//   - when the named var is set, its value is returned;
//   - when it is unset it is normally skipped, BUT if REDIMOS_REQUIRE_INTEGRATION=1
//     it FAILS loudly (t.Fatal) — CI sets that flag so a missing proxy/oracle turns
//     the job red instead of silently no-op'ing.
//
// skipMsg is the reason printed on a soft skip; failMsg is the loud message on the
// required-but-unset failure.
func requireIntegrationEnv(t *testing.T, name, skipMsg, failMsg string) string {
	t.Helper()
	if testing.Short() {
		t.Skip("integration suite skipped in -short")
	}
	addr := os.Getenv(name)
	if addr == "" {
		if os.Getenv("REDIMOS_REQUIRE_INTEGRATION") == "1" {
			t.Fatal(failMsg)
		}
		t.Skip(skipMsg)
	}
	return addr
}

// proxyAddr returns REDIMOS_PROXY_ADDR or skips the test when it is unset (or fails
// loudly when REDIMOS_REQUIRE_INTEGRATION=1). Also skips under `go test -short`.
func proxyAddr(t *testing.T) string {
	t.Helper()
	return requireIntegrationEnv(t, "REDIMOS_PROXY_ADDR",
		"REDIMOS_PROXY_ADDR not set; skipping integration test",
		"integration required but REDIMOS_PROXY_ADDR unset")
}

// oracleAddr returns REDIMOS_REDIS_ORACLE or skips (used by the differential test),
// or fails loudly when REDIMOS_REQUIRE_INTEGRATION=1. Also skips under `go test -short`.
func oracleAddr(t *testing.T) string {
	t.Helper()
	return requireIntegrationEnv(t, "REDIMOS_REDIS_ORACLE",
		"REDIMOS_REDIS_ORACLE not set; skipping differential test",
		"integration required but REDIMOS_REDIS_ORACLE unset")
}

// respConn is a minimal binary-safe RESP2 client. Unlike a parsing client it
// returns the RAW bytes of each reply, which is exactly what byte-for-byte
// differential and binary-safety assertions need.
type respConn struct {
	t       *testing.T
	addr    string
	conn    net.Conn
	r       *bufio.Reader
	timeout time.Duration
}

func dial(t *testing.T, addr string) *respConn {
	t.Helper()
	timeout := 10 * time.Second
	if value := os.Getenv("REDIMOS_INTEGRATION_COMMAND_TIMEOUT"); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed <= 0 {
			t.Fatalf("invalid REDIMOS_INTEGRATION_COMMAND_TIMEOUT %q", value)
		}
		timeout = parsed
	}
	c := &respConn{t: t, addr: addr, timeout: timeout}
	c.connect()
	t.Cleanup(func() { c.invalidate() })
	return c
}

func (c *respConn) connect() {
	c.t.Helper()
	if c.conn != nil {
		return
	}
	conn, err := net.DialTimeout("tcp", c.addr, 5*time.Second)
	if err != nil {
		c.t.Fatalf("dial %s: %v", c.addr, err)
	}
	c.conn = conn
	c.r = bufio.NewReader(conn)
}

func (c *respConn) invalidate() {
	if c.conn != nil {
		_ = c.conn.Close()
	}
	c.conn = nil
	c.r = nil
}

// do sends a command as a RESP array of bulk strings and returns the raw bytes of
// the single reply. Arguments are binary-safe.
func (c *respConn) do(args ...[]byte) []byte {
	c.connect()
	_ = c.conn.SetDeadline(time.Now().Add(c.timeout))
	var b []byte
	b = append(b, '*')
	b = strconv.AppendInt(b, int64(len(args)), 10)
	b = append(b, '\r', '\n')
	for _, a := range args {
		b = append(b, '$')
		b = strconv.AppendInt(b, int64(len(a)), 10)
		b = append(b, '\r', '\n')
		b = append(b, a...)
		b = append(b, '\r', '\n')
	}
	if _, err := c.conn.Write(b); err != nil {
		c.invalidate()
		return []byte("WRITE-ERR: " + err.Error())
	}
	reply, err := readReply(c.r)
	if err != nil {
		c.invalidate()
		return []byte("READ-ERR: " + err.Error())
	}
	return reply
}

// raw sends payload VERBATIM (an inline command "GET k\r\n", a hand-framed array, a
// zero-length bulk, an odd-cased command, a malformed frame, ...) and returns the raw
// bytes of ONE reply. It is the wire-level counterpart to do() for dimension Q, where
// do()'s canonical array framing cannot express the input under test. Binary-safe.
func (c *respConn) raw(payload []byte) []byte {
	c.connect()
	_ = c.conn.SetDeadline(time.Now().Add(c.timeout))
	if _, err := c.conn.Write(payload); err != nil {
		c.invalidate()
		return []byte("WRITE-ERR: " + err.Error())
	}
	reply, err := readReply(c.r)
	if err != nil {
		c.invalidate()
		return []byte("READ-ERR: " + err.Error())
	}
	return reply
}

// rawReplies sends payload verbatim (typically several commands in one write) and reads
// n replies, concatenating their raw bytes so the comparison covers pipelining reply
// ORDER and framing, not just individual replies.
func (c *respConn) rawReplies(payload []byte, n int) []byte {
	c.connect()
	_ = c.conn.SetDeadline(time.Now().Add(c.timeout))
	if _, err := c.conn.Write(payload); err != nil {
		c.invalidate()
		return []byte("WRITE-ERR: " + err.Error())
	}
	var out []byte
	for i := 0; i < n; i++ {
		reply, err := readReply(c.r)
		if err != nil {
			c.invalidate()
			return append(out, []byte("READ-ERR: "+err.Error())...)
		}
		out = append(out, reply...)
	}
	return out
}

// bulkPayload extracts the payload of a `$<n>\r\n<payload>\r\n` bulk-string reply,
// or reports !ok for a null bulk ($-1) or a non-bulk reply. It is how the charset
// test recovers the exact bytes a GET/LINDEX/HGET returned.
func bulkPayload(reply []byte) (payload []byte, ok bool) {
	if len(reply) == 0 || reply[0] != '$' {
		return nil, false
	}
	i := 1
	for i < len(reply) && reply[i] != '\r' {
		i++
	}
	n, err := strconv.Atoi(string(reply[1:i]))
	if err != nil || n < 0 {
		return nil, false
	}
	start := i + 2 // skip \r\n
	if start+n > len(reply) {
		return nil, false
	}
	return reply[start : start+n], true
}

// readReply reads one complete RESP2 reply and returns all of its raw bytes.
func readReply(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 1 {
		return nil, fmt.Errorf("empty reply line")
	}
	switch line[0] {
	case '+', '-', ':':
		return line, nil
	case '$':
		n, perr := replyLen(line)
		if perr != nil {
			return nil, perr
		}
		if n < 0 { // null bulk $-1
			return line, nil
		}
		body := make([]byte, n+2) // payload + CRLF
		if _, err := io.ReadFull(r, body); err != nil {
			return nil, err
		}
		return append(line, body...), nil
	case '*':
		n, perr := replyLen(line)
		if perr != nil {
			return nil, perr
		}
		out := append([]byte(nil), line...)
		if n < 0 { // null array *-1
			return out, nil
		}
		for i := 0; i < n; i++ {
			el, err := readReply(r)
			if err != nil {
				return nil, err
			}
			out = append(out, el...)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unexpected reply prefix %q", line[0])
	}
}

func replyLen(line []byte) (int, error) {
	// line is "<prefix><number>\r\n"
	end := len(line)
	for end > 0 && (line[end-1] == '\n' || line[end-1] == '\r') {
		end--
	}
	return strconv.Atoi(string(line[1:end]))
}

// bs is a terse []byte literal helper.
func bs(s string) []byte { return []byte(s) }
