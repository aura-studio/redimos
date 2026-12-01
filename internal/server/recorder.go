package server

import (
	"io"
	"net"

	"github.com/tidwall/redcon"
)

// recorder is the redcon.Conn handed to one command while it runs inside a pipeline
// window. It records the command's reply in memory instead of writing to the
// network, so commands can run concurrently and their replies can still be written
// back in arrival order. Writes go through a real redcon.Writer, so the recorded
// bytes are exactly what the connection would have written.
type recorder struct {
	w    *redcon.Writer
	real redcon.Conn // the underlying connection: identity only, never written

	// closeReq is set when the handler calls Close (QUIT). The window writes the
	// reply first and then closes the real connection, in order.
	closeReq bool
}

var _ redcon.Conn = (*recorder)(nil)

func newRecorder(real redcon.Conn) *recorder {
	return &recorder{w: redcon.NewWriter(io.Discard), real: real}
}

// bytes returns the recorded reply.
func (r *recorder) bytes() []byte { return r.w.Buffer() }

func (r *recorder) WriteError(msg string)       { r.w.WriteError(msg) }
func (r *recorder) WriteString(str string)      { r.w.WriteString(str) }
func (r *recorder) WriteBulk(bulk []byte)       { r.w.WriteBulk(bulk) }
func (r *recorder) WriteBulkString(bulk string) { r.w.WriteBulkString(bulk) }
func (r *recorder) WriteInt(num int)            { r.w.WriteInt(num) }
func (r *recorder) WriteInt64(num int64)        { r.w.WriteInt64(num) }
func (r *recorder) WriteUint64(num uint64)      { r.w.WriteUint64(num) }
func (r *recorder) WriteArray(count int)        { r.w.WriteArray(count) }
func (r *recorder) WriteNull()                  { r.w.WriteNull() }
func (r *recorder) WriteRaw(data []byte)        { r.w.WriteRaw(data) }
func (r *recorder) WriteAny(v interface{})      { r.w.WriteAny(v) }

// Close records the close request; the window closes the real connection after
// writing every reply up to and including this command's.
func (r *recorder) Close() error {
	r.closeReq = true
	return nil
}

func (r *recorder) RemoteAddr() string {
	if r.real == nil {
		return ""
	}
	return r.real.RemoteAddr()
}

func (r *recorder) NetConn() net.Conn {
	if r.real == nil {
		return nil
	}
	return r.real.NetConn()
}

// The remaining methods belong to the connection, not to one command. No handler
// calls them (handlers only write replies and, for QUIT, Close), so they are inert.
func (r *recorder) Context() interface{}           { return nil }
func (r *recorder) SetContext(interface{})         {}
func (r *recorder) SetReadBuffer(int)              {}
func (r *recorder) Detach() redcon.DetachedConn    { return nil }
func (r *recorder) ReadPipeline() []redcon.Command { return nil }
func (r *recorder) PeekPipeline() []redcon.Command { return nil }
