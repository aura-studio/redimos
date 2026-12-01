package server

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/tidwall/redcon"
)

// Pipeline window mode.
//
// redcon calls onCommand one command at a time per connection, so a pipeline of N
// commands costs N DynamoDB round trips back to back. When window mode is enabled
// and a connection sends several commands in one read, the connection detaches
// from redcon's loop and is served by a window:
//
//   - The reader (the connection's own goroutine) keeps reading commands. Each one
//     takes a slot in the window (at most W in flight; a full window stops reading),
//     joins the commit queue in arrival order, and is then dispatched by kind.
//   - A shardable command (one key, no connection state; see Options.ShardKey) goes
//     to one of S shard workers chosen by hashing its key. A shard runs its queue
//     in FIFO order, so commands on the same key keep their order while commands
//     on other keys run concurrently.
//   - Any other command is a barrier: the reader waits until every earlier command
//     has finished, then runs it inline. Nothing after it starts until it is done.
//   - The committer writes replies back in arrival order: as soon as the head of
//     the window completes it is written, the window slides, and the network buffer
//     is flushed whenever the next reply is not ready yet.
//
// Each command runs on its own forked Conn whose reply is recorded in memory, so
// the connection observes replies byte-for-byte identical to serial execution.
// Writes to different keys may complete in a different order than they were sent;
// other connections can observe that.

// errProtocolPrefix identifies a redcon protocol error. redcon does not export its
// error type, but its message format is fixed.
const errProtocolPrefix = "Protocol error: "

// entry is one command in the window.
type entry struct {
	args  [][]byte // redcon copies each command's Raw, so holding args across reads is safe
	conn  *Conn
	rec   *recorder
	reply []byte        // set before done is closed
	done  chan struct{} // closed once reply is set
	quit  bool          // the command asked to close the connection (QUIT); read only by the reader
}

type window struct {
	s      *Server
	dc     redcon.DetachedConn
	master *Conn
	ctx    context.Context

	slots   chan struct{} // window semaphore, capacity W
	order   chan *entry   // commit queue in arrival order, capacity W
	shards  []chan *entry
	shardWG sync.WaitGroup // commands handed to shards and not yet finished
	workers sync.WaitGroup // shard worker goroutines
	commit  chan struct{}  // closed when the committer has drained order
}

// Pipeline-window limits, shared by the CLI flags and the embedded Options.
const (
	DefaultPipelineWindow = 256
	DefaultPipelineShards = 16
	MaxPipelineWindow     = 65536
	MaxPipelineShards     = 1024
)

// ValidatePipeline checks a window/shard pair; names are used in the error text so
// the CLI and the embedded client can report their own spelling of the settings.
func ValidatePipeline(windowName string, window int, shardsName string, shards int) error {
	if window < 0 || window > MaxPipelineWindow {
		return fmt.Errorf("%s must be in [0,%d], got %d", windowName, MaxPipelineWindow, window)
	}
	if shards < 0 || shards > MaxPipelineShards {
		return fmt.Errorf("%s must be in [0,%d], got %d", shardsName, MaxPipelineShards, shards)
	}
	return nil
}

// windowEnabled reports whether window mode is configured.
func (s *Server) windowEnabled() bool {
	return s.opts.PipelineWindow > 0 && s.opts.PipelineShards > 0 && s.opts.ShardKey != nil
}

// serveWindow switches rc to window mode and serves it until the connection ends.
// It runs on redcon's per-connection goroutine, so the connection stays registered
// with redcon and is closed by it on server Close/Drain like any other connection.
func (s *Server) serveWindow(ctx context.Context, rc redcon.Conn, c *Conn, first redcon.Command) {
	c.windowed = true
	w := &window{
		s:      s,
		dc:     rc.Detach(),
		master: c,
		ctx:    ctx,
		slots:  make(chan struct{}, s.opts.PipelineWindow),
		order:  make(chan *entry, s.opts.PipelineWindow),
		shards: make([]chan *entry, s.opts.PipelineShards),
		commit: make(chan struct{}),
	}
	depth := (s.opts.PipelineWindow + s.opts.PipelineShards - 1) / s.opts.PipelineShards
	for i := range w.shards {
		w.shards[i] = make(chan *entry, depth)
		w.workers.Add(1)
		go w.worker(w.shards[i])
	}
	go w.committer()

	c.closeErr = w.read(first)
	w.shutdown()
}

// read handles first and then every command read from the connection, until the
// connection ends. It returns the reason the connection ended (nil for a clean end).
func (w *window) read(first redcon.Command) error {
	if w.handle(first) {
		return nil
	}
	for {
		cmd, err := w.dc.ReadCommand()
		if err != nil {
			if strings.HasPrefix(err.Error(), errProtocolPrefix) {
				// Match redcon: reply the protocol error after every earlier reply.
				w.slots <- struct{}{}
				w.done(&entry{reply: redcon.AppendError(nil, "ERR "+err.Error())})
			}
			if err == io.EOF {
				return nil
			}
			return err
		}
		if w.handle(cmd) {
			return nil
		}
	}
}

// handle admits one command into the window. It returns true when the connection
// must stop reading: the server is draining, or the command was QUIT.
func (w *window) handle(cmd redcon.Command) (stop bool) {
	if len(cmd.Args) == 0 {
		return false
	}

	w.slots <- struct{}{} // blocks while the window is full

	if max := w.s.opts.MaxCommandBytes; max > 0 && len(cmd.Raw) > max {
		w.done(&entry{reply: redcon.AppendError(nil, "ERR command exceeds the configured maximum size")})
		return false
	}

	// Same in-flight registration as the serial path, so Drain waits for it.
	w.s.mu.RLock()
	if w.s.closing {
		w.s.mu.RUnlock()
		<-w.slots
		return true
	}
	w.s.inflight.Add(1)
	w.s.mu.RUnlock()

	rec := newRecorder(w.dc)
	e := &entry{args: cmd.Args, conn: w.master.fork(rec), rec: rec, done: make(chan struct{})}
	w.order <- e

	if key, ok := w.s.opts.ShardKey(cmd.Args); ok {
		w.shardWG.Add(1)
		w.shards[shardOf(key, len(w.shards))] <- e
		return false
	}

	// Barrier: wait for every earlier command, then run inline. Earlier barriers
	// already ran inline, so waiting for the shards covers everything before it.
	w.shardWG.Wait()
	w.run(e)
	w.master.adopt(e.conn)
	return e.quit
}

// worker runs one shard's commands in arrival order.
func (w *window) worker(q chan *entry) {
	defer w.workers.Done()
	for e := range q {
		w.run(e)
		w.shardWG.Done()
	}
}

// run executes one command through the full dispatcher chain and records its reply.
func (w *window) run(e *entry) {
	defer w.s.inflight.Done()
	w.s.dispatcher.Dispatch(w.ctx, e.conn, e.args)
	e.quit = e.rec.closeReq
	e.reply = e.rec.bytes()
	close(e.done)
}

// done queues an entry that needs no execution (a reply known up front).
func (w *window) done(e *entry) {
	e.done = make(chan struct{})
	close(e.done)
	w.order <- e
}

// committer writes replies in arrival order and slides the window.
func (w *window) committer() {
	defer close(w.commit)
	var next *entry
	for {
		e := next
		next = nil
		if e == nil {
			var ok bool
			if e, ok = <-w.order; !ok {
				return
			}
		}
		<-e.done
		// A write error is kept by redcon's Writer, which turns later writes into
		// no-ops; keep draining so the reader never blocks on a full window.
		w.dc.WriteRaw(e.reply)
		<-w.slots

		select {
		case n, ok := <-w.order:
			if !ok {
				w.dc.Flush()
				return
			}
			next = n
			select {
			case <-n.done:
			default:
				w.dc.Flush() // next reply is not ready: send what is committed
			}
		default:
			w.dc.Flush()
		}
	}
}

// shutdown stops the window in a fixed order: every admitted command finishes, the
// committer writes what it can, and the connection is closed. It returns only once
// every goroutine the window started has exited.
func (w *window) shutdown() {
	for _, q := range w.shards {
		close(q)
	}
	w.workers.Wait()
	close(w.order)
	<-w.commit
	_ = w.dc.Close()
}

// shardOf maps a key to a shard with 32-bit FNV-1a. It is deterministic, so a test
// failure reproduces; hash flooding can only serialize the attacker's own connection.
func shardOf(key []byte, n int) int {
	h := uint32(2166136261)
	for _, b := range key {
		h ^= uint32(b)
		h *= 16777619
	}
	return int(h % uint32(n))
}
