package rueidis

import (
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/redis/rueidis/internal/cmds"
)

type multiStreamItem struct {
	buf   *bytes.Buffer
	err   error
	fatal bool
}

type multiStream struct {
	ch     chan multiStreamItem
	done   chan struct{}
	mu     sync.Mutex
	n      int
	err    error
	closed bool
}

var multiStreamBufPool = sync.Pool{New: func() any { return new(bytes.Buffer) }}

const maxPooledMultiStreamBuf = 1 << 20

func newMultiStream(n int) *multiStream {
	return &multiStream{
		ch:   make(chan multiStreamItem),
		done: make(chan struct{}),
		n:    n,
	}
}

func acquireMultiStreamBuf() *bytes.Buffer {
	return multiStreamBufPool.Get().(*bytes.Buffer)
}

func releaseMultiStreamBuf(buf *bytes.Buffer) {
	if buf.Cap() > maxPooledMultiStreamBuf {
		return
	}
	buf.Reset()
	multiStreamBufPool.Put(buf)
}

func (m *multiStream) hasNext() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.n > 0
}

func (m *multiStream) error() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.err
}

func (m *multiStream) finishLocked() {
	if m.n != 0 || m.closed {
		return
	}
	m.closed = true
	if m.err == nil {
		m.err = io.EOF
	}
	close(m.done)
}

func (m *multiStream) consumed(err error, fatal bool) {
	m.mu.Lock()
	if fatal && m.err == nil {
		m.err = err
	}
	m.n--
	if m.n < 0 {
		m.n = 0
	}
	m.finishLocked()
	m.mu.Unlock()
}

func (m *multiStream) fail(missing int, err error) {
	m.mu.Lock()
	if err != nil && m.err == nil {
		m.err = err
	}
	m.n -= missing
	if m.n < 0 {
		m.n = 0
	}
	m.finishLocked()
	m.mu.Unlock()
}

func (m *multiStream) writeTo(w io.Writer) (int64, error) {
	for {
		select {
		case item, ok := <-m.ch:
			if !ok {
				m.mu.Lock()
				missing := m.n
				m.mu.Unlock()
				m.fail(missing, io.ErrUnexpectedEOF)
				return 0, m.error()
			}
			var n int
			var err error
			if item.buf != nil {
				n, err = w.Write(item.buf.Bytes())
				if err == nil && n != item.buf.Len() {
					err = io.ErrShortWrite
				}
				releaseMultiStreamBuf(item.buf)
			}
			if err == nil {
				err = item.err
			}
			m.consumed(item.err, item.fatal)
			return int64(n), err
		case <-m.done:
			return 0, m.error()
		}
	}
}

type multiSlotBatch struct {
	commands []Completed
	slot     uint16
	replica  bool
}

func (c *clusterClient) multiSlotBatches(multi []Completed) []*multiSlotBatch {
	first := cmds.InitSlot
	for _, cmd := range multi {
		if slot := cmd.Slot(); slot != cmds.InitSlot {
			first = slot
			break
		}
	}

	bySlot := make(map[uint16]*multiSlotBatch)
	for _, cmd := range multi {
		slot := cmd.Slot()
		if slot == cmds.InitSlot {
			slot = first
		}
		batch := bySlot[slot]
		if batch == nil {
			batch = &multiSlotBatch{slot: slot, replica: true}
			bySlot[slot] = batch
		}
		batch.commands = append(batch.commands, cmd)
		batch.replica = batch.replica && c.toReplica(cmd)
	}

	batches := make([]*multiSlotBatch, 0, len(bySlot))
	for _, batch := range bySlot {
		batches = append(batches, batch)
	}
	return batches
}

func (c *clusterClient) multiSlotStream(ctx context.Context, multi []Completed) MultiRedisResultStream {
	batches := c.multiSlotBatches(multi)
	stream := newMultiStream(len(multi))

	workers := min(len(batches), runtime.GOMAXPROCS(0))
	var (
		next atomic.Int64
		wg   sync.WaitGroup
	)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= len(batches) {
					return
				}
				c.streamSlotBatch(ctx, stream, batches[i])
			}
		}()
	}
	go func() {
		wg.Wait()
		close(stream.ch)
	}()

	return RedisResultStream{m: stream}
}

func (c *clusterClient) streamSlotBatch(ctx context.Context, stream *multiStream, batch *multiSlotBatch) {
	cc, err := c.pick(ctx, batch.slot, batch.replica)
	if err != nil {
		for _, cmd := range batch.commands {
			cmds.PutCompleted(cmd)
		}
		stream.fail(len(batch.commands), err)
		return
	}

	s := cc.DoMultiStream(ctx, batch.commands...)
	for _, cmd := range batch.commands {
		cmds.PutCompleted(cmd)
	}
	if err := s.Error(); err != nil {
		stream.fail(len(batch.commands), err)
		return
	}

	produced := 0
	for s.HasNext() {
		buf := acquireMultiStreamBuf()
		_, err := s.WriteTo(buf)
		produced++

		fatal := false
		if serr := s.Error(); serr != nil && !errors.Is(serr, io.EOF) {
			fatal = true
			if err == nil {
				err = serr
			}
		}
		stream.ch <- multiStreamItem{buf: buf, err: err, fatal: fatal}
		if fatal {
			break
		}
	}

	missing := len(batch.commands) - produced
	if serr := s.Error(); serr != nil && !errors.Is(serr, io.EOF) {
		stream.fail(missing, serr)
	} else if missing > 0 {
		stream.fail(missing, io.ErrUnexpectedEOF)
	}
}
