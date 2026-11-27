package rueidis

import (
	"sync"
	"time"
)

// slotMask keeps the lower 14 bits of a command slot, which is the real key slot
// even when the NoSlot (standalone) or InitSlot flag bits are set.
const slotMask = uint16(16383)

// maxWriteTraceEntries bounds the per-client write trace map so that a burst of
// writes to distinct slots cannot grow it without limit. Once the bound is hit,
// the oldest expired entries are evicted before a new slot is recorded.
const maxWriteTraceEntries = 16384

// DefaultWriteTraceTTL is the default duration for which a read of a slot is kept
// on the primary after that slot has received a write, to avoid reading stale data
// from a replica that has not caught up yet.
const DefaultWriteTraceTTL = 250 * time.Millisecond

// writeTrace remembers the slots that were recently written on the primary.
// The read path consults it together with the SendToReplicas predicate so that
// reads immediately following a write stay on the primary until replicas have had
// a chance to apply the write.
type writeTrace struct {
	mu      sync.Mutex
	ttl     time.Duration
	now     func() time.Time
	written map[uint16]time.Time
}

func newWriteTrace(ttl time.Duration) *writeTrace {
	if ttl <= 0 {
		return nil
	}
	return &writeTrace{
		ttl:     ttl,
		now:     time.Now,
		written: make(map[uint16]time.Time),
	}
}

// mark records that the given command's slot was written. Keyless commands (for example
// INFO) encode to slot zero once the flag bits are masked off, so they are not traced.
// The same encoded value applies to a key that genuinely hashes to slot 0 in standalone
// mode, which is therefore not pinned; this is the single ambiguous slot and errs on the
// side of still allowing the read on a replica.
func (t *writeTrace) mark(cmd Completed) {
	if t == nil || cmd.IsReadOnly() || cmd.Slot()&slotMask == 0 {
		return
	}
	slot := cmd.Slot() & slotMask
	now := t.now()
	t.mu.Lock()
	if len(t.written) >= maxWriteTraceEntries {
		t.evictExpiredLocked(now)
	}
	t.written[slot] = now
	t.mu.Unlock()
}

// recentlyWritten reports whether the given command reads a slot that was written within
// the trace TTL. See mark for the slot-zero caveat.
func (t *writeTrace) recentlyWritten(cmd Completed) bool {
	if t == nil || cmd.Slot()&slotMask == 0 {
		return false
	}
	slot := cmd.Slot() & slotMask
	now := t.now()
	t.mu.Lock()
	at, ok := t.written[slot]
	if ok && now.Sub(at) > t.ttl {
		delete(t.written, slot)
		ok = false
	}
	t.mu.Unlock()
	return ok
}

// evictExpiredLocked drops expired entries. The caller must hold t.mu. It is a best
// effort cleanup: if nothing has expired yet, an arbitrary entry is removed to make
// room so the map cannot grow past maxWriteTraceEntries.
func (t *writeTrace) evictExpiredLocked(now time.Time) {
	for slot, at := range t.written {
		if now.Sub(at) > t.ttl {
			delete(t.written, slot)
		}
	}
	if len(t.written) < maxWriteTraceEntries {
		return
	}
	for slot := range t.written {
		delete(t.written, slot)
		break
	}
}
