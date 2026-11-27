package rueidis

import (
	"testing"
	"time"

	"github.com/redis/rueidis/internal/cmds"
)

func TestWriteTracePinsRecentlyWrittenSlot(t *testing.T) {
	now := time.Unix(100, 0)
	trace := newWriteTrace(10 * time.Millisecond)
	trace.now = func() time.Time { return now }

	b := cmds.NewBuilder(cmds.NoSlot)
	write := b.Set().Key("k").Value("v").Build()
	read := b.Get().Key("k").Build()
	other := b.Get().Key("other").Build()

	if trace.recentlyWritten(read) {
		t.Fatal("read should not be pinned before any write")
	}

	trace.mark(write)
	if !trace.recentlyWritten(read) {
		t.Fatal("read of a just-written slot must stay on the primary")
	}
	if trace.recentlyWritten(other) {
		t.Fatal("an unrelated slot must not be pinned")
	}

	trace.now = func() time.Time { return now.Add(20 * time.Millisecond) }
	if trace.recentlyWritten(read) {
		t.Fatal("the trace must expire after its TTL")
	}
}

func TestWriteTraceStandaloneUsesRealKeySlot(t *testing.T) {
	// In standalone mode a command slot carries the NoSlot flag bit. The trace must still
	// key on the real lower-14-bit slot, so writes only pin reads of the same key rather
	// than pinning every read (which would disable read splitting entirely).
	trace := newWriteTrace(time.Minute)
	b := cmds.NewBuilder(cmds.NoSlot)

	trace.mark(b.Set().Key("alpha").Value("1").Build())
	if !trace.recentlyWritten(b.Get().Key("alpha").Build()) {
		t.Fatal("read of the written standalone key must be pinned")
	}
	if trace.recentlyWritten(b.Get().Key("beta").Build()) {
		t.Fatal("a different standalone key must still be allowed on a replica")
	}
}

func TestWriteTraceIgnoresReadOnlyAndKeylessCommands(t *testing.T) {
	trace := newWriteTrace(time.Minute)
	b := cmds.NewBuilder(cmds.NoSlot)

	trace.mark(b.Get().Key("k").Build())
	if trace.recentlyWritten(b.Get().Key("k").Build()) {
		t.Fatal("read-only commands must not produce a trace")
	}

	// INFO has no key slot and must never be traced or pinned.
	info := b.Info().Build()
	trace.mark(info)
	if trace.recentlyWritten(info) {
		t.Fatal("keyless commands must not be pinned")
	}
}

func TestNewWriteTraceDisabled(t *testing.T) {
	if trace := newWriteTrace(0); trace != nil {
		t.Fatal("a non-positive TTL must disable the trace")
	}
	if trace := newWriteTrace(-time.Second); trace != nil {
		t.Fatal("a negative TTL must disable the trace")
	}
}
