package rueidis

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/redis/rueidis/internal/cmds"
)

type writeRecorder struct {
	values []string
}

func (w *writeRecorder) Write(p []byte) (int, error) {
	w.values = append(w.values, string(p))
	return len(p), nil
}

func testResultStream(values []string, failAt int, err error) RedisResultStream {
	stream := newMultiStream(len(values))
	go func() {
		for i, value := range values {
			if i == failAt {
				stream.fail(len(values)-i, err)
				break
			}
			stream.ch <- multiStreamItem{buf: bytes.NewBufferString(value)}
		}
		close(stream.ch)
	}()
	return RedisResultStream{m: stream}
}

func TestMultiStreamMergesSlotsAndPreservesSlotOrder(t *testing.T) {
	m := &mockConn{
		DoFn: func(cmd Completed) RedisResult {
			if strings.Join(cmd.Commands(), " ") == "CLUSTER SLOTS" {
				return slotsMultiResp
			}
			return RedisResult{}
		},
		DoMultiStreamFn: func(multi ...Completed) MultiRedisResultStream {
			values := make([]string, len(multi))
			slot := multi[0].Slot()
			for i, cmd := range multi {
				if cmd.Slot() != slot {
					t.Errorf("batch contains multiple slots: %v", multi)
				}
				values[i] = strings.Join(cmd.Commands(), " ")
			}
			return testResultStream(values, -1, nil)
		},
	}

	client, err := newClusterClient(
		&ClientOption{InitAddress: []string{"127.0.0.1:0"}},
		func(dst string, opt *ClientOption) conn { return m },
		newRetryer(defaultRetryDelayFn),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	stream := client.DoMultiStream(context.Background(),
		client.B().Get().Key("{a}1").Build(),
		client.B().Get().Key("{b}1").Build(),
		client.B().Get().Key("{a}2").Build(),
		client.B().Get().Key("{b}2").Build(),
	)
	var recorder writeRecorder
	for stream.HasNext() {
		if _, err := stream.WriteTo(&recorder); err != nil {
			t.Fatalf("unexpected write error: %v", err)
		}
	}
	if err := stream.Error(); err != io.EOF {
		t.Fatalf("unexpected stream error: %v", err)
	}

	var gotA, gotB []string
	for _, value := range recorder.values {
		if strings.Contains(value, "{a}") {
			gotA = append(gotA, value)
		} else if strings.Contains(value, "{b}") {
			gotB = append(gotB, value)
		}
	}
	if strings.Join(gotA, ",") != "GET {a}1,GET {a}2" {
		t.Fatalf("slot a order changed: %v", gotA)
	}
	if strings.Join(gotB, ",") != "GET {b}1,GET {b}2" {
		t.Fatalf("slot b order changed: %v", gotB)
	}
}

func TestMultiStreamKeepsOtherSlotsWhenOneFails(t *testing.T) {
	slotErr := errors.New("slot b failed")
	m := &mockConn{
		DoFn: func(cmd Completed) RedisResult {
			if strings.Join(cmd.Commands(), " ") == "CLUSTER SLOTS" {
				return slotsMultiResp
			}
			return RedisResult{}
		},
		DoMultiStreamFn: func(multi ...Completed) MultiRedisResultStream {
			values := make([]string, len(multi))
			failAt := -1
			for i, cmd := range multi {
				values[i] = strings.Join(cmd.Commands(), " ")
				if strings.Contains(values[i], "{b}") && failAt == -1 {
					failAt = i
				}
			}
			if failAt >= 0 {
				return testResultStream(values, failAt, slotErr)
			}
			return testResultStream(values, -1, nil)
		},
	}

	client, err := newClusterClient(
		&ClientOption{InitAddress: []string{"127.0.0.1:0"}},
		func(dst string, opt *ClientOption) conn { return m },
		newRetryer(defaultRetryDelayFn),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	stream := client.DoMultiStream(context.Background(),
		client.B().Get().Key("{a}1").Build(),
		client.B().Get().Key("{b}1").Build(),
		client.B().Get().Key("{a}2").Build(),
		client.B().Get().Key("{b}2").Build(),
	)
	var recorder writeRecorder
	var writeErr error
	for stream.HasNext() {
		if _, err := stream.WriteTo(&recorder); err != nil && writeErr == nil {
			writeErr = err
		}
	}
	if !errors.Is(stream.Error(), slotErr) {
		t.Fatalf("unexpected stream error: %v", stream.Error())
	}
	if writeErr != nil && !errors.Is(writeErr, slotErr) {
		t.Fatalf("unexpected write error: %v", writeErr)
	}

	joined := strings.Join(recorder.values, ",")
	if !strings.Contains(joined, "GET {a}1") || !strings.Contains(joined, "GET {a}2") {
		t.Fatalf("responses from the healthy slot were lost: %v", recorder.values)
	}
	if strings.Contains(joined, "GET {b}2") {
		t.Fatalf("responses after the failed slot response should be missing: %v", recorder.values)
	}
}

func TestMultiSlotBatchesPreserveOrderAndGroupInitSlot(t *testing.T) {
	c := &clusterClient{opt: &ClientOption{}}
	b := cmds.NewBuilder(cmds.InitSlot)
	multi := []Completed{
		b.Get().Key("{a}1").Build(),
		b.Info().Build(),
		b.Get().Key("{b}1").Build(),
		b.Get().Key("{a}2").Build(),
	}
	batches := c.multiSlotBatches(multi)
	if len(batches) != 2 {
		t.Fatalf("unexpected batches: %d", len(batches))
	}
	for _, batch := range batches {
		switch batch.slot {
		case cmds.Slot("{a}1"):
			if len(batch.commands) != 3 ||
				strings.Join(batch.commands[0].Commands(), " ") != "GET {a}1" ||
				strings.Join(batch.commands[1].Commands(), " ") != "INFO" ||
				strings.Join(batch.commands[2].Commands(), " ") != "GET {a}2" {
				t.Fatalf("unexpected slot a batch: %v", batch.commands)
			}
		case cmds.Slot("{b}1"):
			if len(batch.commands) != 1 ||
				strings.Join(batch.commands[0].Commands(), " ") != "GET {b}1" {
				t.Fatalf("unexpected slot b batch: %v", batch.commands)
			}
		default:
			t.Fatalf("unexpected slot: %d", batch.slot)
		}
	}
}
