package transport

import (
	"bytes"
	"testing"
	"time"
)

func waitCodecFrame(t *testing.T, f *fakeTransport, index int) []byte {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		if len(f.sent) > index {
			frame := append([]byte(nil), f.sent[index]...)
			f.mu.Unlock()
			return frame
		}
		f.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("codec did not send frame %d", index)
	return nil
}

func decodeCodecFrame(t *testing.T, frame []byte) (string, [][]byte) {
	t.Helper()
	if len(frame) == 0 {
		t.Fatal("empty codec frame")
	}
	if frame[0] == batchFormatVersion {
		pkts, err := decodeBatch(frame)
		if err != nil {
			t.Fatalf("decode batch: %v", err)
		}
		return CodecBatched, pkts
	}
	packet, err := decompress(frame)
	if err != nil {
		t.Fatalf("decode legacy: %v", err)
	}
	return CodecLegacy, [][]byte{packet}
}

func TestCodecSwitchesFramingWhenPeerChanges(t *testing.T) {
	inject := func(f *fakeTransport, frame []byte) {
		f.mu.Lock()
		cb := f.cb
		f.mu.Unlock()
		if cb == nil {
			t.Fatal("codec receive callback is not installed")
		}
		cb(frame)
	}
	cases := []struct {
		name     string
		first    string
		firstIn  []byte
		second   string
		secondIn []byte
	}{
		{
			name:     "batch then legacy",
			first:    CodecBatched,
			firstIn:  encodeBatch([][]byte{[]byte("from-go")}),
			second:   CodecLegacy,
			secondIn: compress([]byte("from-js")),
		},
		{
			name:     "legacy then batch",
			first:    CodecLegacy,
			firstIn:  compress([]byte("from-js")),
			second:   CodecBatched,
			secondIn: encodeBatch([][]byte{[]byte("from-go")}),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inner := &fakeTransport{}
			exit := NewCodecTransport(inner, CodecBatched, false)
			exit.Receive(func([]byte) {})
			if err := exit.Start(); err != nil {
				t.Fatalf("start: %v", err)
			}
			defer exit.Stop()

			inject(inner, tc.firstIn)
			if err := exit.Send([]byte("reply-1")); err != nil {
				t.Fatalf("send 1: %v", err)
			}
			gotKind, gotPackets := decodeCodecFrame(t, waitCodecFrame(t, inner, 0))
			if gotKind != tc.first || len(gotPackets) != 1 || !bytes.Equal(gotPackets[0], []byte("reply-1")) {
				t.Fatalf("first reply kind=%s packets=%q, want %s [reply-1]", gotKind, gotPackets, tc.first)
			}

			inject(inner, tc.secondIn)
			if err := exit.Send([]byte("reply-2")); err != nil {
				t.Fatalf("send 2: %v", err)
			}
			gotKind, gotPackets = decodeCodecFrame(t, waitCodecFrame(t, inner, 1))
			if gotKind != tc.second || len(gotPackets) != 1 || !bytes.Equal(gotPackets[0], []byte("reply-2")) {
				t.Fatalf("second reply kind=%s packets=%q, want %s [reply-2]", gotKind, gotPackets, tc.second)
			}
		})
	}
}
