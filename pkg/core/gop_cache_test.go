package core

import (
	"sync"
	"testing"

	"github.com/pion/rtp"
)

func TestReceiverGOPCacheReplayAndOrder(t *testing.T) {
	codec := &Codec{Name: CodecH264}
	media := &Media{Kind: KindVideo, Direction: DirectionRecvonly, Codecs: []*Codec{codec}}
	recv := NewReceiver(media, codec)

	isKey := func(p *Packet) bool {
		return len(p.Payload) > 0 && p.Payload[0] == 1
	}
	recv.EnableGOPCache(4, 1024, isKey)

	// Frames before first keyframe should not be cached.
	recv.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 1}, Payload: []byte{0, 1}})

	// Keyframe + 2 P-frames.
	recv.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 2}, Payload: []byte{1, 2}})
	recv.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 3}, Payload: []byte{0, 3}})
	recv.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 4}, Payload: []byte{0, 4}})

	// Calling EnableGOPCache again must be idempotent and keep the cached GOP.
	recv.EnableGOPCache(4, 1024, isKey)

	var got []uint16
	var mu sync.Mutex
	done := make(chan struct{})

	sender := NewSender(media, codec)
	sender.Handler = func(p *rtp.Packet) {
		mu.Lock()
		got = append(got, p.SequenceNumber)
		n := len(got)
		mu.Unlock()
		if n == 4 {
			close(done)
		}
	}
	sender.HandleRTP(recv)

	// Live frame arriving after attach must come strictly after the cached GOP.
	recv.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 5}, Payload: []byte{0, 5}})
	<-done
	sender.Close()
	sender.Wait()

	want := []uint16{2, 3, 4, 5}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != len(want) {
		t.Fatalf("got seqs %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got seqs %v, want %v", got, want)
		}
	}
}

func TestReceiverGOPCacheTruncatedSkipsReplayUntilNextKey(t *testing.T) {
	codec := &Codec{Name: CodecH264}
	media := &Media{Kind: KindVideo, Direction: DirectionRecvonly, Codecs: []*Codec{codec}}
	recv := NewReceiver(media, codec)

	isKey := func(p *Packet) bool {
		return len(p.Payload) > 0 && p.Payload[0] == 1
	}
	recv.EnableGOPCache(2, 1024, isKey)

	// Overflow maxPackets=2 with 3 frames -> GOP is dropped/truncated.
	recv.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 10}, Payload: []byte{1}})
	recv.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 11}, Payload: []byte{0}})
	recv.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 12}, Payload: []byte{0}})

	var got1 []uint16
	child1 := &Node{Input: func(p *Packet) { got1 = append(got1, p.SequenceNumber) }}
	child1.WithParent(&recv.Node)
	if len(got1) != 0 {
		t.Fatalf("expected no replay for truncated GOP, got %v", got1)
	}

	// Next keyframe resets cache cleanly.
	recv.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 20}, Payload: []byte{1}})
	var got2 []uint16
	child2 := &Node{Input: func(p *Packet) { got2 = append(got2, p.SequenceNumber) }}
	child2.WithParent(&recv.Node)
	if len(got2) != 1 || got2[0] != 20 {
		t.Fatalf("expected replay [20] after new keyframe, got %v", got2)
	}
}

func TestReceiverGOPCacheTimestampCompression(t *testing.T) {
	codec := &Codec{Name: CodecH264}
	media := &Media{Kind: KindVideo, Direction: DirectionRecvonly, Codecs: []*Codec{codec}}
	recv := NewReceiver(media, codec)

	isKey := func(p *Packet) bool {
		return len(p.Payload) > 0 && p.Payload[0] == 1
	}
	recv.EnableGOPCache(16, 4096, isKey)

	// 3 frames spaced 1 second apart (90000 ticks), middle frame split into 2 packets.
	p1 := &rtp.Packet{Header: rtp.Header{SequenceNumber: 1, Timestamp: 100000}, Payload: []byte{1}}
	p2a := &rtp.Packet{Header: rtp.Header{SequenceNumber: 2, Timestamp: 190000}, Payload: []byte{0}}
	p2b := &rtp.Packet{Header: rtp.Header{SequenceNumber: 3, Timestamp: 190000}, Payload: []byte{0}}
	p3 := &rtp.Packet{Header: rtp.Header{SequenceNumber: 4, Timestamp: 280000}, Payload: []byte{0}}
	for _, p := range []*rtp.Packet{p1, p2a, p2b, p3} {
		recv.WriteRTP(p)
	}

	var gotTS []uint32
	child := &Node{Input: func(p *Packet) { gotTS = append(gotTS, p.Timestamp) }}
	child.WithParent(&recv.Node)

	wantTS := []uint32{280000 - 180, 280000 - 90, 280000 - 90, 280000}
	if len(gotTS) != len(wantTS) {
		t.Fatalf("got %v, want %v", gotTS, wantTS)
	}
	for i := range wantTS {
		if gotTS[i] != wantTS[i] {
			t.Fatalf("idx %d: got TS %d, want %d (all=%v)", i, gotTS[i], wantTS[i], gotTS)
		}
	}

	// Original cached packet timestamps must not be mutated.
	if p1.Timestamp != 100000 || p2a.Timestamp != 190000 || p3.Timestamp != 280000 {
		t.Fatalf("original packets were mutated: %d, %d, %d", p1.Timestamp, p2a.Timestamp, p3.Timestamp)
	}
}
