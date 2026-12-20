package opus

import (
	"testing"

	"github.com/pion/rtp"
)

func TestRepackToHAP20TimestampScaling(t *testing.T) {
	var gotTS []uint32
	repack := RepackToHAP(20, func(pkt *rtp.Packet) {
		gotTS = append(gotTS, pkt.Timestamp)
	})

	// Incoming 48 kHz RFC 7587 timestamps:
	// 1. Initial packet (arbitrary base 100000) -> 320
	// 2. Normal 20 ms (+960 @ 48kHz)            -> +320 = 640
	// 3. Lost packet / 40 ms (+1920 @ 48kHz)    -> +640 = 1280
	// 4. DTX silence 500 ms (+24000 @ 48kHz)    -> +8000 = 9280
	// 5. Huge jump >10s (+960000 @ 48kHz)       -> fallback +320 = 9600
	// 6. Duplicate TS (+0 @ 48kHz)              -> fallback +320 = 9920
	inputs := []uint32{100000, 100960, 102880, 126880, 1086880, 1086880}
	want := []uint32{320, 640, 1280, 9280, 9600, 9920}

	for i, ts := range inputs {
		pkt := &rtp.Packet{
			Header:  rtp.Header{SequenceNumber: uint16(i + 1), Timestamp: ts},
			Payload: []byte{0xF8, 0x01},
		}
		repack(pkt)
		if pkt.Timestamp != ts {
			t.Fatalf("input packet %d mutated: got %d, want %d", i, pkt.Timestamp, ts)
		}
	}

	if len(gotTS) != len(want) {
		t.Fatalf("got %v, want %v", gotTS, want)
	}
	for i := range want {
		if gotTS[i] != want[i] {
			t.Fatalf("pkt %d: got TS %d, want %d (all=%v)", i, gotTS[i], want[i], gotTS)
		}
	}
}
