package h264

import (
	"reflect"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
)

func TestRTPDepayFUA(t *testing.T) {
	// Create a FU-A fragment. The FU header contains the NAL unit
	// type and the Start (0x80) and End (0x40) bits.
	fu := func(seq uint16, ts uint32, header byte, data ...byte) *rtp.Packet {
		return &rtp.Packet{
			Header: rtp.Header{
				SequenceNumber: seq,
				Timestamp:      ts,
				Marker:         header&0x40 != 0,
			},
			Payload: append([]byte{0x60 | fuaNALUType, header}, data...),
		}
	}

	// Create a non-fragmented NAL unit.
	nal := func(seq uint16, ts uint32, marker bool, data ...byte) *rtp.Packet {
		return &rtp.Packet{
			Header: rtp.Header{
				SequenceNumber: seq,
				Timestamp:      ts,
				Marker:         marker,
			},
			Payload: data,
		}
	}

	tests := []struct {
		name    string
		packets []*rtp.Packet
		want    [][]byte
	}{
		{
			name: "valid_fragments",
			packets: []*rtp.Packet{
				fu(10, 100, 0x81, 0x11), // start
				fu(11, 100, 0x01, 0x22), // middle
				fu(12, 100, 0x41, 0x33), // end
			},
			want: [][]byte{
				{0, 0, 0, 4, 0x61, 0x11, 0x22, 0x33},
			},
		},
		{
			name: "missing_start",
			packets: []*rtp.Packet{
				// A consumer joins in the middle of an IDR.
				fu(10, 100, 0x05, 0x11),
				fu(11, 100, 0x45, 0x22),
			},
			want: nil,
		},
		{
			name: "missing_start_recovery",
			packets: []*rtp.Packet{
				// Ignore the incomplete IDR.
				fu(10, 100, 0x05, 0x11),
				fu(11, 100, 0x45, 0x22),

				// Accept the next complete NAL unit.
				fu(12, 200, 0x81, 0x33),
				fu(13, 200, 0x41, 0x44),
			},
			want: [][]byte{
				{0, 0, 0, 3, 0x61, 0x33, 0x44},
			},
		},
		{
			name: "missing_end",
			packets: []*rtp.Packet{
				fu(10, 100, 0x81, 0x11),

				// A new start must discard the unfinished NAL
				// even if sequence numbers are continuous.
				fu(11, 200, 0x81, 0x22),
				fu(12, 200, 0x41, 0x33),
			},
			want: [][]byte{
				{0, 0, 0, 3, 0x61, 0x22, 0x33},
			},
		},
		{
			name: "missing_middle",
			packets: []*rtp.Packet{
				fu(10, 100, 0x81, 0x11),
				// Sequence number 11 is missing.
				fu(12, 100, 0x41, 0x33),
			},
			want: nil,
		},
		{
			name: "missing_middle_recovery",
			packets: []*rtp.Packet{
				fu(10, 100, 0x81, 0x11),
				fu(12, 100, 0x41, 0x33),

				// The next NAL must not contain stale fragments.
				fu(13, 200, 0x81, 0x44),
				fu(14, 200, 0x41, 0x55),
			},
			want: [][]byte{
				{0, 0, 0, 3, 0x61, 0x44, 0x55},
			},
		},
		{
			name: "out_of_order",
			packets: []*rtp.Packet{
				fu(10, 100, 0x81, 0x11),
				fu(12, 100, 0x01, 0x33),
				fu(11, 100, 0x01, 0x22),
				fu(13, 100, 0x41, 0x44),
			},
			want: nil,
		},
		{
			name: "duplicate_fragment",
			packets: []*rtp.Packet{
				fu(10, 100, 0x81, 0x11),
				fu(11, 100, 0x01, 0x22),
				fu(11, 100, 0x01, 0x22),
				fu(12, 100, 0x41, 0x33),
			},
			want: nil,
		},
		{
			name: "sequence_number_wraparound",
			packets: []*rtp.Packet{
				fu(65534, 100, 0x81, 0x11),
				fu(65535, 100, 0x01, 0x22),
				fu(0, 100, 0x41, 0x33),
			},
			want: [][]byte{
				{0, 0, 0, 4, 0x61, 0x11, 0x22, 0x33},
			},
		},
		{
			name: "interrupted_by_single_nal",
			packets: []*rtp.Packet{
				fu(10, 100, 0x81, 0x11),

				// A non-fragmented NAL interrupts the FU-A.
				nal(11, 200, true, 0x61, 0x22),

				// The old FU-A must no longer be active.
				fu(12, 100, 0x41, 0x33),

				// Verify that fragmentation still works.
				fu(13, 300, 0x81, 0x44),
				fu(14, 300, 0x41, 0x55),
			},
			want: [][]byte{
				{0, 0, 0, 2, 0x61, 0x22},
				{0, 0, 0, 3, 0x61, 0x44, 0x55},
			},
		},
		{
			name: "discard_incomplete_access_unit",
			packets: []*rtp.Packet{
				// Buffer a NAL without the marker bit.
				nal(10, 100, false, 0x61, 0x11),

				// The next NAL is fragmented and damaged.
				fu(11, 100, 0x81, 0x22),
				fu(13, 100, 0x41, 0x33),

				// The previous access unit must be discarded.
				nal(14, 200, true, 0x61, 0x44),
			},
			want: [][]byte{
				{0, 0, 0, 2, 0x61, 0x44},
			},
		},
		{
			name: "single_nal",
			packets: []*rtp.Packet{
				nal(10, 100, true, 0x61, 0x11),
				nal(11, 200, true, 0x61, 0x22),
			},
			want: [][]byte{
				{0, 0, 0, 2, 0x61, 0x11},
				{0, 0, 0, 2, 0x61, 0x22},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got [][]byte

			handler := RTPDepay(
				&core.Codec{
					Name:      core.CodecH264,
					ClockRate: 90000,
				},
				func(packet *core.Packet) {
					if got := packet.Version; got != uint8(RTPPacketVersionAVC) {
						t.Fatalf("packet.Version = %v, want %v", got, uint8(RTPPacketVersionAVC))
					}

					// Copy the payload because RTPDepay may reuse its buffer.
					got = append(got, append([]byte(nil), packet.Payload...))
				},
			)

			for _, packet := range tt.packets {
				handler(packet)
			}

			if want, got := tt.want, got; !reflect.DeepEqual(got, want) {
				t.Fatalf("got = %v, want %v", got, want)
			}
		})
	}
}

func TestRTPDepayCachesInBandParameterSets(t *testing.T) {
	sps := []byte{0x67, 0x4D, 0x00, 0x28}
	pps := []byte{0x68, 0xEE, 0x3C, 0x80}
	idr := []byte{0x65, 0x88, 0x84}

	// STAP-A containing SPS + PPS
	stapA := []byte{24, 0, byte(len(sps))}
	stapA = append(stapA, sps...)
	stapA = append(stapA, 0, byte(len(pps)))
	stapA = append(stapA, pps...)

	var frames [][]byte
	depay := RTPDepay(
		&core.Codec{Name: core.CodecH264, ClockRate: 90000}, // no sprop-parameter-sets
		func(pkt *core.Packet) {
			frames = append(frames, append([]byte(nil), pkt.Payload...))
		},
	)

	// 1. First IDR preceded by STAP-A (SPS+PPS)
	depay(&rtp.Packet{Header: rtp.Header{SequenceNumber: 1, Timestamp: 1000, Marker: false}, Payload: stapA})
	depay(&rtp.Packet{Header: rtp.Header{SequenceNumber: 2, Timestamp: 1000, Marker: true}, Payload: idr})

	// 2. Second IDR arrives WITHOUT SPS/PPS (e.g. STAP-A lost over UDP)
	depay(&rtp.Packet{Header: rtp.Header{SequenceNumber: 10, Timestamp: 2000, Marker: true}, Payload: idr})

	if len(frames) != 2 {
		t.Fatalf("got %d frames, want 2", len(frames))
	}
	wantTypes := []byte{NALUTypeSPS, NALUTypePPS, NALUTypeIFrame}
	for i, frame := range frames {
		if got := NALUTypes(frame); !reflect.DeepEqual(got, wantTypes) {
			t.Fatalf("frame[%d] NALUTypes = %v, want %v", i, got, wantTypes)
		}
	}
}

func TestRTPDepayTolerantPartialIDR(t *testing.T) {
	codec := &core.Codec{
		Name:      core.CodecH264,
		ClockRate: 90000,
		FmtpLine:  "packetization-mode=1;profile-level-id=4D0028;sprop-parameter-sets=Z00AKJpk,aO48gA==",
	}

	chunk1 := make([]byte, 300)
	chunk2 := make([]byte, 300)
	for i := range chunk1 {
		chunk1[i] = 0xAA
		chunk2[i] = 0xBB
	}

	makeFUA := func(seq uint16, ts uint32, hdr byte, body []byte) *rtp.Packet {
		p := make([]byte, 2+len(body))
		p[0] = 0x7C // NRI=3, type=28 (FU-A)
		p[1] = hdr
		copy(p[2:], body)
		return &rtp.Packet{Header: rtp.Header{SequenceNumber: seq, Timestamp: ts}, Payload: p}
	}

	var got []*core.Packet
	depay := RTPDepayTolerant(codec, func(pkt *core.Packet) {
		cp := *pkt
		cp.Payload = append([]byte(nil), pkt.Payload...)
		got = append(got, &cp)
	})

	// IDR FU-A start + middle, then seq 12 is lost, seq 13 is End fragment.
	depay(makeFUA(10, 1000, 0x85, chunk1))
	depay(makeFUA(11, 1000, 0x05, chunk2))
	depay(makeFUA(13, 1000, 0x45, []byte{0xCC}))

	if len(got) != 1 {
		t.Fatalf("got %d frames, want 1 partial IDR", len(got))
	}
	if !IsKeyframe(got[0].Payload) {
		t.Fatal("emitted partial IDR failed IsKeyframe check")
	}
	if got[0].Timestamp != 1000 {
		t.Fatalf("timestamp = %d, want 1000", got[0].Timestamp)
	}
	wantTypes := []byte{NALUTypeSPS, NALUTypePPS, NALUTypeIFrame}
	if types := NALUTypes(got[0].Payload); !reflect.DeepEqual(types, wantTypes) {
		t.Fatalf("NALUTypes = %v, want %v", types, wantTypes)
	}

	// Damaged P-frame FU-A must still be dropped.
	depay(makeFUA(20, 2000, 0x81, chunk1))
	depay(makeFUA(22, 2000, 0x41, chunk2))
	if len(got) != 1 {
		t.Fatalf("damaged P-frame should not have been emitted, got %d frames", len(got))
	}
}
