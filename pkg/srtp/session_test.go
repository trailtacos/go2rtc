package srtp

import (
	"net"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/srtp/v3"
)

type stubPacketConn struct {
	net.PacketConn
	packets [][]byte
}

func (c *stubPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	cp := append([]byte(nil), p...)
	c.packets = append(c.packets, cp)
	return len(p), nil
}

func TestNTPTimeRFC3550(t *testing.T) {
	// 2026-01-01T00:00:00.500000000Z
	ts := time.Date(2026, 1, 1, 0, 0, 0, 500_000_000, time.UTC)
	got := ntpTime(ts)
	wantSec := uint64(ts.Unix() + ntpEpochOffset)
	wantFrac := uint64(1 << 31) // 0.5 seconds

	if gotSec := got >> 32; gotSec != wantSec {
		t.Fatalf("NTP seconds = %d, want %d", gotSec, wantSec)
	}
	if gotFrac := got & 0xFFFFFFFF; gotFrac != wantFrac {
		t.Fatalf("NTP fraction = 0x%x, want 0x%x", gotFrac, wantFrac)
	}
}

func TestWriteRTPSendsImmediateRFC3550SenderReport(t *testing.T) {
	conn := &stubPacketConn{}
	key := []byte("0123456789abcdef")
	salt := []byte("0123456789abcd")

	sess := &Session{
		Local: &Endpoint{
			Addr: "127.0.0.1", Port: 5000,
			MasterKey: key, MasterSalt: salt, SSRC: 0x11223344,
		},
		Remote: &Endpoint{
			Addr: "127.0.0.1", Port: 5001,
			MasterKey: key, MasterSalt: salt, SSRC: 0x55667788,
		},
		conn:         conn,
		PayloadType:  110,
		RTCPInterval: 5 * time.Second,
	}
	if err := sess.init(); err != nil {
		t.Fatal(err)
	}

	before := time.Now()
	if _, err := sess.WriteRTP(&rtp.Packet{
		Header:  rtp.Header{SequenceNumber: 1, Timestamp: 16000},
		Payload: []byte{0x01, 0x02, 0x03},
	}); err != nil {
		t.Fatal(err)
	}
	after := time.Now()

	if len(conn.packets) != 2 {
		t.Fatalf("wrote %d packets, want 2 (immediate RTCP SR + RTP)", len(conn.packets))
	}

	decCtx, err := srtp.CreateContext(key, salt, srtp.ProtectionProfileAes128CmHmacSha1_80)
	if err != nil {
		t.Fatal(err)
	}

	// First packet must be the immediate RFC 3550 RTCP Sender Report.
	plainRTCP, err := decCtx.DecryptRTCP(nil, conn.packets[0], nil)
	if err != nil {
		t.Fatalf("DecryptRTCP failed: %v", err)
	}
	pkts, err := rtcp.Unmarshal(plainRTCP)
	if err != nil || len(pkts) != 1 {
		t.Fatalf("rtcp.Unmarshal = %v, %v", pkts, err)
	}
	sr, ok := pkts[0].(*rtcp.SenderReport)
	if !ok {
		t.Fatalf("expected *rtcp.SenderReport, got %T", pkts[0])
	}
	if sr.SSRC != 0x11223344 {
		t.Fatalf("SR SSRC = 0x%x, want 0x11223344", sr.SSRC)
	}
	if sr.RTPTime != 16000 {
		t.Fatalf("SR RTPTime = %d, want 16000", sr.RTPTime)
	}
	minNTP := ntpTime(before.Add(-time.Second))
	maxNTP := ntpTime(after.Add(time.Second))
	if sr.NTPTime < minNTP || sr.NTPTime > maxNTP {
		t.Fatalf("SR NTPTime = 0x%016x outside [%016x, %016x]", sr.NTPTime, minNTP, maxNTP)
	}

	// Second packet must be the encrypted RTP packet.
	plainRTP, err := decCtx.DecryptRTP(nil, conn.packets[1], nil)
	if err != nil {
		t.Fatalf("DecryptRTP failed: %v", err)
	}
	var gotRTP rtp.Packet
	if err := gotRTP.Unmarshal(plainRTP); err != nil {
		t.Fatal(err)
	}
	if gotRTP.Timestamp != 16000 || gotRTP.PayloadType != 110 {
		t.Fatalf("unexpected RTP packet: TS=%d PT=%d", gotRTP.Timestamp, gotRTP.PayloadType)
	}
}

func TestWriteRTPMonotonicSeqAndResetSenderReport(t *testing.T) {
	conn := &stubPacketConn{}
	key := []byte("0123456789abcdef")
	salt := []byte("0123456789abcd")

	sess := &Session{
		Local: &Endpoint{
			Addr: "127.0.0.1", Port: 5000,
			MasterKey: key, MasterSalt: salt, SSRC: 0x11223344,
		},
		Remote: &Endpoint{
			Addr: "127.0.0.1", Port: 5001,
			MasterKey: key, MasterSalt: salt, SSRC: 0x55667788,
		},
		conn:         conn,
		PayloadType:  110,
		RTCPInterval: time.Minute,
	}
	if err := sess.init(); err != nil {
		t.Fatal(err)
	}

	// Simulate Talk #1 (seq 14350, 14351) followed by ResetSenderReport and
	// Talk #2 from a fresh WebRTC PeerConnection with backwards seq (5000, 5001).
	for _, seq := range []uint16{14350, 14351} {
		if _, err := sess.WriteRTP(&rtp.Packet{
			Header:  rtp.Header{SequenceNumber: seq, Timestamp: 320},
			Payload: []byte{0xF8, 0x01},
		}); err != nil {
			t.Fatal(err)
		}
	}
	sess.ResetSenderReport()
	for _, seq := range []uint16{5000, 5001} {
		if _, err := sess.WriteRTP(&rtp.Packet{
			Header:  rtp.Header{SequenceNumber: seq, Timestamp: 64000},
			Payload: []byte{0xF8, 0x02},
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Expect: SR#1, RTP#1, RTP#2, SR#2, RTP#3, RTP#4 = 6 packets.
	if len(conn.packets) != 6 {
		t.Fatalf("wrote %d packets, want 6 (2 SRs + 4 RTPs)", len(conn.packets))
	}

	decCtx, err := srtp.CreateContext(key, salt, srtp.ProtectionProfileAes128CmHmacSha1_80)
	if err != nil {
		t.Fatal(err)
	}

	var gotSeqs []uint16
	var gotSRs int
	for _, raw := range conn.packets {
		if len(raw) >= 2 && raw[1] == 200 {
			if _, err := decCtx.DecryptRTCP(nil, raw, nil); err != nil {
				t.Fatalf("DecryptRTCP failed: %v", err)
			}
			gotSRs++
			continue
		}
		plain, err := decCtx.DecryptRTP(nil, raw, nil)
		if err != nil {
			t.Fatalf("DecryptRTP failed: %v", err)
		}
		var pkt rtp.Packet
		if err := pkt.Unmarshal(plain); err != nil {
			t.Fatal(err)
		}
		gotSeqs = append(gotSeqs, pkt.SequenceNumber)
	}

	if gotSRs != 2 {
		t.Fatalf("RTCP SR count = %d, want 2", gotSRs)
	}
	wantSeqs := []uint16{1, 2, 3, 4}
	for i := range wantSeqs {
		if gotSeqs[i] != wantSeqs[i] {
			t.Fatalf("outgoing SRTP seqs = %v, want %v", gotSeqs, wantSeqs)
		}
	}
}

func TestReadRTPSingleParseAndPadding(t *testing.T) {
	key := []byte("0123456789abcdef")
	salt := []byte("0123456789abcd")

	var got []*rtp.Packet
	sess := &Session{
		Local: &Endpoint{
			Addr: "127.0.0.1", Port: 5000,
			MasterKey: key, MasterSalt: salt, SSRC: 0x11223344,
		},
		Remote: &Endpoint{
			Addr: "127.0.0.1", Port: 5001,
			MasterKey: key, MasterSalt: salt, SSRC: 0x55667788,
		},
		OnReadRTP: func(p *rtp.Packet) { got = append(got, p) },
	}
	if err := sess.init(); err != nil {
		t.Fatal(err)
	}

	encCtx, err := srtp.CreateContext(key, salt, srtp.ProtectionProfileAes128CmHmacSha1_80)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Normal RTP packet.
	p1 := rtp.Packet{
		Header:  rtp.Header{Version: 2, Marker: true, PayloadType: 99, SequenceNumber: 10, Timestamp: 9000, SSRC: 0x55667788},
		Payload: []byte{0x65, 0x01, 0x02, 0x03},
	}
	raw1, err := p1.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	enc1, err := encCtx.EncryptRTP(nil, raw1, nil)
	if err != nil {
		t.Fatal(err)
	}
	sess.ReadRTP(enc1)

	// 2. Padded RTP packet (4 bytes of padding).
	p2 := rtp.Packet{
		Header:      rtp.Header{Version: 2, Padding: true, PayloadType: 99, SequenceNumber: 11, Timestamp: 12000, SSRC: 0x55667788},
		Payload:     []byte{0x41, 0xAA, 0xBB},
		PaddingSize: 4,
	}
	raw2, err := p2.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	enc2, err := encCtx.EncryptRTP(nil, raw2, nil)
	if err != nil {
		t.Fatal(err)
	}
	sess.ReadRTP(enc2)

	if len(got) != 2 {
		t.Fatalf("got %d packets, want 2", len(got))
	}
	if got[0].SequenceNumber != 10 || !got[0].Marker || string(got[0].Payload) != string(p1.Payload) {
		t.Fatalf("packet 0 mismatch: %+v", got[0])
	}
	if got[1].SequenceNumber != 11 || got[1].PaddingSize != 4 || string(got[1].Payload) != string(p2.Payload) {
		t.Fatalf("packet 1 mismatch: %+v", got[1])
	}
}

func TestServerGetSessionLockFreeLifecycle(t *testing.T) {
	srv := NewServer("127.0.0.1:0")
	if got := srv.GetSession(0x12345678); got != nil {
		t.Fatalf("expected nil session before add, got %v", got)
	}

	s1 := &Session{Remote: &Endpoint{SSRC: 0x11111111}}
	s2 := &Session{Remote: &Endpoint{SSRC: 0x22222222}}
	m := map[uint32]*Session{s1.Remote.SSRC: s1, s2.Remote.SSRC: s2}
	srv.sessions.Store(&m)

	if srv.GetSession(0x11111111) != s1 || srv.GetSession(0x22222222) != s2 {
		t.Fatal("lock-free GetSession returned wrong session")
	}

	srv.DelSession(s1)
	if srv.GetSession(0x11111111) != nil || srv.GetSession(0x22222222) != s2 {
		t.Fatal("DelSession did not remove only s1")
	}
	srv.DelSession(s2)
	if srv.GetSession(0x22222222) != nil {
		t.Fatal("DelSession did not remove s2")
	}
}
