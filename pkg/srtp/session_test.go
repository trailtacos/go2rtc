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
