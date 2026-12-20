package srtp

import (
	"net"
	"testing"
	"time"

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

func TestWriteRTPReusesScratchBuffers(t *testing.T) {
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
		RTCPInterval: time.Hour,
	}
	if err := sess.init(); err != nil {
		t.Fatal(err)
	}

	decCtx, err := srtp.CreateContext(key, salt, srtp.ProtectionProfileAes128CmHmacSha1_80)
	if err != nil {
		t.Fatal(err)
	}

	for i := range 3 {
		payload := []byte{0xF8, byte(i + 1), byte(i + 2)}
		if _, err := sess.WriteRTP(&rtp.Packet{
			Header:  rtp.Header{SequenceNumber: uint16(i + 1), Timestamp: uint32(320 * (i + 1))},
			Payload: payload,
		}); err != nil {
			t.Fatal(err)
		}
		plain, err := decCtx.DecryptRTP(nil, conn.packets[i], nil)
		if err != nil {
			t.Fatalf("DecryptRTP #%d failed: %v", i, err)
		}
		var got rtp.Packet
		if err := got.Unmarshal(plain); err != nil {
			t.Fatal(err)
		}
		if string(got.Payload) != string(payload) {
			t.Fatalf("packet #%d payload mismatch: got %x want %x", i, got.Payload, payload)
		}
	}
}
