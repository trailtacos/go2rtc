package srtp

import (
	"testing"

	"github.com/pion/rtp"
	"github.com/pion/srtp/v3"
)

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
