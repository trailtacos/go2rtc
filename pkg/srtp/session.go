package srtp

import (
	"net"
	"sync"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/srtp/v3"
)

type Session struct {
	Local  *Endpoint
	Remote *Endpoint

	OnReadRTP func(packet *rtp.Packet)

	Recv int // bytes recv
	Send int // bytes send

	conn net.PacketConn // local conn endpoint

	PayloadType  uint8
	RTCPInterval time.Duration

	writeMu     sync.Mutex
	writeSeq    uint16
	writePlain  []byte
	writeCipher []byte
	senderRTCP  rtcp.SenderReport
	senderTime  time.Time

	// RFC 3550 reception stats (only touched by Server.handle goroutine)
	recvInit      bool
	baseSeq       uint32
	maxSeq        uint16
	cycles        uint32
	received      uint32
	expectedPrior uint32
	receivedPrior uint32
}

type Endpoint struct {
	Addr       string
	Port       uint16
	MasterKey  []byte
	MasterSalt []byte
	SSRC       uint32

	addr net.Addr
	srtp *srtp.Context
}

func (e *Endpoint) init() (err error) {
	e.addr = &net.UDPAddr{IP: net.ParseIP(e.Addr), Port: int(e.Port)}
	e.srtp, err = srtp.CreateContext(e.MasterKey, e.MasterSalt, profile(e.MasterKey))
	return
}

func profile(key []byte) srtp.ProtectionProfile {
	switch len(key) {
	case 16:
		return srtp.ProtectionProfileAes128CmHmacSha1_80
		//case 32:
		//	return srtp.ProtectionProfileAes256CmHmacSha1_80
	}
	return 0
}

func (s *Session) init() error {
	if err := s.Local.init(); err != nil {
		return err
	}
	if err := s.Remote.init(); err != nil {
		return err
	}

	s.senderRTCP.SSRC = s.Local.SSRC
	s.senderTime = time.Time{}

	return nil
}

const ntpEpochOffset = 2208988800 // seconds between 1900-01-01 and 1970-01-01

// ntpTime converts a Go time to RFC 3550 64-bit NTP fixed-point format.
func ntpTime(t time.Time) uint64 {
	sec := uint64(t.Unix() + ntpEpochOffset)
	frac := (uint64(t.Nanosecond()) << 32) / 1e9
	return (sec << 32) | frac
}

// ResetSenderReport schedules an immediate RFC 3550 RTCP Sender Report before
// the next outgoing RTP packet (for example, when a new talkback speaker joins
// an existing SRTP session).
func (s *Session) ResetSenderReport() {
	s.writeMu.Lock()
	s.senderTime = time.Time{}
	s.writeMu.Unlock()
}

func (s *Session) WriteRTP(packet *rtp.Packet) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.Local == nil || s.Local.srtp == nil || s.Remote == nil || s.Remote.addr == nil || s.conn == nil {
		return 0, nil // before init call
	}

	if s.RTCPInterval > 0 {
		if now := time.Now(); s.senderTime.IsZero() || now.After(s.senderTime) {
			s.senderRTCP.NTPTime = ntpTime(now)
			s.senderRTCP.RTPTime = packet.Timestamp
			s.senderTime = now.Add(s.RTCPInterval)
			_, _ = s.writeRTCP(&s.senderRTCP)
		}
	}

	s.writeSeq++

	clone := rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			Marker:         packet.Marker,
			PayloadType:    s.PayloadType,
			SequenceNumber: s.writeSeq,
			Timestamp:      packet.Timestamp,
			SSRC:           s.Local.SSRC,
		},
		Payload: packet.Payload,
	}

	size := clone.MarshalSize()
	if cap(s.writePlain) < size {
		s.writePlain = make([]byte, size)
	}
	plain := s.writePlain[:size]
	n, err := clone.MarshalTo(plain)
	if err != nil {
		return 0, err
	}
	plain = plain[:n]

	s.senderRTCP.PacketCount++
	s.senderRTCP.RTPTime = clone.Timestamp
	s.senderRTCP.OctetCount += uint32(len(clone.Payload))

	if s.writeCipher, err = s.Local.srtp.EncryptRTP(s.writeCipher[:0], plain, nil); err != nil {
		return 0, err
	}

	return s.conn.WriteTo(s.writeCipher, s.Remote.addr)
}

func (s *Session) WriteRTCP(packet rtcp.Packet) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	return s.writeRTCP(packet)
}

func (s *Session) writeRTCP(packet rtcp.Packet) (int, error) {
	if s.Local == nil || s.Local.srtp == nil || s.Remote == nil || s.Remote.addr == nil || s.conn == nil {
		return 0, nil
	}
	b, err := packet.Marshal()
	if err != nil {
		return 0, err
	}
	b, err = s.Local.srtp.EncryptRTCP(nil, b, nil)
	if err != nil {
		return 0, err
	}
	return s.conn.WriteTo(b, s.Remote.addr)
}

func (s *Session) ReadRTP(b []byte) {
	packet := &rtp.Packet{}

	b, err := s.Remote.srtp.DecryptRTP(nil, b, &packet.Header)
	if err != nil {
		return
	}

	// DecryptRTP already unmarshaled packet.Header; slice payload directly
	// instead of unmarshaling the RTP header a second time.
	hdrSize := packet.Header.MarshalSize()
	if hdrSize > len(b) {
		return
	}
	end := len(b)
	if packet.Header.Padding {
		if end <= hdrSize {
			return
		}
		padLen := int(b[end-1])
		if padLen == 0 || hdrSize+padLen > end {
			return
		}
		end -= padLen
		packet.PaddingSize = byte(padLen)
	}
	packet.Payload = b[hdrSize:end]

	seq := packet.SequenceNumber
	if !s.recvInit {
		s.recvInit = true
		s.baseSeq = uint32(seq)
		s.maxSeq = seq
		s.received = 1
	} else {
		diff := int16(seq - s.maxSeq)
		if diff > 0 {
			if seq < s.maxSeq {
				s.cycles += 1 << 16
			}
			s.maxSeq = seq
		}
		s.received++
	}

	if s.OnReadRTP != nil {
		s.OnReadRTP(packet)
	}
}

func (s *Session) ReadRTCP(b []byte) {
	header := rtcp.Header{}
	b, err := s.Remote.srtp.DecryptRTCP(nil, b, &header)
	if err != nil {
		return
	}

	if header.Type != rtcp.TypeSenderReport {
		return
	}

	receiverRTCP := rtcp.ReceiverReport{SSRC: s.Local.SSRC}

	if s.recvInit {
		var lsr uint32
		if packets, err := rtcp.Unmarshal(b); err == nil && len(packets) > 0 {
			if sr, ok := packets[0].(*rtcp.SenderReport); ok {
				lsr = uint32((sr.NTPTime >> 16) & 0xFFFFFFFF)
			}
		}

		extMax := s.cycles | uint32(s.maxSeq)
		expected := extMax - s.baseSeq + 1
		var totalLost uint32
		if expected > s.received {
			totalLost = expected - s.received
			if totalLost > 0x00FFFFFF {
				totalLost = 0x00FFFFFF
			}
		}

		expectedInterval := expected - s.expectedPrior
		s.expectedPrior = expected
		receivedInterval := s.received - s.receivedPrior
		s.receivedPrior = s.received

		var fracLost uint8
		if expectedInterval > 0 && expectedInterval > receivedInterval {
			lostInterval := expectedInterval - receivedInterval
			fracLost = uint8((lostInterval << 8) / expectedInterval)
		}

		receiverRTCP.Reports = []rtcp.ReceptionReport{
			{
				SSRC:               s.Remote.SSRC,
				FractionLost:       fracLost,
				TotalLost:          totalLost,
				LastSequenceNumber: extMax,
				LastSenderReport:   lsr,
			},
		}
	}

	_, _ = s.WriteRTCP(&receiverRTCP)
}
