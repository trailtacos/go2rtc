package srtp

import (
	"encoding/binary"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
)

type Server struct {
	address  string
	conn     net.PacketConn
	sessions atomic.Pointer[map[uint32]*Session]
	mu       sync.Mutex
}

func NewServer(address string) *Server {
	s := &Server{address: address}
	empty := map[uint32]*Session{}
	s.sessions.Store(&empty)
	return s
}

func (s *Server) Port() int {
	if s.conn != nil {
		return s.conn.LocalAddr().(*net.UDPAddr).Port
	}

	_, a, _ := net.SplitHostPort(s.address)
	i, _ := strconv.Atoi(a)
	return i
}

func (s *Server) AddSession(session *Session) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := session.init(); err != nil {
		return
	}

	var cur map[uint32]*Session
	if p := s.sessions.Load(); p != nil {
		cur = *p
	}
	if len(cur) == 0 {
		var err error
		if s.conn, err = net.ListenPacket("udp", s.address); err != nil {
			return
		}
		go s.handle()
	}

	session.conn = s.conn

	next := make(map[uint32]*Session, len(cur)+1)
	for k, v := range cur {
		next[k] = v
	}
	next[session.Remote.SSRC] = session
	s.sessions.Store(&next)
}

func (s *Server) DelSession(session *Session) {
	s.mu.Lock()

	var cur map[uint32]*Session
	if p := s.sessions.Load(); p != nil {
		cur = *p
	}
	next := make(map[uint32]*Session, len(cur))
	for k, v := range cur {
		if k != session.Remote.SSRC {
			next[k] = v
		}
	}
	s.sessions.Store(&next)

	// check s.conn for https://github.com/AlexxIT/go2rtc/issues/734
	if len(next) == 0 && s.conn != nil {
		_ = s.conn.Close()
	}

	s.mu.Unlock()
}

func (s *Server) GetSession(ssrc uint32) *Session {
	if p := s.sessions.Load(); p != nil {
		return (*p)[ssrc]
	}
	return nil
}

func (s *Server) handle() error {
	b := make([]byte, 2048)
	for {
		n, _, err := s.conn.ReadFrom(b)
		if err != nil {
			return err
		}

		// Multiplexing RTP Data and Control Packets on a Single Port
		// https://datatracker.ietf.org/doc/html/rfc5761

		switch packetType := b[1]; packetType {
		case 99, 110, 0x80 | 99, 0x80 | 110:
			// this is default position for SSRC in RTP packet
			ssrc := binary.BigEndian.Uint32(b[8:])
			if session := s.GetSession(ssrc); session != nil {
				session.ReadRTP(b[:n])
			}

		case 200, 201, 202, 203, 204, 205, 206, 207:
			// this is default position for SSRC in RTCP packet
			ssrc := binary.BigEndian.Uint32(b[4:])
			if session := s.GetSession(ssrc); session != nil {
				session.ReadRTCP(b[:n])
			}
		}
	}
}
