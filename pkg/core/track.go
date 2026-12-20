package core

import (
	"encoding/json"
	"errors"
	"slices"

	"github.com/pion/rtp"
)

var ErrCantGetTrack = errors.New("can't get track")

type Receiver struct {
	Node

	// Deprecated: should be removed
	Media *Media `json:"-"`
	// Deprecated: should be removed
	ID byte `json:"-"` // Channel for RTSP, PayloadType for MPEG-TS

	Bytes   int `json:"bytes,omitempty"`
	Packets int `json:"packets,omitempty"`

	gop          []*Packet
	gopBytes     int
	gopMaxPkts   int
	gopMaxBytes  int
	gopTruncated bool
	gopIsKey     func(*Packet) bool
}

func NewReceiver(media *Media, codec *Codec) *Receiver {
	r := &Receiver{
		Node:  Node{id: NewID(), Codec: codec},
		Media: media,
	}
	r.Input = func(packet *Packet) {
		r.mu.Lock()
		r.Bytes += len(packet.Payload)
		r.Packets++
		if r.gopIsKey != nil {
			r.cacheGOP(packet)
		}
		childs := r.childs
		r.mu.Unlock()

		for _, child := range childs {
			child.Input(packet)
		}
	}
	return r
}

// EnableGOPCache retains the current GOP (starting at the latest keyframe) and
// replays it synchronously to each newly attached child before live packets
// flow. Calls after the first are no-ops so existing cached frames are kept.
func (r *Receiver) EnableGOPCache(maxPackets, maxBytes int, isKeyframe func(*Packet) bool) {
	if maxPackets <= 0 || maxBytes <= 0 || isKeyframe == nil {
		return
	}
	r.mu.Lock()
	if r.gopIsKey == nil {
		r.gopMaxPkts = maxPackets
		r.gopMaxBytes = maxBytes
		r.gopIsKey = isKeyframe
		r.onChild = r.replayGOP
	}
	r.mu.Unlock()
}

func (r *Receiver) cacheGOP(packet *Packet) {
	if r.gopIsKey(packet) {
		r.gop = append(r.gop[:0], packet)
		r.gopBytes = len(packet.Payload)
		r.gopTruncated = false
		return
	}
	if r.gopTruncated || len(r.gop) == 0 {
		return
	}
	if len(r.gop) >= r.gopMaxPkts || r.gopBytes+len(packet.Payload) > r.gopMaxBytes {
		r.gop = r.gop[:0]
		r.gopBytes = 0
		r.gopTruncated = true
		return
	}
	r.gop = append(r.gop, packet)
	r.gopBytes += len(packet.Payload)
}

func (r *Receiver) replayGOP(child *Node) {
	if r.gopTruncated || len(r.gop) == 0 || child == nil || child.Input == nil {
		return
	}
	n := len(r.gop)
	frames := 0
	for i := 1; i < n; i++ {
		if r.gop[i].Timestamp != r.gop[i-1].Timestamp {
			frames++
		}
	}
	if frames == 0 {
		for _, pkt := range r.gop {
			child.Input(pkt)
		}
		return
	}
	// Pack cached GOP frame timestamps tightly (1 ms / 90 ticks apart at 90 kHz)
	// ending at the newest live frame's timestamp so WebRTC players decode
	// straight to live without inflating their jitter buffer with a 1-2s burst.
	const step uint32 = 90
	lastTS := r.gop[n-1].Timestamp
	frameIdx := 0
	for i, pkt := range r.gop {
		if i > 0 && pkt.Timestamp != r.gop[i-1].Timestamp {
			frameIdx++
		}
		clone := *pkt
		clone.Timestamp = lastTS - uint32(frames-frameIdx)*step
		child.Input(&clone)
	}
}

// Deprecated: should be removed
func (r *Receiver) WriteRTP(packet *rtp.Packet) {
	r.Input(packet)
}

// Deprecated: should be removed
func (r *Receiver) Senders() []*Sender {
	if len(r.children()) > 0 {
		return []*Sender{{}}
	} else {
		return nil
	}
}

// Deprecated: should be removed
func (r *Receiver) Replace(target *Receiver) {
	MoveNode(&target.Node, &r.Node)
}

func (r *Receiver) Close() {
	r.Node.Close()
}

type Sender struct {
	Node

	// Deprecated:
	Media *Media `json:"-"`
	// Deprecated:
	Handler HandlerFunc `json:"-"`

	Bytes   int `json:"bytes,omitempty"`
	Packets int `json:"packets,omitempty"`
	Drops   int `json:"drops,omitempty"`

	buf  chan *Packet
	done chan struct{}
}

func NewSender(media *Media, codec *Codec) *Sender {
	var bufSize uint16

	if GetKind(codec.Name) == KindVideo {
		if codec.IsRTP() {
			// in my tests 40Mbit/s 4K-video can generate up to 1500 items
			// for the h264.RTPDepay => RTPPay queue
			bufSize = 4096
		} else {
			bufSize = 64
		}
	} else {
		bufSize = 128
	}

	buf := make(chan *Packet, bufSize)
	s := &Sender{
		Node:  Node{id: NewID(), Codec: codec},
		Media: media,
		buf:   buf,
	}
	s.Input = func(packet *Packet) {
		s.mu.Lock()
		// unblock write to nil chan - OK, write to closed chan - panic
		select {
		case s.buf <- packet:
			s.Bytes += len(packet.Payload)
			s.Packets++
		default:
			s.Drops++
		}
		s.mu.Unlock()
	}
	s.Output = func(packet *Packet) {
		s.Handler(packet)
	}
	return s
}

// Deprecated: should be removed
func (s *Sender) HandleRTP(parent *Receiver) {
	s.WithParent(parent)
	s.Start()
}

// Deprecated: should be removed
func (s *Sender) Bind(parent *Receiver) {
	s.WithParent(parent)
}

func (s *Sender) WithParent(parent *Receiver) *Sender {
	s.Node.WithParent(&parent.Node)
	return s
}

func (s *Sender) Start() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.buf == nil || s.done != nil {
		return
	}
	s.done = make(chan struct{})

	// pass buf directly so that it's impossible for buf to be nil
	go func(buf chan *Packet) {
		for packet := range buf {
			s.Output(packet)
		}
		close(s.done)
	}(s.buf)
}

// FlushAndStart discards stale packets buffered before Start (for example,
// while a WebRTC PeerConnection completes ICE/DTLS), replays the parent's
// freshest cached GOP if present, and starts delivering live packets.
// Non-GOP-cached video tracks keep their buffered packets so an initial
// keyframe is not lost.
func (s *Sender) FlushAndStart() {
	s.mu.Lock()
	if s.buf == nil || s.done != nil {
		s.mu.Unlock()
		return
	}
	parent := s.parent
	isAudio := s.Codec != nil && s.Codec.IsAudio()
	s.mu.Unlock()

	if parent != nil {
		parent.mu.Lock()
		hasGOPReplay := parent.onChild != nil && slices.Contains(parent.childs, &s.Node)
		if hasGOPReplay || isAudio {
			s.mu.Lock()
			if s.buf != nil && s.done == nil {
			drain:
				for {
					select {
					case <-s.buf:
					default:
						break drain
					}
				}
			}
			s.mu.Unlock()
			if hasGOPReplay {
				parent.onChild(&s.Node)
			}
		}
		parent.mu.Unlock()
	}

	s.Start()
}

func (s *Sender) Wait() {
	s.mu.Lock()
	done := s.done
	s.mu.Unlock()

	if done != nil {
		<-done
	}
}

func (s *Sender) State() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.buf == nil {
		return "closed"
	}
	if s.done == nil {
		return "new"
	}
	return "connected"
}

func (s *Sender) Close() {
	// close buffer if exists
	s.mu.Lock()
	if s.buf != nil {
		close(s.buf) // exit from for range loop
		s.buf = nil  // prevent writing to closed chan
	}
	s.mu.Unlock()

	s.Node.Close()
}

func (r *Receiver) MarshalJSON() ([]byte, error) {
	r.mu.Lock()
	v := struct {
		ID      uint32   `json:"id"`
		Codec   *Codec   `json:"codec"`
		Childs  []uint32 `json:"childs,omitempty"`
		Bytes   int      `json:"bytes,omitempty"`
		Packets int      `json:"packets,omitempty"`
	}{
		ID:      r.Node.id,
		Codec:   r.Node.Codec,
		Bytes:   r.Bytes,
		Packets: r.Packets,
	}
	for _, child := range r.childs {
		v.Childs = append(v.Childs, child.id)
	}
	r.mu.Unlock()
	return json.Marshal(v)
}

func (s *Sender) MarshalJSON() ([]byte, error) {
	s.mu.Lock()
	v := struct {
		ID      uint32 `json:"id"`
		Codec   *Codec `json:"codec"`
		Parent  uint32 `json:"parent,omitempty"`
		Bytes   int    `json:"bytes,omitempty"`
		Packets int    `json:"packets,omitempty"`
		Drops   int    `json:"drops,omitempty"`
	}{
		ID:      s.Node.id,
		Codec:   s.Node.Codec,
		Bytes:   s.Bytes,
		Packets: s.Packets,
		Drops:   s.Drops,
	}
	if s.parent != nil {
		v.Parent = s.parent.id
	}
	s.mu.Unlock()
	return json.Marshal(v)
}
