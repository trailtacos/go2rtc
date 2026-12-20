package homekit

import (
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
)

func TestGetTrackStoresLateAudioReceiver(t *testing.T) {
	audioMedia := &core.Media{
		Kind:      core.KindAudio,
		Direction: core.DirectionRecvonly,
		Codecs:    []*core.Codec{{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}},
	}
	c := &Client{
		Connection: core.Connection{Medias: []*core.Media{audioMedia}},
	}

	onRead := func(packet *rtp.Packet) {
		if tr := c.audioTrack.Load(); tr != nil {
			tr.WriteRTP(packet)
		}
	}

	// Packet arriving before GetTrack is safely ignored.
	onRead(&rtp.Packet{Header: rtp.Header{Timestamp: 320}, Payload: []byte{0xF8, 0x01}})

	// Late audio consumer attaches via GetTrack.
	tr, err := c.GetTrack(audioMedia, audioMedia.Codecs[0])
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan *rtp.Packet, 1)
	sink := core.NewSender(audioMedia, audioMedia.Codecs[0])
	sink.Handler = func(p *rtp.Packet) {
		done <- p
	}
	sink.HandleRTP(tr)
	defer sink.Close()

	// Next packet immediately reaches the late-attached receiver.
	onRead(&rtp.Packet{Header: rtp.Header{Timestamp: 640}, Payload: []byte{0xF8, 0x02}})
	select {
	case pkt := <-done:
		if pkt.Timestamp != 640 {
			t.Fatalf("got ts=%d, want 640", pkt.Timestamp)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for late-attached audio packet")
	}
}
