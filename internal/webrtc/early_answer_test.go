package webrtc

import (
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

func TestMatchEarlyMedias(t *testing.T) {
	videoOffer := &core.Media{
		ID:        "0",
		Kind:      core.KindVideo,
		Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{
			{Name: core.CodecH264, ClockRate: 90000, PayloadType: 96},
			{Name: core.CodecVP8, ClockRate: 90000, PayloadType: 97},
		},
	}
	audioOffer := &core.Media{
		ID:             "1",
		Kind:           core.KindAudio,
		Direction:      core.DirectionSendonly,
		AllowTranscode: true,
		Codecs: []*core.Codec{
			{Name: core.CodecOpus, ClockRate: 48000, Channels: 2, PayloadType: 111},
			{Name: core.CodecPCMU, ClockRate: 8000, PayloadType: 0},
		},
	}
	micOffer := &core.Media{
		ID:        "1",
		Kind:      core.KindAudio,
		Direction: core.DirectionRecvonly,
		Codecs: []*core.Codec{
			{Name: core.CodecOpus, ClockRate: 48000, Channels: 2, PayloadType: 111},
		},
	}

	cachedLive := []*core.Media{
		{
			Kind:      core.KindVideo,
			Direction: core.DirectionRecvonly,
			Codecs:    []*core.Codec{{Name: core.CodecH264, ClockRate: 90000}},
		},
		{
			Kind:      core.KindAudio,
			Direction: core.DirectionRecvonly,
			Codecs:    []*core.Codec{{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}},
		},
	}

	// Empty cache returns nil.
	if hints := matchEarlyMedias([]*core.Media{videoOffer, audioOffer}, nil); hints != nil {
		t.Fatalf("expected nil hints on empty cache, got %v", hints)
	}

	// Live viewer matches video + audio.
	hints := matchEarlyMedias([]*core.Media{videoOffer, audioOffer}, cachedLive)
	if len(hints) != 2 || hints["0"].Name != core.CodecH264 || hints["1"].Name != core.CodecOpus {
		t.Fatalf("unexpected live hints: %+v", hints)
	}

	// Talkback viewer falls back to sync if backchannel is not yet cached.
	if hints := matchEarlyMedias([]*core.Media{videoOffer, micOffer, audioOffer}, cachedLive); hints != nil {
		t.Fatalf("expected nil hints when backchannel uncached, got %v", hints)
	}

	// Once backchannel is cached, talkback viewer also gets early answer.
	cachedTalk := append(cachedLive, &core.Media{
		Kind:      core.KindAudio,
		Direction: core.DirectionSendonly,
		Codecs:    []*core.Codec{{Name: core.CodecOpus}},
	})
	hints = matchEarlyMedias([]*core.Media{videoOffer, micOffer, audioOffer}, cachedTalk)
	if len(hints) != 2 || hints["0"].Name != core.CodecH264 || hints["1"].Name != core.CodecOpus {
		t.Fatalf("unexpected talk hints: %+v", hints)
	}
}
