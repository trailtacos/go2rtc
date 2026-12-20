package homekit

import (
	"errors"
	"fmt"
	"math/rand"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/opus"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
)

// Deprecated: rename to Producer
type Client struct {
	core.Connection

	hap  *hap.Client
	srtp *srtp.Server

	videoConfig camera.SupportedVideoStreamConfiguration
	audioConfig camera.SupportedAudioStreamConfiguration

	videoSession *srtp.Session
	audioSession *srtp.Session

	stream *camera.Stream
	mu     sync.Mutex

	audioTxMu     sync.Mutex
	audioOutTS    uint32
	audioLastSend time.Time

	MaxWidth  int `json:"-"`
	MaxHeight int `json:"-"`
	Bitrate   int `json:"-"` // in bits/s
}

func Dial(rawURL string, server *srtp.Server) (*Client, error) {
	conn, err := hap.Dial(rawURL)
	if err != nil {
		return nil, err
	}

	client := &Client{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "homekit",
			Protocol:   "udp",
			RemoteAddr: conn.Conn.RemoteAddr().String(),
			Source:     rawURL,
			Transport:  conn,
		},
		hap:  conn,
		srtp: server,
	}

	return client, nil
}

func (c *Client) Conn() net.Conn {
	return c.hap.Conn
}

func (c *Client) GetMedias() []*core.Media {
	if c.Medias != nil {
		return c.Medias
	}

	acc, err := c.hap.GetFirstAccessory()
	if err != nil {
		return nil
	}

	// Some cameras (ex. Logitech Circle 2) expose several RTP stream
	// services and the first one is a stub: streaming status "unavailable"
	// and a video config carrying no VideoAttrs. acc.GetCharacter() scans
	// the whole accessory and returns that one. Pick the richest service
	// that actually parses, like GetFreeStream() does on the stream side.
	found := false
	for _, srv := range acc.Services {
		charVideo := srv.GetCharacter(camera.TypeSupportedVideoStreamConfiguration)
		charAudio := srv.GetCharacter(camera.TypeSupportedAudioStreamConfiguration)
		if charVideo == nil || charAudio == nil {
			continue
		}

		var videoConfig camera.SupportedVideoStreamConfiguration
		if charVideo.ReadTLV8(&videoConfig) != nil || len(videoConfig.Codecs) == 0 ||
			len(videoConfig.Codecs[0].CodecParams) == 0 {
			continue
		}

		var audioConfig camera.SupportedAudioStreamConfiguration
		if charAudio.ReadTLV8(&audioConfig) != nil || len(audioConfig.Codecs) == 0 ||
			len(audioConfig.Codecs[0].CodecParams) == 0 {
			continue
		}

		if !found || len(videoConfig.Codecs[0].VideoAttrs) > len(c.videoConfig.Codecs[0].VideoAttrs) {
			c.videoConfig = videoConfig
			c.audioConfig = audioConfig
			found = true
		}
	}
	if !found {
		return nil
	}

	c.SDP = fmt.Sprintf("%+v\n%+v", c.videoConfig, c.audioConfig)

	c.Medias = []*core.Media{
		videoToMedia(c.videoConfig.Codecs),
		audioToMedia(c.audioConfig.Codecs),
		{
			Kind:      core.KindVideo,
			Direction: core.DirectionRecvonly,
			Codecs: []*core.Codec{
				{
					Name:        core.CodecJPEG,
					ClockRate:   90000,
					PayloadType: core.PayloadTypeRAW,
				},
			},
		},
	}

	// Expose two-way audio backchannel if the accessory has a Speaker service
	// (HAP type "113") and supports Opus audio.
	if acc.GetService("113") != nil {
		for _, ac := range c.audioConfig.Codecs {
			if ac.CodecType == camera.AudioCodecTypeOpus {
				c.Medias = append(c.Medias, &core.Media{
					Kind:      core.KindAudio,
					Direction: core.DirectionSendonly,
					Codecs: []*core.Codec{
						{Name: core.CodecOpus},
					},
				})
				break
			}
		}
	}

	return c.Medias
}

func (c *Client) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	sender := core.NewSender(media, codec)

	var sessionInit bool
	var tsOffset uint32

	sender.Handler = func(packet *rtp.Packet) {
		c.mu.Lock()
		sess := c.audioSession
		c.mu.Unlock()
		if sess == nil {
			return
		}

		out := *packet
		c.audioTxMu.Lock()
		now := time.Now()
		if !sessionInit {
			sessionInit = true
			if !c.audioLastSend.IsZero() {
				// Advance smoothly from the previous talkback session on this
				// HomeKit stream so the camera's 16 kHz jitter buffer never
				// sees a backwards RTP timestamp jump on repeated Talk presses.
				elapsed := now.Sub(c.audioLastSend)
				if elapsed < 20*time.Millisecond {
					elapsed = 20 * time.Millisecond
				}
				baseTS := c.audioOutTS + uint32(elapsed*16000/time.Second)
				tsOffset = baseTS - packet.Timestamp
				if r, ok := any(sess).(interface{ ResetSenderReport() }); ok {
					r.ResetSenderReport()
				}
			}
		}
		out.Timestamp = packet.Timestamp + tsOffset
		c.audioOutTS = out.Timestamp
		c.audioLastSend = now
		c.audioTxMu.Unlock()

		if n, err := sess.WriteRTP(&out); err == nil {
			c.Send += n
		}
	}

	if codec.Name == core.CodecOpus {
		sender.Handler = opus.RepackToHAP(20, sender.Handler)
	}

	sender.HandleRTP(track)
	c.mu.Lock()
	c.Senders = append(c.Senders, sender)
	c.mu.Unlock()
	return nil
}

// StopUnusedTracks closes and forgets detached backchannel senders when a
// talkback consumer disconnects while the HomeKit stream remains active.
func (c *Client) StopUnusedTracks() {
	var closed []*core.Sender

	c.mu.Lock()
	c.Senders = slices.DeleteFunc(c.Senders, func(sender *core.Sender) bool {
		if sender.HasParent() {
			return false
		}
		closed = append(closed, sender)
		return true
	})
	c.mu.Unlock()

	for _, sender := range closed {
		sender.Close()
	}
}

func (c *Client) Start() error {
	c.mu.Lock()
	hasSenders := len(c.Senders) > 0
	c.mu.Unlock()

	if len(c.Receivers) == 0 && !hasSenders {
		return errors.New("producer without tracks")
	}

	if len(c.Receivers) > 0 && c.Receivers[0].Codec.Name == core.CodecJPEG {
		return c.startMJPEG()
	}

	videoTrack := c.trackByKind(core.KindVideo)
	videoCodec := trackToVideo(videoTrack, &c.videoConfig.Codecs[0], c.MaxWidth, c.MaxHeight)

	audioTrack := c.trackByKind(core.KindAudio)
	audioCodec := trackToAudio(audioTrack, &c.audioConfig.Codecs[0])

	c.mu.Lock()
	c.videoSession = &srtp.Session{
		Local:        c.srtpEndpoint(),
		PayloadType:  99,
		RTCPInterval: 500 * time.Millisecond,
	}
	c.audioSession = &srtp.Session{
		Local:        c.srtpEndpoint(),
		PayloadType:  110,
		RTCPInterval: 5 * time.Second,
	}
	c.mu.Unlock()

	var err error
	c.stream, err = camera.NewStream(c.hap, videoCodec, audioCodec, c.videoSession, c.audioSession, c.Bitrate)
	if err != nil {
		return err
	}

	c.srtp.AddSession(c.videoSession)
	c.srtp.AddSession(c.audioSession)

	deadline := time.NewTimer(core.ConnDeadline)

	if videoTrack != nil {
		c.videoSession.OnReadRTP = func(packet *rtp.Packet) {
			deadline.Reset(core.ConnDeadline)
			videoTrack.WriteRTP(packet)
			c.Recv += len(packet.Payload)
		}

		if audioTrack != nil {
			c.audioSession.OnReadRTP = func(packet *rtp.Packet) {
				audioTrack.WriteRTP(packet)
				c.Recv += len(packet.Payload)
			}
		}
	} else if audioTrack != nil {
		c.audioSession.OnReadRTP = func(packet *rtp.Packet) {
			deadline.Reset(core.ConnDeadline)
			audioTrack.WriteRTP(packet)
			c.Recv += len(packet.Payload)
		}
	} else {
		// Backchannel-only session: keep alive on incoming audio RTP.
		c.audioSession.OnReadRTP = func(packet *rtp.Packet) {
			deadline.Reset(core.ConnDeadline)
		}
	}

	if c.audioSession.OnReadRTP != nil {
		c.audioSession.OnReadRTP = timekeeper(c.audioSession.OnReadRTP)
	}

	<-deadline.C

	return nil
}

func (c *Client) Stop() error {
	if c.videoSession != nil && c.videoSession.Remote != nil {
		c.srtp.DelSession(c.videoSession)
	}
	if c.audioSession != nil && c.audioSession.Remote != nil {
		c.srtp.DelSession(c.audioSession)
	}

	return c.Connection.Stop()
}

func (c *Client) trackByKind(kind string) *core.Receiver {
	for _, receiver := range c.Receivers {
		if receiver.Codec.Kind() == kind {
			return receiver
		}
	}
	return nil
}

func (c *Client) startMJPEG() error {
	receiver := c.Receivers[0]

	for {
		b, err := c.hap.GetImage(1920, 1080)
		if err != nil {
			return err
		}

		c.Recv += len(b)

		packet := &rtp.Packet{
			Header:  rtp.Header{Timestamp: core.Now90000()},
			Payload: b,
		}
		receiver.WriteRTP(packet)
	}
}

func (c *Client) srtpEndpoint() *srtp.Endpoint {
	return &srtp.Endpoint{
		Addr:       c.hap.LocalIP(),
		Port:       uint16(c.srtp.Port()),
		MasterKey:  []byte(core.RandString(16, 0)),
		MasterSalt: []byte(core.RandString(14, 0)),
		SSRC:       rand.Uint32(),
	}
}

func timekeeper(handler core.HandlerFunc) core.HandlerFunc {
	const sampleRate = 16000
	const sampleSize = 480

	var send time.Duration
	var firstTime time.Time

	return func(packet *rtp.Packet) {
		now := time.Now()

		if send != 0 {
			elapsed := now.Sub(firstTime) * sampleRate / time.Second
			if send+sampleSize > elapsed {
				return // drop overflow frame
			}
		} else {
			firstTime = now
		}

		send += sampleSize

		packet.Timestamp = uint32(send)

		handler(packet)
	}
}
