package homekit

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/opus"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
)

// spropCache caches the last observed H.264 SPS/PPS pair ("<b64sps>,<b64pps>")
// per device_id + requested max resolution so RTSP/WebRTC/NUT consumers receive
// sprop-parameter-sets immediately even if initial SPS/PPS UDP packets drop.
var spropCache sync.Map // string ("device_id|WxH") -> string

// Deprecated: rename to Producer
type Client struct {
	core.Connection

	hap  *hap.Client
	srtp *srtp.Server

	acc *hap.Accessory

	videoConfig camera.SupportedVideoStreamConfiguration
	audioConfig camera.SupportedAudioStreamConfiguration

	videoSession *srtp.Session
	audioSession *srtp.Session
	videoTrack   atomic.Pointer[core.Receiver]
	audioTrack   atomic.Pointer[core.Receiver]

	stream   *camera.Stream
	stopCh   chan struct{}
	stopOnce sync.Once
	mu       sync.Mutex
	reused   bool
	dialHAP  func(string) (*hap.Client, error)

	audioTxMu     sync.Mutex
	audioOutTS    uint32
	audioLastSend time.Time

	MaxWidth  int `json:"-"`
	MaxHeight int `json:"-"`
	Bitrate   int `json:"-"` // in bits/s
}

func Dial(rawURL string, server *srtp.Server) (*Client, error) {
	var conn *hap.Client
	var cachedAcc *hap.Accessory
	var err error
	reused := false
	if conn, cachedAcc = takePooledHAP(rawURL); conn != nil {
		reused = true
	} else {
		conn, err = hap.Dial(rawURL)
		if err != nil {
			return nil, err
		}
	}

	var remoteAddr string
	if conn.Conn != nil && conn.Conn.RemoteAddr() != nil {
		remoteAddr = conn.Conn.RemoteAddr().String()
	}

	client := &Client{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "homekit",
			Protocol:   "udp",
			RemoteAddr: remoteAddr,
			Source:     rawURL,
			Transport:  conn,
		},
		hap:    conn,
		acc:    cachedAcc,
		srtp:   server,
		stopCh: make(chan struct{}),
		reused: reused,
	}

	return client, nil
}

func (c *Client) Conn() net.Conn {
	return c.hap.Conn
}

func (c *Client) redialFreshHAP() error {
	c.mu.Lock()
	old := c.hap
	c.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	c.reused = false
	dialFn := c.dialHAP
	if dialFn == nil {
		dialFn = hap.Dial
	}
	fresh, err := dialFn(c.Source)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.hap = fresh
	c.Transport = fresh
	if fresh.Conn != nil && fresh.Conn.RemoteAddr() != nil {
		c.RemoteAddr = fresh.Conn.RemoteAddr().String()
	}
	c.mu.Unlock()
	return nil
}

func (c *Client) GetMedias() []*core.Media {
	if c.Medias != nil {
		return c.Medias
	}

	acc := c.acc
	if acc == nil {
		var err error
		acc, err = c.hap.GetFirstAccessory()
		if err != nil && c.reused {
			// Pooled idle HAP socket went stale; transparently re-dial once.
			if c.redialFreshHAP() != nil {
				return nil
			}
			acc, err = c.hap.GetFirstAccessory()
		}
		if err != nil {
			return nil
		}
		c.acc = acc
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

	videoMedia := videoToMedia(c.videoConfig.Codecs)
	if key := c.spropCacheKey(); key != "" {
		if v, ok := spropCache.Load(key); ok {
			sprop := v.(string)
			for _, codec := range videoMedia.Codecs {
				if codec.Name == core.CodecH264 && !strings.Contains(codec.FmtpLine, "sprop-parameter-sets=") {
					codec.FmtpLine = "packetization-mode=1;" + codec.FmtpLine + ";sprop-parameter-sets=" + sprop
				}
			}
		}
	}

	c.Medias = []*core.Media{
		videoMedia,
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

func (c *Client) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	track, err := c.Connection.GetTrack(media, codec)
	if err != nil {
		return nil, err
	}
	switch codec.Kind() {
	case core.KindVideo:
		c.videoTrack.Store(track)
	case core.KindAudio:
		c.audioTrack.Store(track)
	}
	return track, nil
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
				sess.ResetSenderReport()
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
	if videoTrack != nil {
		c.videoTrack.Store(videoTrack)
	}
	videoCodec := trackToVideo(videoTrack, &c.videoConfig.Codecs[0], c.MaxWidth, c.MaxHeight)

	audioTrack := c.trackByKind(core.KindAudio)
	if audioTrack != nil {
		c.audioTrack.Store(audioTrack)
	}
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

	stream, err := camera.PrepareStreamWithAccessory(c.hap, c.acc, c.videoSession, c.audioSession)
	if err != nil && c.reused {
		// If the error is a slot/protocol error rather than a dead socket,
		// refresh /accessories on the existing pooled HAP socket first
		// (e.g. Apple Home took Slot 0 while our TCP session is still healthy).
		if !isTransportError(err) {
			if freshAcc, accErr := c.hap.GetFirstAccessory(); accErr == nil {
				c.acc = freshAcc
				stream, err = camera.PrepareStreamWithAccessory(c.hap, c.acc, c.videoSession, c.audioSession)
			}
		}
		if err != nil {
			// Pooled HAP socket went stale; transparently re-dial once.
			if redialErr := c.redialFreshHAP(); redialErr == nil {
				if freshAcc, accErr := c.hap.GetFirstAccessory(); accErr == nil {
					c.acc = freshAcc
					stream, err = camera.PrepareStreamWithAccessory(c.hap, c.acc, c.videoSession, c.audioSession)
				}
			}
		}
	}
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.stream = stream
	c.mu.Unlock()

	deadline := time.NewTimer(core.ConnDeadline)
	defer deadline.Stop()

	if videoTrack != nil {
		spropKey := c.spropCacheKey()
		var spsBuf, ppsBuf []byte
		var lastSprop string

		c.videoSession.OnReadRTP = func(packet *rtp.Packet) {
			deadline.Reset(core.ConnDeadline)
			if spropKey != "" && len(packet.Payload) >= 2 {
				if nt := packet.Payload[0] & 0x1F; nt == h264.NALUTypeSPS || nt == h264.NALUTypePPS || nt == 24 {
					if extractRTPParamSets(packet.Payload, &spsBuf, &ppsBuf) && len(spsBuf) > 0 && len(ppsBuf) > 0 {
						sprop := base64.StdEncoding.EncodeToString(spsBuf) + "," + base64.StdEncoding.EncodeToString(ppsBuf)
						if sprop != lastSprop {
							lastSprop = sprop
							spropCache.Store(spropKey, sprop)
						}
					}
				}
			}
			videoTrack.WriteRTP(packet)
			c.Recv += len(packet.Payload)
		}

		// Always install the audio RTP handler so audio consumers that attach
		// after Start() (e.g. when a video-only FFmpeg producer starts HomeKit
		// first and WebRTC/RTSP subscribes directly to HomeKit audio) receive
		// packets immediately without restarting the HomeKit session.
		c.audioSession.OnReadRTP = func(packet *rtp.Packet) {
			if tr := c.audioTrack.Load(); tr != nil {
				tr.WriteRTP(packet)
				c.Recv += len(packet.Payload)
			}
		}
	} else {
		// Audio-only or backchannel-only session: keep alive on incoming audio RTP
		// and forward packets whenever an audio receiver is attached.
		c.audioSession.OnReadRTP = func(packet *rtp.Packet) {
			deadline.Reset(core.ConnDeadline)
			if tr := c.audioTrack.Load(); tr != nil {
				tr.WriteRTP(packet)
				c.Recv += len(packet.Payload)
			}
		}
	}

	if c.audioSession.OnReadRTP != nil {
		if audioCodec.CodecType == camera.AudioCodecTypeOpus {
			hapRate := audioSampleRates[audioCodec.CodecParams[0].SampleRate[0]]
			c.audioSession.OnReadRTP = opusTimestampScaler(hapRate, c.audioSession.OnReadRTP)
		} else {
			c.audioSession.OnReadRTP = timekeeper(c.audioSession.OnReadRTP)
		}
	}

	// Register SRTP sessions and open UDP BEFORE SessionCommandStart so we
	// receive the camera's initial IDR keyframe instead of dropping it.
	c.srtp.AddSession(c.videoSession)
	c.srtp.AddSession(c.audioSession)

	if err = c.stream.Start(videoCodec, audioCodec, c.videoSession, c.audioSession, c.Bitrate); err != nil {
		c.srtp.DelSession(c.videoSession)
		c.srtp.DelSession(c.audioSession)
		return err
	}

	select {
	case <-deadline.C:
		return fmt.Errorf("homekit: media timeout: %w", os.ErrDeadlineExceeded)
	case <-c.stopCh:
		return nil
	}
}

func (c *Client) Stop() error {
	if c == nil {
		return nil
	}

	c.stopOnce.Do(func() {
		if c.stopCh != nil {
			close(c.stopCh)
		}
	})

	c.mu.Lock()
	stream := c.stream
	c.stream = nil
	vSess := c.videoSession
	aSess := c.audioSession
	hapClient := c.hap
	c.mu.Unlock()

	poolConn := false
	if stream != nil {
		if hapClient != nil && hapClient.Conn != nil {
			_ = hapClient.Conn.SetDeadline(time.Now().Add(time.Second))
		}
		if err := stream.Close(); err == nil && hapClient != nil && hapClient.Conn != nil {
			poolConn = true
		}
	}

	if vSess != nil && vSess.Remote != nil {
		c.srtp.DelSession(vSess)
	}
	if aSess != nil && aSess.Remote != nil {
		c.srtp.DelSession(aSess)
	}

	if poolConn {
		c.mu.Lock()
		acc := c.acc
		c.hap = nil
		c.Transport = nil
		c.mu.Unlock()
		putPooledHAP(c.Source, hapClient, acc)
	}

	return c.Connection.Stop()
}

func isTransportError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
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
		if err != nil && c.reused {
			if c.redialFreshHAP() == nil {
				b, err = c.hap.GetImage(1920, 1080)
			}
		}
		if err != nil {
			return err
		}
		c.reused = false

		c.Recv += len(b)

		packet := &rtp.Packet{
			Header:  rtp.Header{Timestamp: core.Now90000()},
			Payload: b,
		}
		receiver.WriteRTP(packet)
	}
}

func (c *Client) spropCacheKey() string {
	if c.hap == nil || c.hap.DeviceID == "" {
		return ""
	}
	return fmt.Sprintf("%s|%dx%d", c.hap.DeviceID, c.MaxWidth, c.MaxHeight)
}

// extractRTPParamSets extracts H.264 SPS (type 7) and PPS (type 8) NAL units
// from an RFC 6184 single-NALU or STAP-A RTP payload.
func extractRTPParamSets(payload []byte, sps, pps *[]byte) bool {
	if len(payload) < 2 || payload[0]&0x80 != 0 {
		return false
	}

	updated := false
	save := func(nalu []byte) {
		if len(nalu) < 2 || nalu[0]&0x80 != 0 || len(nalu) >= h264.PSMaxSize {
			return
		}
		switch nalu[0] & 0x1F {
		case h264.NALUTypeSPS:
			if len(nalu) >= 4 {
				*sps = append((*sps)[:0], nalu...)
				updated = true
			}
		case h264.NALUTypePPS:
			*pps = append((*pps)[:0], nalu...)
			updated = true
		}
	}

	switch payload[0] & 0x1F {
	case h264.NALUTypeSPS, h264.NALUTypePPS:
		save(payload)
	case 24: // STAP-A
		b := payload[1:]
		for len(b) >= 2 {
			n := int(binary.BigEndian.Uint16(b))
			b = b[2:]
			if n <= 0 || n > len(b) {
				break
			}
			save(b[:n])
			b = b[n:]
		}
	}
	return updated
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

// opusTimestampScaler converts HAP RFC 3550 Opus timestamps (8/16/24 kHz)
// to RFC 7587 48 kHz Opus RTP timestamps without dropping packets.
func opusTimestampScaler(hapSampleRate uint32, handler core.HandlerFunc) core.HandlerFunc {
	scale := uint32(1)
	if hapSampleRate > 0 && 48000%hapSampleRate == 0 {
		scale = 48000 / hapSampleRate
	}

	var initialized bool
	var prevTS uint32
	var outTS uint32

	return func(packet *rtp.Packet) {
		if !initialized {
			prevTS = packet.Timestamp
			outTS = packet.Timestamp * scale
			initialized = true
		} else {
			delta := packet.Timestamp - prevTS
			prevTS = packet.Timestamp
			outTS += delta * scale
		}

		packet.Timestamp = outTS
		handler(packet)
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
