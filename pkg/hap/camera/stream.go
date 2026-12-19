package camera

import (
	"errors"
	"fmt"
	"strings"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
)

type Stream struct {
	id      string
	client  *hap.Client
	service *hap.Service
}

func PrepareStream(
	client *hap.Client, videoSession, audioSession *srtp.Session,
) (*Stream, error) {
	return PrepareStreamWithAccessory(client, nil, false, videoSession, audioSession)
}

func PrepareStreamWithAccessory(
	client *hap.Client, acc *hap.Accessory, refreshStatus bool,
	videoSession, audioSession *srtp.Session,
) (*Stream, error) {
	stream := &Stream{
		id:     core.RandString(16, 0),
		client: client,
	}

	if acc != nil {
		if err := stream.GetFreeStreamFromAccessory(acc, refreshStatus); err != nil {
			return nil, err
		}
	} else {
		if err := stream.GetFreeStream(); err != nil {
			return nil, err
		}
	}

	if err := stream.ExchangeEndpoints(videoSession, audioSession); err != nil {
		return nil, err
	}

	return stream, nil
}

func (s *Stream) Start(
	videoCodec *VideoCodecConfiguration, audioCodec *AudioCodecConfiguration,
	videoSession, audioSession *srtp.Session, bitrate int,
) error {
	if bitrate != 0 {
		bitrate /= 1024 // convert bps to kbps
	} else {
		// I don't know if 1920 is a good value. I'd prefer 4096 because that's
		// the value used by top cameras, like Dahua. However, Logitech cameras
		// do not start with this setting. Users tested the value 1920, but
		// unfortunately did not test 2048.
		// https://github.com/AlexxIT/go2rtc/issues/2425
		bitrate = 1920 // default kbps for general FullHD camera
	}

	videoCodec.RTPParams = []RTPParams{
		{
			PayloadType:  99,
			SSRC:         videoSession.Local.SSRC,
			MaxBitrate:   uint16(bitrate), // iPhone query 299Kbps, iPad/AppleTV query 802Kbps
			RTCPInterval: 0.5,
			MaxMTU:       []uint16{1378},
		},
	}
	audioCodec.RTPParams = []RTPParams{
		{
			PayloadType:  110,
			SSRC:         audioSession.Local.SSRC,
			MaxBitrate:   24, // any iDevice query 24Kbps (this is OK for 16KHz and 1 channel)
			RTCPInterval: 5,

			ComfortNoisePayloadType: []uint8{13},
		},
	}
	audioCodec.ComfortNoise = []byte{0}

	config := &SelectedStreamConfiguration{
		Control: SessionControl{
			SessionID: s.id,
			Command:   SessionCommandStart,
		},
		VideoCodec: *videoCodec,
		AudioCodec: *audioCodec,
	}

	return s.SetStreamConfig(config)
}

func NewStream(
	client *hap.Client, videoCodec *VideoCodecConfiguration, audioCodec *AudioCodecConfiguration,
	videoSession, audioSession *srtp.Session, bitrate int,
) (*Stream, error) {
	stream, err := PrepareStream(client, videoSession, audioSession)
	if err != nil {
		return nil, err
	}
	if err = stream.Start(videoCodec, audioCodec, videoSession, audioSession, bitrate); err != nil {
		return nil, err
	}
	return stream, nil
}

// GetFreeStream search free streaming service.
// Usual every HomeKit camera can stream only to two clients simultaniosly.
// So it has two similar services for streaming.
func (s *Stream) GetFreeStream() error {
	acc, err := s.client.GetFirstAccessory()
	if err != nil {
		return err
	}

	return s.GetFreeStreamFromAccessory(acc, false)
}

// GetFreeStreamFromAccessory picks an available RTP streaming service from a
// previously fetched accessory. When refreshStatus is true (cached accessory),
// it refreshes only the StreamingStatus characteristics via a single compact
// GET /characteristics call instead of re-fetching the entire /accessories tree.
func (s *Stream) GetFreeStreamFromAccessory(acc *hap.Accessory, refreshStatus bool) error {
	type slot struct {
		srv  *hap.Service
		char *hap.Character
	}
	var slots []slot
	for _, srv := range acc.Services {
		for _, char := range srv.Characters {
			if char.Type == TypeStreamingStatus {
				slots = append(slots, slot{srv: srv, char: char})
			}
		}
	}
	if len(slots) == 0 {
		return errors.New("hap: no free streams")
	}

	if refreshStatus {
		aid := acc.AID
		if aid == 0 {
			aid = hap.DeviceAID
		}
		ids := make([]string, len(slots))
		for i, sl := range slots {
			ids[i] = fmt.Sprintf("%d.%d", aid, sl.char.IID)
		}
		chars, err := s.client.GetCharacters(strings.Join(ids, ","))
		if err != nil {
			return err
		}
		byIID := make(map[uint64]any, len(chars))
		for _, ch := range chars {
			byIID[ch.IID] = ch.Value
		}
		for _, sl := range slots {
			if val, ok := byIID[sl.char.IID]; ok {
				sl.char.Value = val
			} else {
				sl.char.Value = nil
			}
		}
	}

	for _, sl := range slots {
		var status StreamingStatus
		if err := sl.char.ReadTLV8(&status); err != nil {
			return err
		}

		if status.Status == StreamingStatusAvailable {
			s.service = sl.srv
			return nil
		}
	}

	return errors.New("hap: no free streams")
}

func (s *Stream) ExchangeEndpoints(videoSession, audioSession *srtp.Session) error {
	req := SetupEndpointsRequest{
		SessionID: s.id,
		Address: Address{
			IPVersion:    0,
			IPAddr:       videoSession.Local.Addr,
			VideoRTPPort: videoSession.Local.Port,
			AudioRTPPort: audioSession.Local.Port,
		},
		VideoCrypto: SRTPCryptoSuite{
			MasterKey:  string(videoSession.Local.MasterKey),
			MasterSalt: string(videoSession.Local.MasterSalt),
		},
		AudioCrypto: SRTPCryptoSuite{
			MasterKey:  string(audioSession.Local.MasterKey),
			MasterSalt: string(audioSession.Local.MasterSalt),
		},
	}

	char := s.service.GetCharacter(TypeSetupEndpoints)
	if err := char.Write(&req); err != nil {
		return err
	}
	if err := s.client.PutCharacters(char); err != nil {
		return err
	}

	var res SetupEndpointsResponse
	if err := s.client.GetCharacter(char); err != nil {
		return err
	}
	if err := char.ReadTLV8(&res); err != nil {
		return err
	}

	videoSession.Remote = &srtp.Endpoint{
		Addr:       res.Address.IPAddr,
		Port:       res.Address.VideoRTPPort,
		MasterKey:  []byte(res.VideoCrypto.MasterKey),
		MasterSalt: []byte(res.VideoCrypto.MasterSalt),
		SSRC:       res.VideoSSRC,
	}

	audioSession.Remote = &srtp.Endpoint{
		Addr:       res.Address.IPAddr,
		Port:       res.Address.AudioRTPPort,
		MasterKey:  []byte(res.AudioCrypto.MasterKey),
		MasterSalt: []byte(res.AudioCrypto.MasterSalt),
		SSRC:       res.AudioSSRC,
	}

	return nil
}

func (s *Stream) SetStreamConfig(config *SelectedStreamConfiguration) error {
	char := s.service.GetCharacter(TypeSelectedStreamConfiguration)
	if err := char.Write(config); err != nil {
		return err
	}
	return s.client.PutCharacters(char)
}

func (s *Stream) Close() error {
	config := &SelectedStreamConfiguration{
		Control: SessionControl{
			SessionID: s.id,
			Command:   SessionCommandEnd,
		},
	}

	char := s.service.GetCharacter(TypeSelectedStreamConfiguration)
	if err := char.Write(config); err != nil {
		return err
	}
	return s.client.PutCharacters(char)
}
