package camera

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/tlv8"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
)

func TestExchangeEndpointsWriteResponse(t *testing.T) {
	wantResp := SetupEndpointsResponse{
		SessionID: "0123456789abcdef",
		Status:    0,
		Address: Address{
			IPVersion:    0,
			IPAddr:       "10.0.100.112",
			VideoRTPPort: 50000,
			AudioRTPPort: 50002,
		},
		VideoCrypto: SRTPCryptoSuite{
			MasterKey:  "0123456789abcdef",
			MasterSalt: "0123456789abcd",
		},
		AudioCrypto: SRTPCryptoSuite{
			MasterKey:  "fedcba9876543210",
			MasterSalt: "dcba9876543210",
		},
		VideoSSRC: 111111,
		AudioSSRC: 222222,
	}
	respB64, err := tlv8.MarshalBase64(wantResp)
	if err != nil {
		t.Fatal(err)
	}

	runCase := func(t *testing.T, perms []string, wantReqs int) {
		t.Helper()
		clientConn, serverConn := net.Pipe()
		defer serverConn.Close()

		reqCountCh := make(chan int, 1)
		go func() {
			r := bufio.NewReader(serverConn)
			count := 0
			for {
				req, err := http.ReadRequest(r)
				if err != nil {
					break
				}
				count++
				body, _ := io.ReadAll(req.Body)

				switch req.Method {
				case http.MethodPut:
					var payload hap.JSONCharacters
					_ = json.Unmarshal(body, &payload)
					if len(payload.Value) == 1 && payload.Value[0].Response {
						respJSON := fmt.Sprintf(`{"characteristics":[{"aid":1,"iid":%d,"status":0,"value":%q}]}`, payload.Value[0].IID, respB64)
						_, _ = fmt.Fprintf(serverConn, "HTTP/1.1 200 OK\r\nContent-Type: application/hap+json\r\nContent-Length: %d\r\n\r\n%s", len(respJSON), respJSON)
					} else {
						_, _ = io.WriteString(serverConn, "HTTP/1.1 204 No Content\r\n\r\n")
					}
				case http.MethodGet:
					respJSON := fmt.Sprintf(`{"characteristics":[{"aid":1,"iid":118,"value":%q}]}`, respB64)
					_, _ = fmt.Fprintf(serverConn, "HTTP/1.1 200 OK\r\nContent-Type: application/hap+json\r\nContent-Length: %d\r\n\r\n%s", len(respJSON), respJSON)
				}
			}
			reqCountCh <- count
		}()

		client := &hap.Client{
			DeviceAddress: "10.0.100.112:38677",
			Conn:          clientConn,
		}
		stream := &Stream{
			id:     "0123456789abcdef",
			client: client,
			service: &hap.Service{
				Characters: []*hap.Character{
					{
						IID:    118,
						Type:   TypeSetupEndpoints,
						Format: hap.FormatTLV8,
						Perms:  perms,
					},
				},
			},
		}

		videoSession := &srtp.Session{
			Local: &srtp.Endpoint{
				Addr:       "10.0.20.10",
				Port:       40000,
				MasterKey:  []byte("0123456789abcdef"),
				MasterSalt: []byte("0123456789abcd"),
			},
		}
		audioSession := &srtp.Session{
			Local: &srtp.Endpoint{
				Addr:       "10.0.20.10",
				Port:       40002,
				MasterKey:  []byte("fedcba9876543210"),
				MasterSalt: []byte("dcba9876543210"),
			},
		}

		if err := stream.ExchangeEndpoints(videoSession, audioSession); err != nil {
			t.Fatalf("ExchangeEndpoints: %v", err)
		}
		_ = clientConn.Close()

		gotReqs := <-reqCountCh
		if gotReqs != wantReqs {
			t.Fatalf("HTTP requests = %d, want %d", gotReqs, wantReqs)
		}
		if videoSession.Remote == nil || videoSession.Remote.Port != 50000 || videoSession.Remote.SSRC != 111111 {
			t.Fatalf("unexpected videoSession.Remote: %+v", videoSession.Remote)
		}
		if audioSession.Remote == nil || audioSession.Remote.Port != 50002 || audioSession.Remote.SSRC != 222222 {
			t.Fatalf("unexpected audioSession.Remote: %+v", audioSession.Remote)
		}
	}

	t.Run("uses single round-trip when wr advertised", func(t *testing.T) {
		runCase(t, []string{"pr", "pw", "wr"}, 1)
	})

	t.Run("falls back to PUT+GET without wr", func(t *testing.T) {
		runCase(t, []string{"pr", "pw"}, 2)
	})
}
