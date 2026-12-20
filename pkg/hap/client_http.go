package hap

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net/http"
)

const (
	MimeTLV8 = "application/pairing+tlv8"
	MimeJSON = "application/hap+json"

	PathPairSetup       = "/pair-setup"
	PathPairVerify      = "/pair-verify"
	PathPairings        = "/pairings"
	PathAccessories     = "/accessories"
	PathCharacteristics = "/characteristics"
	PathResource        = "/resource"
)

func (c *Client) Do(req *http.Request) (*http.Response, error) {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()

	// Buffer the full HTTP request so encrypted HAP connections emit a single
	// ChaCha20-Poly1305 frame and single TCP flush instead of one per header line.
	var buf bytes.Buffer
	if err := req.Write(&buf); err != nil {
		return nil, err
	}
	if _, err := c.Conn.Write(buf.Bytes()); err != nil {
		return nil, err
	}
	if c.res != nil {
		return <-c.res, c.err
	}
	if c.reader == nil {
		c.reader = bufio.NewReader(c.Conn)
	}
	setTCPQuickAck(c.Conn)
	res, err := http.ReadResponse(c.reader, req)
	if err != nil {
		return nil, err
	}
	// Drain the full response body while holding reqMu so concurrent callers
	// never race on c.reader or leave unread bytes on a pooled HAP socket.
	body, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		return nil, err
	}
	res.Body = io.NopCloser(bytes.NewReader(body))
	res.ContentLength = int64(len(body))
	return res, nil
}

func (c *Client) Request(method, path, contentType string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequest(method, "http://"+c.DeviceAddress+path, body)
	if err != nil {
		return nil, err
	}

	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}

	res, err := c.Do(req)
	if err == nil && res.StatusCode >= http.StatusBadRequest {
		err = errors.New("hap: wrong http status: " + res.Status)
	}

	return res, err
}

func (c *Client) Get(path string) (*http.Response, error) {
	return c.Request("GET", path, "", nil)
}

func (c *Client) Post(path, contentType string, body io.Reader) (*http.Response, error) {
	return c.Request("POST", path, contentType, body)
}

func (c *Client) Put(path, contentType string, body io.Reader) (*http.Response, error) {
	return c.Request("PUT", path, contentType, body)
}

const ProtoEvent = "EVENT/1.0"

func ReadResponse(r *bufio.Reader, req *http.Request) (*http.Response, error) {
	b, err := r.Peek(9)
	if err != nil {
		return nil, err
	}

	if string(b) != ProtoEvent {
		return http.ReadResponse(r, req)
	}

	copy(b, "HTTP/1.1 ")

	res, err := http.ReadResponse(r, req)
	if err != nil {
		return nil, err
	}

	res.Proto = ProtoEvent

	return res, nil
}

func WriteEvent(w io.Writer, res *http.Response) error {
	// Buffer the full EVENT/1.0 message so encrypted HAP connections emit a
	// single ChaCha20-Poly1305 frame and single TCP flush instead of splitting
	// headers and body across multiple writes.
	buf := bytes.NewBuffer([]byte{0})
	if err := res.Write(buf); err != nil {
		return err
	}
	b := buf.Bytes()
	if len(b) >= len(ProtoEvent) {
		copy(b[:len(ProtoEvent)], ProtoEvent)
	}
	_, err := w.Write(b)
	return err
}
