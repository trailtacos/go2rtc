package homekit

import "testing"

func TestNilClientStop(t *testing.T) {
	var c *Client
	if err := c.Stop(); err != nil {
		t.Fatalf("nil Client.Stop() returned error: %v", err)
	}
}
