package homekit

import (
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/hap"
)

const hapPoolMaxIdle = 2 * time.Minute

type pooledHAP struct {
	client   *hap.Client
	lastUsed time.Time
}

var (
	hapPoolMu sync.Mutex
	hapPool   = map[string]pooledHAP{}
)

// takePooledHAP pops an idle, verified HAP client for key if one is available
// and within hapPoolMaxIdle. Expired clients are closed and discarded.
func takePooledHAP(key string) *hap.Client {
	if key == "" {
		return nil
	}
	hapPoolMu.Lock()
	entry, ok := hapPool[key]
	if ok {
		delete(hapPool, key)
	}
	hapPoolMu.Unlock()

	if !ok || entry.client == nil {
		return nil
	}
	if time.Since(entry.lastUsed) > hapPoolMaxIdle {
		_ = entry.client.Close()
		return nil
	}
	return entry.client
}

// putPooledHAP returns a healthy, cleanly-framed HAP client to the idle pool
// for reuse by the next session. Any previously pooled client for the same key
// is closed.
func putPooledHAP(key string, client *hap.Client) {
	if key == "" || client == nil || client.Conn == nil {
		if client != nil {
			_ = client.Close()
		}
		return
	}
	_ = client.Conn.SetDeadline(time.Time{})

	hapPoolMu.Lock()
	prev, ok := hapPool[key]
	hapPool[key] = pooledHAP{client: client, lastUsed: time.Now()}
	hapPoolMu.Unlock()

	if ok && prev.client != nil && prev.client != client {
		_ = prev.client.Close()
	}
}

func resetHAPPool() {
	hapPoolMu.Lock()
	old := hapPool
	hapPool = map[string]pooledHAP{}
	hapPoolMu.Unlock()

	for _, entry := range old {
		if entry.client != nil {
			_ = entry.client.Close()
		}
	}
}
