package homekit

import (
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/hap"
)

const hapPoolMaxIdle = 15 * time.Minute

type pooledHAP struct {
	client   *hap.Client
	acc      *hap.Accessory
	lastUsed time.Time
}

var (
	hapPoolMu sync.Mutex
	hapPool   = map[string]pooledHAP{}
)

// takePooledHAP pops an idle, verified HAP client (and its cached accessory
// tree, if available) for key when within hapPoolMaxIdle. Expired clients are
// closed and discarded.
func takePooledHAP(key string) (*hap.Client, *hap.Accessory) {
	if key == "" {
		return nil, nil
	}
	hapPoolMu.Lock()
	entry, ok := hapPool[key]
	if ok {
		delete(hapPool, key)
	}
	hapPoolMu.Unlock()

	if !ok || entry.client == nil {
		return nil, nil
	}
	if time.Since(entry.lastUsed) > hapPoolMaxIdle || !connAlive(entry.client.Conn) {
		_ = entry.client.Close()
		return nil, nil
	}
	return entry.client, entry.acc
}

// putPooledHAP returns a healthy, cleanly-framed HAP client and its accessory
// tree to the idle pool for reuse by the next session. Any previously pooled
// client for the same key is closed.
func putPooledHAP(key string, client *hap.Client, acc *hap.Accessory) {
	if key == "" || client == nil || client.Conn == nil {
		if client != nil {
			_ = client.Close()
		}
		return
	}
	_ = client.Conn.SetDeadline(time.Time{})

	hapPoolMu.Lock()
	prev, ok := hapPool[key]
	hapPool[key] = pooledHAP{client: client, acc: acc, lastUsed: time.Now()}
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
