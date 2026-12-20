//go:build !linux

package hap

import "net"

func setTCPQuickAck(net.Conn) {}
