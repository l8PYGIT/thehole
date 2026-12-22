package main

import (
	"encoding/json"
	"net"
	"path/filepath"
	"testing"
)

func TestSettings(t *testing.T) {
	addr := &net.UnixAddr{Name: filepath.Join(t.TempDir(), "control"), Net: "unix"}
	listener, err := net.ListenUnix("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	sender, err := net.DialUnix("unix", nil, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	reader, err := listener.AcceptUnix()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	s := settings{Dest: "127.0.0.1:18443", Names: []string{"localhost"}, IDs: [][8]byte{{1}}, Key: make([]byte, 32), Window: 60}
	s.Key[0] = 42
	encode := func() {
		t.Helper()
		if err := json.NewEncoder(sender).Encode(s); err != nil {
			t.Fatal(err)
		}
	}
	encode()
	cfg, err := configure(reader)
	if err != nil || !cfg.ServerNames["localhost"] || !cfg.ShortIds[[8]byte{1}] {
		t.Fatal("valid settings rejected")
	}
	s.IDs = nil
	encode()
	if _, err := configure(reader); err == nil {
		t.Fatal("missing short IDs accepted")
	}
}
