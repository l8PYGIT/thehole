package main

import (
	"context"
	"crypto/ecdh"
	"encoding/json"
	"io"
	"net"
	"os"
	"time"

	"github.com/xtls/reality"
	"golang.org/x/sys/unix"
)

type settings struct {
	Dest   string
	Names  []string
	Key    []byte
	IDs    [][8]byte
	Window int
}

func configure(control *net.UnixConn) (*reality.Config, error) {
	var s settings
	if err := json.NewDecoder(io.LimitReader(control, 65536)).Decode(&s); err != nil {
		return nil, err
	}
	key, err := ecdh.X25519().NewPrivateKey(s.Key)
	clear(s.Key)
	if err != nil {
		return nil, err
	}
	if s.Window <= 0 || s.Window > 120 || len(s.Names) == 0 || len(s.IDs) == 0 {
		return nil, os.ErrInvalid
	}
	if _, err = net.ResolveTCPAddr("tcp", s.Dest); err != nil {
		return nil, err
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	cfg := &reality.Config{
		DialContext: dialer.DialContext, Type: "tcp", Dest: s.Dest,
		ServerNames: make(map[string]bool), ShortIds: make(map[[8]byte]bool),
		PrivateKey: key, MaxTimeDiff: time.Duration(s.Window) * time.Second,
		SessionTicketsDisabled: true, MinVersion: reality.VersionTLS13,
	}
	for _, name := range s.Names {
		if name == "" {
			return nil, os.ErrInvalid
		}
		cfg.ServerNames[name] = true
	}
	for _, id := range s.IDs {
		cfg.ShortIds[id] = true
	}
	return cfg, nil
}

func socket(fd int) (net.Conn, error) {
	f := os.NewFile(uintptr(fd), "session")
	if f == nil {
		return nil, os.ErrInvalid
	}
	defer f.Close()
	return net.FileConn(f)
}

func serve(cfg *reality.Config, wire, local net.Conn) {
	defer wire.Close()
	defer local.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { wire.Close() })
	secure, err := reality.Server(ctx, wire, cfg)
	if !stop() || err != nil || secure == nil {
		return
	}
	defer secure.Close()
	if _, err = local.Write([]byte{1}); err != nil {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, e := io.Copy(secure, local)
		if e != nil {
			wire.Close()
			return
		}
		secure.CloseWrite()
		wire.SetReadDeadline(time.Now().Add(30 * time.Second))
	}()
	_, _ = io.Copy(local, secure)
	local.Close()
	wire.Close()
	<-done
}

func run() error {
	raw, err := net.FileConn(os.Stdin)
	if err != nil {
		return err
	}
	os.Stdin.Close()
	defer raw.Close()
	control, ok := raw.(*net.UnixConn)
	if !ok {
		return os.ErrInvalid
	}
	cfg, err := configure(control)
	if err != nil {
		return err
	}
	reality.DetectPostHandshakeRecordsLens(cfg)
	if _, err = control.Write([]byte{1}); err != nil {
		return err
	}
	data := make([]byte, 1)
	oob := make([]byte, unix.CmsgSpace(8))
	for {
		n, m, flags, _, e := control.ReadMsgUnix(data, oob)
		if e != nil {
			return e
		}
		if n != 1 || data[0] != 1 || flags&unix.MSG_CTRUNC != 0 {
			return os.ErrInvalid
		}
		msgs, e := unix.ParseSocketControlMessage(oob[:m])
		if e != nil || len(msgs) != 1 {
			return os.ErrInvalid
		}
		fds, e := unix.ParseUnixRights(&msgs[0])
		if e != nil || len(fds) != 2 {
			return os.ErrInvalid
		}
		wire, err1 := socket(fds[0])
		local, err2 := socket(fds[1])
		if err1 != nil || err2 != nil {
			if wire != nil {
				wire.Close()
			}
			if local != nil {
				local.Close()
			}
			continue
		}
		go serve(cfg, wire, local)
	}
}

func main() {
	if err := run(); err != nil && err != io.EOF {
		os.Exit(1)
	}
}
