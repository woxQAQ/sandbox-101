package unixsock

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestPeerUIDReadsKernelCredentialsAndRejectsNonUnixConn(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "peer.sock")
	listener, err := ListenPrivate(path)
	if err != nil {
		t.Fatalf("ListenPrivate = %v", err)
	}
	defer func() {
		_ = listener.Close()
	}()

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr == nil {
			accepted <- conn
		}
	}()

	client, err := Dial(context.Background(), path)
	if err != nil {
		t.Fatalf("Dial = %v", err)
	}
	defer func() {
		_ = client.Close()
	}()

	server := <-accepted
	defer func() {
		_ = server.Close()
	}()

	uid, ok := PeerUID(server)
	if !ok || uid != uint32(os.Geteuid()) {
		t.Fatalf("PeerUID(unix) = (%d, %v), want (%d, true)", uid, ok, os.Geteuid())
	}

	left, right := net.Pipe()
	defer func() {
		_ = left.Close()
		_ = right.Close()
	}()
	if _, ok := PeerUID(left); ok {
		t.Fatal("PeerUID(net.Pipe) = true, want false")
	}
}

func TestSocketOwnerAndChownOwnedFailClosed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	sockPath := filepath.Join(dir, "portal.sock")
	listener, err := ListenPrivate(sockPath)
	if err != nil {
		t.Fatalf("ListenPrivate = %v", err)
	}
	defer func() {
		_ = listener.Close()
	}()

	owner, err := SocketOwner(sockPath)
	if err != nil {
		t.Fatalf("SocketOwner(socket) = %v", err)
	}
	if owner.UID != uint32(os.Geteuid()) || owner.GID != uint32(os.Getegid()) {
		t.Fatalf("SocketOwner = %+v, want %d:%d", owner, os.Geteuid(), os.Getegid())
	}

	regPath := filepath.Join(dir, "regular")
	if err := os.WriteFile(regPath, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := SocketOwner(regPath); !errors.Is(err, ErrNotSocket) {
		t.Fatalf("SocketOwner(regular) = %v, want ErrNotSocket", err)
	}

	linkPath := filepath.Join(dir, "link.sock")
	if err := os.Symlink(sockPath, linkPath); err != nil {
		t.Fatal(err)
	}
	if _, err := SocketOwner(linkPath); err == nil {
		t.Fatal("SocketOwner(symlink) succeeded, want O_NOFOLLOW failure")
	}

	info, err := os.Lstat(sockPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := ChownOwned(sockPath, info, 0o600, owner); err != nil {
		t.Fatalf("ChownOwned(valid) = %v", err)
	}
	if err := ChownOwned(sockPath, info, 0o644, owner); !errors.Is(err, ErrIdentityChanged) {
		t.Fatalf("ChownOwned(wrong mode) = %v, want ErrIdentityChanged", err)
	}
	regInfo, err := os.Lstat(regPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := ChownOwned(sockPath, regInfo, 0o600, owner); !errors.Is(err, ErrIdentityChanged) {
		t.Fatalf("ChownOwned(wrong inode) = %v, want ErrIdentityChanged", err)
	}
	if err := ChownOwned(linkPath, info, 0o600, owner); err == nil {
		t.Fatal("ChownOwned(symlink) succeeded, want O_NOFOLLOW failure")
	}
}
