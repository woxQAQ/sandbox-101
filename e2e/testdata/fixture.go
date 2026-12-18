package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

func main() {
	if len(os.Args) != 2 {
		os.Exit(2)
	}
	var err error
	switch mode := os.Args[1]; mode {
	case "echo":
		err = echo()
	case "deny", "subdomain", "reflect", "live", "full":
		err = probe(mode)
	default:
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func echo() error {
	ln, err := net.Listen("tcp4", "127.0.0.1:8181")
	if err != nil {
		return err
	}
	defer ln.Close()
	fmt.Println("READY")
	conn, err := ln.Accept()
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := io.Copy(conn, conn); err != nil {
		return err
	}
	// The client resizes the PTY before connecting. Report its actual size
	// after EOF to check both resize propagation and TCP half-close.
	size := exec.Command("/usr/bin/stty", "size")
	size.Stdin = os.Stdin
	size.Stdout = conn
	return size.Run()
}

func probe(mode string) error {
	host := "upstream.test"
	if mode == "subdomain" {
		host = "child." + host
	}
	req, err := http.NewRequest(http.MethodPost, "https://"+host+"/"+mode+"?token=TOKEN_SLOT", strings.NewReader("body=TOKEN_SLOT"))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "guest-value")
	var connect int
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		OnProxyConnectResponse: func(_ context.Context, _ *url.URL, _ *http.Request, res *http.Response) error {
			connect = res.StatusCode
			return nil
		},
	}
	client := http.Client{Transport: transport, Timeout: 30 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		if (mode == "deny" || mode == "subdomain") && connect == http.StatusForbidden {
			fmt.Println("DENIED")
			return nil
		}
		closed := errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET)
		if mode == "live" && connect == http.StatusOK && closed {
			fmt.Println("CLOSED")
			return nil
		}
		return err
	}
	defer res.Body.Close()
	if mode == "full" && connect == http.StatusOK && res.StatusCode == http.StatusForbidden {
		fmt.Println("BLOCKED")
		return nil
	}
	if mode != "reflect" || res.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected HTTP status %d", res.StatusCode)
	}
	if err := res.Header.Write(os.Stdout); err != nil {
		return err
	}
	_, err = io.Copy(os.Stdout, res.Body)
	return err
}
