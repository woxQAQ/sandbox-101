package egress

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/woxQAQ/silo/protocol"
	"github.com/woxQAQ/silo/types"
)

func TestHTTPProxyDoesNotForwardProxyCredentialsOrPipeline(t *testing.T) {
	f := flowNew(t)
	f.flowBind(types.EgressSpec{
		AllowedHosts: []string{flowHost},
	})
	client := f.flowClient(protocol.EgressHTTPVsockPort)
	authority := fmt.Sprintf("%s:%d", flowHost, f.port)
	_, err := fmt.Fprintf(client, "POST http://%s/resource?q=1 HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: private\r\nContent-Length: 3\r\n\r\nabcGET http://denied.example/ HTTP/1.1\r\nHost: denied.example\r\n\r\n", authority, authority)
	flowCheck(t, err)
	flowCheck(t, f.upstream.SetDeadline(time.Now().Add(flowTimeout)))
	peer, err := f.upstream.Accept()
	flowCheck(t, err)
	defer peer.Close()
	flowCheck(t, peer.SetDeadline(time.Now().Add(flowTimeout)))
	reader := bufio.NewReader(peer)
	req, err := http.ReadRequest(reader)
	flowCheck(t, err)
	body, err := io.ReadAll(req.Body)
	flowCheck(t, err)
	if req.RequestURI != "/resource?q=1" || req.Host != authority || string(body) != "abc" || req.Header.Get("Proxy-Authorization") != "" {
		t.Fatal("proxy leaked hop credentials or altered the request")
	}
	_, err = io.WriteString(peer, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	flowCheck(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(client), req)
	flowCheck(t, err)
	body, err = io.ReadAll(resp.Body)
	flowCheck(t, err)
	if string(body) != "ok" {
		t.Fatal("missing upstream response")
	}
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("unexpected second upstream request or timeout: %v", err)
	}
}

func TestBindRollbackAndCredentialRetirement(t *testing.T) {
	f := flowNew(t)
	spec := types.EgressSpec{
		AllowedHosts: []string{flowHost},
		SealedBlob:   flowSeal(t, f.key, flowNS, "temporary-value"),
	}
	f.flowBind(spec)
	current := f.flowConnected(flowHost)
	// A conflicting second socket must leave the existing binding intact and
	// roll back the new first socket without removing the conflicting file.
	base := f.socket + "-new"
	flowCheck(t, os.WriteFile(base+"_2050", []byte("keep"), 0o600))
	_, err := f.svc.BindEgress(t.Context(), protocol.BindEgressRequest{
		Namespace:  flowNS,
		SandboxID:  "sandbox",
		InstanceID: "instance",
		Endpoint: protocol.EgressVsockEndpoint{
			SocketPath: base,
			HTTPPort:   2049,
			SOCKS5Port: 2050,
		},
	})
	if err == nil {
		t.Fatal("accepted a partial binding")
	}
	if _, err := os.Stat(base + "_2049"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial listener survived: %v", err)
	}
	data, err := os.ReadFile(base + "_2050")
	flowCheck(t, err)
	if string(data) != "keep" {
		t.Fatal("unrelated file was modified")
	}
	// Retain an alias to check the actual backing bytes after both lifecycle paths.
	old := f.svc.bindings["instance"].policy[flowHost][0].value
	f.flowBind(spec)
	for _, b := range old {
		if b != 0 {
			t.Fatal("old credential survived replacement")
		}
	}
	active := f.svc.bindings["instance"].policy[flowHost][0].value
	f.flowRevoke(1)
	flowClosed(t, current)
	for _, b := range active {
		if b != 0 {
			t.Fatal("credential survived revocation")
		}
	}
}
