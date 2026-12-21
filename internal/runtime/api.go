package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// A single connection per operation avoids retries of non-idempotent PUTs,
// proxy settings, redirects and pooling across instance lifetimes.
type vmmAPI struct {
	receipt InstanceReceipt
}

func (a vmmAPI) dial(ctx context.Context) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", a.receipt.Endpoints.APISocketPath)
	if err != nil {
		return nil, err
	}
	raw, err := conn.(*net.UnixConn).SyscallConn()
	var peer *unix.Ucred
	if err == nil {
		err = raw.Control(func(fd uintptr) {
			peer, _ = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		})
	}
	if err != nil || peer == nil || int(peer.Pid) != a.receipt.PID {
		_ = conn.Close()
		return nil, errors.New("VMM socket owner mismatch")
	}
	return conn, nil
}

func closeOnCancel(ctx context.Context, c io.Closer) func() {
	stop := context.AfterFunc(ctx, func() {
		_ = c.Close()
	})
	return func() {
		stop()
		_ = c.Close()
	}
}

func (a vmmAPI) call(ctx context.Context, method string, input, output any) error {
	var body bytes.Buffer
	if input != nil {
		if err := json.NewEncoder(&body).Encode(input); err != nil {
			return err
		}
	}
	verb := http.MethodPut
	if output != nil {
		verb = http.MethodGet
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, verb, "http://localhost/api/v1/"+method, &body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Close = true
	conn, err := a.dial(ctx)
	if err != nil {
		return err
	}
	defer closeOnCancel(ctx, conn)()
	if err := req.Write(conn); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("VMM HTTP request failed")
	}
	const maxReply = 2 << 20
	resp, err := http.ReadResponse(bufio.NewReader(io.LimitReader(conn, maxReply+1)), req)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return errors.New("invalid VMM HTTP response")
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("VMM %s: HTTP %d", method, resp.StatusCode)
	}
	if output == nil {
		return nil
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil || len(data) > maxReply || json.Unmarshal(data, output) != nil {
		return errors.New("invalid VMM response body")
	}
	return nil
}

func (a vmmAPI) state(ctx context.Context) (VMState, error) {
	var info struct {
		State  string
		Config *struct {
			Net []json.RawMessage
		}
	}
	if err := a.call(ctx, "vm.info", nil, &info); err != nil {
		return "", err
	}
	if info.Config == nil || len(info.Config.Net) != 0 {
		return "", errors.New("missing VM configuration or unexpected network devices")
	}
	switch info.State {
	case "Running":
		return VMStateRunning, nil
	case "Paused":
		return VMStatePaused, nil
	}
	return "", errors.New("unexpected VMM state")
}

func (m *CloudHypervisorManager) PauseVM(ctx context.Context, r InstanceReceipt) error {
	if err := m.verifyProcess(r); err != nil {
		return err
	}
	return (vmmAPI{r}).call(ctx, "vm.pause", nil, nil)
}

func (m *CloudHypervisorManager) ResumeVM(ctx context.Context, r InstanceReceipt) error {
	if err := m.verifyProcess(r); err != nil {
		return err
	}
	return (vmmAPI{r}).call(ctx, "vm.resume", nil, nil)
}

func (m *CloudHypervisorManager) verifyIdentity(r InstanceReceipt) error {
	if err := r.Validate(); err != nil {
		return err
	}
	t := m.target(r.InstanceID)
	if r.RunDir != t.RunDir || r.CgroupPath != t.CgroupPath || r.NetNSPath != t.NetNSPath {
		return errors.New("non-canonical VMM receipt paths")
	}
	boot, err := readBootID()
	if err != nil || r.BootID != boot {
		return errors.New("host boot mismatch")
	}
	if err := verifyCgroup(r.CgroupPath, r.PID); err != nil {
		return err
	}
	start, err := processStart(r.PID)
	if err != nil || start != r.StartTime {
		return errors.New("VMM process identity mismatch")
	}
	return nil
}

func (m *CloudHypervisorManager) verifyProcess(r InstanceReceipt) error {
	if err := m.verifyIdentity(r); err != nil {
		return err
	}
	pinned, err := os.Lstat(r.NetNSPath)
	if err != nil {
		return err
	}
	current, err := os.Stat(fmt.Sprintf("/proc/%d/ns/net", r.PID))
	if err != nil || !os.SameFile(current, pinned) {
		return errors.New("VMM network namespace mismatch")
	}
	host, err := os.Stat("/proc/self/ns/net")
	if err != nil || os.SameFile(host, pinned) {
		return errors.New("expected isolated network namespace")
	}
	return nil
}

func (m *CloudHypervisorManager) VerifyAndAdopt(ctx context.Context, r InstanceReceipt) (AdoptResult, error) {
	if err := m.verifyProcess(r); err != nil {
		return AdoptResult{}, err
	}
	state, err := m.verifyVMM(ctx, r)
	if err != nil {
		return AdoptResult{}, err
	}
	if err := m.verifyProcess(r); err != nil {
		return AdoptResult{}, err
	}
	return AdoptResult{
		State:   state,
		Receipt: r,
	}, nil
}

// Paused vCPUs cannot answer a guest probe until core has rebound egress.
func (m *CloudHypervisorManager) verifyVMM(ctx context.Context, r InstanceReceipt) (VMState, error) {
	state, err := (vmmAPI{r}).state(ctx)
	if err != nil {
		return "", err
	}
	if state == VMStateRunning {
		if _, err := m.PingControl(ctx, r); err != nil {
			return "", err
		}
	}
	return state, nil
}
