//go:build linux

package ch

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/haven/internal/unixsock"
)

var errCHNotFound = errors.New("CH endpoint not found")

// chClient speaks the pinned Cloud Hypervisor HTTP-over-Unix API with optional
// SCM_RIGHTS file-descriptor passing.
type chClient struct {
	SocketPath string
	Timeout    time.Duration
}

// vmConfig is the strongly typed payload for PUT /api/v1/vm.create.
type vmConfig struct {
	CPUs    cpusConfig    `json:"cpus"`
	Memory  memoryConfig  `json:"memory"`
	Payload payloadConfig `json:"payload"`
	Disks   []diskConfig  `json:"disks"`
	Vsock   vsockConfig   `json:"vsock"`
	Rng     rngConfig     `json:"rng"`
	Console consoleConfig `json:"console"`
	Serial  consoleConfig `json:"serial"`
}

// cpusConfig configures boot and maximum vCPU counts.
type cpusConfig struct {
	BootVCPUs int `json:"boot_vcpus"`
	MaxVCPUs  int `json:"max_vcpus"`
}

// memoryConfig configures static private guest RAM.
type memoryConfig struct {
	Size      int64 `json:"size"`
	Shared    bool  `json:"shared"`
	Hugepages bool  `json:"hugepages"`
	Mergeable bool  `json:"mergeable"`
}

// payloadConfig selects kernel, initramfs, and guest boot command line.
type payloadConfig struct {
	Kernel    string `json:"kernel"`
	Initramfs string `json:"initramfs"`
	Cmdline   string `json:"cmdline"`
}

// tokenBucket configures a Cloud Hypervisor virtio rate-limiter bucket.
type tokenBucket struct {
	Size       int64 `json:"size"`
	RefillTime int64 `json:"refill_time"`
}

// rateLimiterConfig caps virtio-blk bandwidth and IOPS.
type rateLimiterConfig struct {
	Bandwidth *tokenBucket `json:"bandwidth,omitempty"`
	Ops       *tokenBucket `json:"ops,omitempty"`
}

// diskConfig describes one virtio-blk attachment in vm.create and snapshot config.json.
type diskConfig struct {
	ID          string             `json:"id"`
	Path        string             `json:"path"`
	ReadOnly    bool               `json:"readonly"`
	Serial      string             `json:"serial"`
	ImageType   string             `json:"image_type"`
	NumQueues   int                `json:"num_queues"`
	RateLimiter *rateLimiterConfig `json:"rate_limiter_config,omitempty"`
}

// vsockConfig binds the guest AF_VSOCK Unix multiplexer socket.
type vsockConfig struct {
	ID     string `json:"id"`
	CID    int    `json:"cid"`
	Socket string `json:"socket"`
}

// rngConfig configures the virtio-rng entropy source.
type rngConfig struct {
	Src string `json:"src"`
}

// consoleConfig sets the virtio-console or serial output mode ("Null", "Off", "Tty").
type consoleConfig struct {
	Mode string `json:"mode"`
}

// netConfig is the strongly typed payload for PUT /api/v1/vm.add-net.
type netConfig struct {
	ID          string `json:"id"`
	MAC         string `json:"mac"`
	NumQueues   int    `json:"num_queues"`
	QueueSize   int    `json:"queue_size"`
	OffloadTSO  bool   `json:"offload_tso"`
	OffloadUFO  bool   `json:"offload_ufo"`
	OffloadCSUM bool   `json:"offload_csum"`
}

// restoreNetFDs binds a pre-opened TAP descriptor to a restored virtio-net device.
type restoreNetFDs struct {
	ID     string `json:"id"`
	NumFDs int    `json:"num_fds"`
	FDs    []int  `json:"fds"`
}

// restoreConfig is the strongly typed payload for PUT /api/v1/vm.restore.
type restoreConfig struct {
	SourceURL         string          `json:"source_url"`
	Prefault          bool            `json:"prefault"`
	MemoryRestoreMode string          `json:"memory_restore_mode"`
	Resume            bool            `json:"resume"`
	NetFDs            []restoreNetFDs `json:"net_fds,omitempty"`
}

// snapshotConfig is the strongly typed payload for PUT /api/v1/vm.snapshot.
type snapshotConfig struct {
	DestinationURL string `json:"destination_url"`
}

// vmNetInfo is the subset of vm.info config.net checked for TAP attachment idempotency.
type vmNetInfo struct {
	ID  string `json:"id"`
	Tap string `json:"tap"`
	FDs []int  `json:"fds"`
}

// vmInfoConfig captures the config block returned by GET /api/v1/vm.info.
type vmInfoConfig struct {
	Net []vmNetInfo `json:"net"`
}

// vmInfo is the typed response from GET /api/v1/vm.info.
type vmInfo struct {
	State  string       `json:"state"`
	Config vmInfoConfig `json:"config"`
}

func (c chClient) ping(ctx context.Context) error {
	_, err := c.do(ctx, http.MethodGet, "vmm.ping", nil, nil)
	return err
}

func (c chClient) vmInfo(ctx context.Context) (vmInfo, error) {
	data, err := c.do(ctx, http.MethodGet, "vm.info", nil, nil)
	if err != nil {
		return vmInfo{}, err
	}
	var info vmInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return vmInfo{}, fmt.Errorf("decode CH vm.info: %w", err)
	}
	return info, nil
}

func (c chClient) vmCreate(ctx context.Context, cfg vmConfig) error {
	_, err := c.do(ctx, http.MethodPut, "vm.create", cfg, nil)
	return err
}

func (c chClient) vmAddNet(ctx context.Context, cfg netConfig, fds ...int) error {
	_, err := c.do(ctx, http.MethodPut, "vm.add-net", cfg, fds)
	return err
}

func (c chClient) vmBoot(ctx context.Context) error {
	_, err := c.do(ctx, http.MethodPut, "vm.boot", nil, nil)
	return err
}

func (c chClient) vmPause(ctx context.Context) error {
	_, err := c.do(ctx, http.MethodPut, "vm.pause", nil, nil)
	return err
}

func (c chClient) vmResume(ctx context.Context) error {
	_, err := c.do(ctx, http.MethodPut, "vm.resume", nil, nil)
	return err
}

func (c chClient) vmSnapshot(ctx context.Context, cfg snapshotConfig) error {
	_, err := c.do(ctx, http.MethodPut, "vm.snapshot", cfg, nil)
	return err
}

func (c chClient) vmRestore(ctx context.Context, cfg restoreConfig, fds ...int) error {
	_, err := c.do(ctx, http.MethodPut, "vm.restore", cfg, fds)
	return err
}

func (c chClient) vmShutdown(ctx context.Context) error {
	_, err := c.do(ctx, http.MethodPut, "vm.shutdown", nil, nil)
	return err
}

func (c chClient) do(ctx context.Context, method, endpoint string, payload any, fds []int) ([]byte, error) {
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := unixsock.Dial(ctx, c.SocketPath)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = conn.Close()
	}()
	deadline, _ := ctx.Deadline()
	_ = conn.SetDeadline(deadline)

	var body []byte
	if payload != nil {
		body, err = json.Marshal(payload)
		if err != nil {
			return nil, err
		}
	}
	header := fmt.Sprintf(
		"%s /api/v1/%s HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\n\r\n",
		method,
		endpoint,
		len(body),
	)
	if len(fds) > 0 {
		unixConn, ok := conn.(*net.UnixConn)
		if !ok {
			return nil, errors.New("SCM_RIGHTS requires unix domain socket")
		}
		n, _, x := unixConn.WriteMsgUnix([]byte(header), unix.UnixRights(fds...), nil)
		if x != nil {
			return nil, x
		}
		if n < len(header) {
			if _, err = io.WriteString(conn, header[n:]); err != nil {
				return nil, err
			}
		}
	} else if _, err = io.WriteString(conn, header); err != nil {
		return nil, err
	}
	if len(body) > 0 {
		if _, err = conn.Write(body); err != nil {
			return nil, err
		}
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	out, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		if resp.StatusCode == http.StatusNotFound {
			return nil, fmt.Errorf("%w: CH %s HTTP %d: %.4096s", errCHNotFound, endpoint, resp.StatusCode, out)
		}
		return nil, fmt.Errorf("CH %s HTTP %d: %.4096s", endpoint, resp.StatusCode, out)
	}
	return out, nil
}
