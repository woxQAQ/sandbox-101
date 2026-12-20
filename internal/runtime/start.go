package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/types"
)

func (m *CloudHypervisorManager) StartInstance(ctx context.Context, req StartRequest) (*InstanceReceipt, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	return m.start(ctx, req, "")
}

func incompatible(err error) error {
	return types.NewError(types.ErrCodeIncompatible, "restore", "incompatible machine state", err)
}

func (m *CloudHypervisorManager) RestoreInstance(ctx context.Context, req RestoreRequest) (*InstanceReceipt, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	if err := m.validateRestore(req); err != nil {
		return nil, incompatible(err)
	}
	return m.start(ctx, req.startRequest(), req.RestoreDir)
}

func (m *CloudHypervisorManager) start(ctx context.Context, req StartRequest, restore string) (_ *InstanceReceipt, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fingerprint, err := m.CompatFingerprint()
	if err != nil {
		return nil, err
	}
	t, err := m.PlanInstance(req.InstanceID)
	if err != nil {
		return nil, err
	}
	r := InstanceReceipt{
		InstanceID:        req.InstanceID,
		RunDir:            t.RunDir,
		NetNSPath:         t.NetNSPath,
		CgroupPath:        t.CgroupPath,
		Endpoints:         instanceEndpoints(t.RunDir),
		CompatFingerprint: fingerprint,
	}
	if err := m.prepareRunRoot(); err != nil {
		return nil, err
	}
	if err := os.Mkdir(t.RunDir, 0o700); err != nil {
		return nil, err
	}
	leaf, err := m.createCgroup(t.CgroupPath, req.Shape)
	if err != nil {
		return nil, errors.Join(err, os.Remove(t.RunDir))
	}
	defer func() {
		_ = leaf.Close()
		if err != nil {
			err = errors.Join(err, m.DestroyInstance(context.WithoutCancel(ctx), t))
		}
	}()
	cfg := LauncherConfig{
		InstanceID:            t.InstanceID,
		NetNSPath:             t.NetNSPath,
		RunIODir:              filepath.Dir(r.Endpoints.APISocketPath),
		JailRootDir:           filepath.Join(t.RunDir, "jail"),
		CaptureDir:            filepath.Join(t.RunDir, "capture"),
		RestoreDir:            restore,
		Boot:                  req.Boot,
		CloudHypervisorBinary: m.cfg.CloudHypervisorBinary,
		VMMUID:                m.cfg.VMMUID,
		VMMGID:                m.cfg.VMMGID,
	}
	if err := cfg.prepare(); err != nil {
		return nil, err
	}
	if err := launch(ctx, cfg, leaf, &r); err != nil {
		return nil, err
	}
	if t.BootID != r.BootID {
		return nil, errors.New("inconsistent launcher boot ID")
	}
	if err := m.verifyProcess(r); err != nil {
		return nil, err
	}
	if restore != "" {
		err = restoreVM(ctx, vmmAPI{r}, restore)
	} else {
		err = m.boot(ctx, vmmAPI{r}, req)
	}
	if err != nil {
		return nil, err
	}
	if err := m.verifyProcess(r); err != nil {
		return nil, err
	}
	if err := m.allowEgress(t.RunDir, cfg.RunIODir); err != nil {
		return nil, err
	}
	return &r, nil
}

func (c LauncherConfig) prepare() error {
	if err := c.Validate(); err != nil {
		return err
	}
	if err := os.Mkdir(c.JailRootDir, 0o700); err != nil {
		return err
	}
	for _, dir := range []string{c.RunIODir, c.CaptureDir} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			return err
		}
		if err := os.Chown(dir, int(c.VMMUID), int(c.VMMGID)); err != nil {
			return err
		}
	}
	// Sealed storage files retain mode 0400 under root-only parent directories.
	// The unprivileged owner can reach them only through read-only jail mounts.
	for _, bind := range jailBinds(c) {
		if bind.flags&unix.MS_NODEV == 0 || bind.target == jailBinary || bind.target == "/run" || bind.target == "/capture" {
			continue
		}
		if err := c.grantAccess(bind); err != nil {
			return err
		}
	}
	return offlineNamespace(c.NetNSPath)
}

func (c LauncherConfig) grantAccess(b jailBind) error {
	f, st, err := openSnapshotFile(filepath.Dir(b.source), filepath.Base(b.source))
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()
	if b.flags&unix.MS_RDONLY != 0 {
		if st.Mode&0o222 != 0 {
			return errors.New("mutable boot or restore file")
		}
		if st.Mode&0o004 != 0 {
			return nil
		}
	} else if st.Mode&0o777 != 0o600 || st.Nlink != 1 {
		return errors.New("writable disk must be exclusive")
	}
	if st.Uid == c.VMMUID {
		return nil
	}
	if st.Uid != 0 {
		return errors.New("unexpected backing file owner")
	}
	return f.Chown(int(c.VMMUID), int(c.VMMGID))
}

func offlineNamespace(path string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// Exit while locked so the Go runtime retires the isolated OS thread.
	done := make(chan error)
	go func() {
		runtime.LockOSThread()
		if err := unix.Unshare(unix.CLONE_NEWNET); err != nil {
			done <- err
			return
		}
		done <- unix.Mount("/proc/thread-self/ns/net", path, "", unix.MS_BIND, "")
	}()
	return <-done
}

func launch(ctx context.Context, c LauncherConfig, leaf *os.File, r *InstanceReceipt) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	data, err := json.Marshal(c)
	if err != nil {
		return err
	}
	cmd := exec.Command("/proc/self/exe", VMMLauncherFlag)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  unix.CLONE_NEWNS | unix.CLONE_NEWPID | unix.CLONE_NEWIPC | unix.CLONE_NEWUTS,
		UseCgroupFD: true,
		CgroupFD:    int(leaf.Fd()),
	}
	cmd.Env = []string{}
	cmd.Stdin = bytes.NewReader(data)
	rd, wr, err := os.Pipe()
	if err != nil {
		return err
	}
	defer func() {
		_ = rd.Close()
	}()
	cmd.Stdout = wr
	err = cmd.Start()
	_ = wr.Close()
	if err != nil {
		return err
	}
	exited := make(chan error, 1)
	go func() {
		exited <- cmd.Wait()
	}()
	stop := context.AfterFunc(ctx, func() {
		_ = rd.Close()
	})
	defer stop()
	var receipt LauncherReceipt
	if err := json.NewDecoder(rd).Decode(&receipt); err != nil {
		return fmt.Errorf("read launcher identity: %w", err)
	}
	if receipt.PID != cmd.Process.Pid {
		return errors.New("launcher PID mismatch")
	}
	r.PID, r.StartTime, r.BootID = receipt.PID, receipt.StartTime, receipt.BootID
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-exited:
			return fmt.Errorf("launcher exited before readiness: %v", err)
		case <-tick.C:
			var ping struct {
				BuildVersion string `json:"build_version"`
			}
			if err := (vmmAPI{*r}).call(ctx, "vmm.ping", nil, &ping); err == nil {
				if ping.BuildVersion != chVersion {
					return errors.New("unexpected VMM release")
				}
				return nil
			}
		}
	}
}

func (m *CloudHypervisorManager) boot(ctx context.Context, api vmmAPI, req StartRequest) error {
	cfg, err := m.vmConfig(req)
	if err != nil {
		return err
	}
	if err := api.call(ctx, "vm.create", cfg, nil); err != nil {
		return err
	}
	if err := api.call(ctx, "vm.boot", nil, nil); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := m.PingControl(ctx, api.receipt); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func restoreVM(ctx context.Context, api vmmAPI, dir string) error {
	body := map[string]any{
		"source_url":          "file:///restore",
		"memory_restore_mode": "CopyOnWrite",
		"resume":              false,
	}
	if err := api.call(ctx, "vm.restore", body, nil); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return incompatible(err)
	}
	state, err := api.state(ctx)
	if err != nil {
		return err
	}
	if state != VMStatePaused {
		return incompatible(errors.New("restore did not remain paused"))
	}
	if err := verifyCOW(api.receipt, dir); err != nil {
		return incompatible(err)
	}
	return nil
}
