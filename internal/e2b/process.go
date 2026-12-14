package e2b

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/protocol"
)

type trackedProcess struct {
	sandboxID string
	processID string
	pid       uint32
	tag       string
	config    processConfig
	isPTY     bool

	// Active stdin/PTY writer for foreground/PTY processes (nil for detached).
	writeMu     sync.Mutex
	conn        net.Conn
	rpcID       string
	stdinClosed bool
}

func (p *trackedProcess) writeInput(data []byte, eof bool) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if len(data) == 0 && eof {
		if p.conn == nil || p.stdinClosed {
			// Idempotent close on already-closed or exited process stdin.
			return nil
		}
		if err := protocol.WriteFrame(p.conn, &protocol.Frame{
			ID:  p.rpcID,
			EOF: true,
		}); err != nil {
			p.stdinClosed = true
			return nil
		}
		p.stdinClosed = true
		return nil
	}
	if p.conn == nil || p.stdinClosed {
		return newConnectError(connectCodeFailedPrecondition, "process stdin is not writable")
	}
	for offset := 0; offset < len(data); {
		end := min(offset+protocol.ChunkSize, len(data))
		chunkEOF := eof && end == len(data)
		if err := protocol.WriteFrame(p.conn, &protocol.Frame{
			ID:   p.rpcID,
			Data: data[offset:end],
			EOF:  chunkEOF,
		}); err != nil {
			p.stdinClosed = true
			return newConnectError(connectCodeUnavailable, "failed to write process input")
		}
		offset = end
	}
	if eof {
		p.stdinClosed = true
	}
	return nil
}

func (p *trackedProcess) closeConn() {
	p.writeMu.Lock()
	conn := p.conn
	p.conn = nil
	p.stdinClosed = true
	p.writeMu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

type processRegistry struct {
	mu            sync.Mutex
	maxPerSandbox int
	bySandbox     map[string]map[uint32]*trackedProcess
}

func newProcessRegistry(maxPerSandbox int) *processRegistry {
	return &processRegistry{
		maxPerSandbox: maxPerSandbox,
		bySandbox:     make(map[string]map[uint32]*trackedProcess),
	}
}

func (r *processRegistry) register(p *trackedProcess) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.bySandbox[p.sandboxID]
	if m == nil {
		m = make(map[uint32]*trackedProcess)
		r.bySandbox[p.sandboxID] = m
	}
	if p.conn != nil {
		active := 0
		for _, item := range m {
			if item.conn != nil {
				active++
			}
		}
		if active >= r.maxPerSandbox {
			return newConnectError(connectCodeResourceExhausted, "sandbox active process stdin limit reached")
		}
	}
	m[p.pid] = p
	return nil
}

func (r *processRegistry) detachWriter(sandboxID string, pid uint32, target *trackedProcess) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m := r.bySandbox[sandboxID]; m != nil {
		if cur, ok := m[pid]; ok && cur == target {
			cur.closeConn()
		}
	}
}

func (r *processRegistry) lookup(sandboxID string, sel *processSelector) (*trackedProcess, bool) {
	if sel == nil {
		return nil, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.bySandbox[sandboxID]
	if m == nil {
		return nil, false
	}
	if sel.PID != 0 {
		p, ok := m[sel.PID]
		return p, ok
	}
	if sel.Tag != "" {
		for _, p := range m {
			if p.tag == sel.Tag {
				return p, true
			}
		}
	}
	return nil, false
}

func (r *processRegistry) snapshot(sandboxID string) map[uint32]*trackedProcess {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.bySandbox[sandboxID]
	out := make(map[uint32]*trackedProcess, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func (r *processRegistry) DropSandbox(sandboxID string) {
	r.mu.Lock()
	m := r.bySandbox[sandboxID]
	delete(r.bySandbox, sandboxID)
	r.mu.Unlock()
	for _, p := range m {
		p.closeConn()
	}
}

func (r *processRegistry) CloseAll() {
	r.mu.Lock()
	all := r.bySandbox
	r.bySandbox = make(map[string]map[uint32]*trackedProcess)
	r.mu.Unlock()
	for _, m := range all {
		for _, p := range m {
			p.closeConn()
		}
	}
}

func (h *Handler) serveEnvd(w http.ResponseWriter, r *http.Request, sandboxID string) {
	path := r.URL.Path
	switch {
	case path == "/health" && (r.Method == http.MethodGet || r.Method == http.MethodHead):
		h.handleEnvdHealth(w, r, sandboxID)
	case path == "/envs" && r.Method == http.MethodGet:
		h.handleEnvdEnvs(w, r, sandboxID)
	case path == "/files":
		h.handleEnvdFiles(w, r, sandboxID)
	case strings.HasPrefix(path, "/process.Process/"):
		h.handleProcessConnectRPC(w, r, sandboxID, strings.TrimPrefix(path, "/process.Process/"))
	case strings.HasPrefix(path, "/filesystem.Filesystem/"):
		h.handleFSConnectRPC(w, r, sandboxID, strings.TrimPrefix(path, "/filesystem.Filesystem/"))
	default:
		writeE2BError(w, http.StatusNotFound, "envd endpoint not found")
	}
}

func (h *Handler) handleProcessConnectRPC(w http.ResponseWriter, r *http.Request, sandboxID, method string) {
	if r.Method != http.MethodPost {
		writeConnectUnaryError(w, newConnectError(connectCodeInvalidArgument, "POST required"))
		return
	}
	codec, ok := parseConnectContentType(r.Header.Get("Content-Type"))
	if !ok {
		writeConnectUnaryError(w, newConnectError(connectCodeInvalidArgument, "unsupported Connect Content-Type"))
		return
	}
	if err := validateRequestedUser(r); err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	principal, epoch, authed := h.authorizeEnvd(r, sandboxID, "", "")
	if !authed {
		writeConnectUnaryError(w, newConnectError(connectCodeUnauthenticated, "invalid envd access token"))
		return
	}
	if _, err := h.verifyEpoch(r.Context(), principal, sandboxID, epoch); err != nil {
		writeConnectUnaryError(w, domainErrToConnect(err))
		return
	}
	switch method {
	case "Start":
		h.handleProcessStart(w, r, principal, sandboxID, codec)
	case "Connect":
		h.handleProcessConnect(w, r, principal, sandboxID, codec)
	case "List":
		h.handleProcessList(w, r, principal, sandboxID, codec)
	case "Update":
		h.handleProcessUpdate(w, r, principal, sandboxID, codec)
	case "SendInput":
		h.handleProcessSendInput(w, r, principal, sandboxID, codec)
	case "StreamInput":
		h.handleProcessStreamInput(w, r, principal, sandboxID, codec)
	case "SendSignal":
		h.handleProcessSendSignal(w, r, principal, sandboxID, codec)
	case "CloseStdin":
		h.handleProcessCloseStdin(w, r, principal, sandboxID, codec)
	default:
		writeConnectUnaryError(w, newConnectError(connectCodeUnimplemented, "unknown Process method "+method))
	}
}

func (h *Handler) handleProcessStart(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string, codec connectCodec) {
	payload, err := readSingleStreamOrUnaryBody(r, codec)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	req, err := decodeStartRequest(codec, payload)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	if req.Process == nil || req.Process.Cmd == "" {
		writeConnectUnaryError(w, newConnectError(connectCodeInvalidArgument, "process.cmd is required"))
		return
	}
	flusher := beginConnectStream(w, codec)
	conn, err := h.services.Dataplane.Connect(r.Context(), principal, sandboxID)
	if err != nil {
		endConnectStream(w, flusher, domainErrToConnect(err))
		return
	}
	defer func() {
		_ = conn.Close()
	}()

	wantStdin := req.PTY != nil || req.Stdin == nil || *req.Stdin
	if !wantStdin && req.PTY == nil {
		h.runDetachedStart(w, flusher, r.Context(), conn, sandboxID, req, codec)
		return
	}
	h.runInteractiveStart(w, flusher, r.Context(), conn, sandboxID, req, codec)
}

func buildExecParams(req startProcessRequest, detach bool) map[string]any {
	args := req.Process.Args
	if args == nil {
		// Always serialize explicit "argv": [] so sandbox-agent invokes execve directly.
		args = []string{}
	}
	params := map[string]any{
		"command": req.Process.Cmd,
		"argv":    args,
	}
	if req.Process.Cwd != nil && *req.Process.Cwd != "" {
		params["cwd"] = *req.Process.Cwd
	}
	if len(req.Process.Envs) > 0 {
		params["env"] = req.Process.Envs
	}
	if detach {
		params["detach"] = true
	}
	if req.PTY != nil && req.PTY.Size != nil {
		if req.PTY.Size.Cols > 0 {
			params["cols"] = req.PTY.Size.Cols
		}
		if req.PTY.Size.Rows > 0 {
			params["rows"] = req.PTY.Size.Rows
		}
	}
	return params
}

func (h *Handler) runDetachedStart(
	w http.ResponseWriter,
	flusher http.Flusher,
	ctx context.Context,
	conn net.Conn,
	sandboxID string,
	req startProcessRequest,
	codec connectCodec,
) {
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()

	reply, err := guestCallUnary(conn, "1", "exec", buildExecParams(req, true))
	if err != nil {
		endConnectStream(w, flusher, asConnectError(err))
		return
	}
	procID, _ := reply["process_id"].(string)
	pid := uint32(jsonNumber(reply["pid"]))
	tag := ""
	if req.Tag != nil {
		tag = *req.Tag
	}
	_ = h.processes.register(&trackedProcess{
		sandboxID: sandboxID,
		processID: procID,
		pid:       pid,
		tag:       tag,
		config:    *req.Process,
	})
	if err := writeConnectStreamFrame(w, flusher, connectFlagMessage, encodeProcessEventEnvelope(codec, processEvent{
		Start: &processStartEvent{
			PID: pid,
		},
	})); err != nil {
		return
	}
	if err := streamAttachLoop(w, flusher, conn, "2", procID, false, codec); err != nil {
		endConnectStream(w, flusher, asConnectError(err))
		return
	}
	endConnectStream(w, flusher, nil)
}

func (h *Handler) runInteractiveStart(
	w http.ResponseWriter,
	flusher http.Flusher,
	ctx context.Context,
	conn net.Conn,
	sandboxID string,
	req startProcessRequest,
	codec connectCodec,
) {
	method := "exec"
	isPTY := false
	if req.PTY != nil {
		method = "pty_open"
		isPTY = true
	}
	rpcID := "1"
	if err := protocol.WriteFrame(conn, &protocol.Frame{
		ID:     rpcID,
		Method: method,
		Params: buildExecParams(req, false),
		EOF:    false,
	}); err != nil {
		endConnectStream(w, flusher, newConnectError(connectCodeUnavailable, "failed to send start frame"))
		return
	}
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()

	first, err := protocol.ReadFrame(conn)
	if err != nil {
		endConnectStream(w, flusher, newConnectError(connectCodeUnavailable, "failed reading guest start response"))
		return
	}
	if first.Error != "" {
		endConnectStream(w, flusher, frameErrorToConnect(first))
		return
	}
	procID, _ := first.Params["process_id"].(string)
	pid := uint32(jsonNumber(first.Params["pid"]))
	tag := ""
	if req.Tag != nil {
		tag = *req.Tag
	}
	tracked := &trackedProcess{
		sandboxID: sandboxID,
		processID: procID,
		pid:       pid,
		tag:       tag,
		config:    *req.Process,
		isPTY:     isPTY,
		conn:      conn,
		rpcID:     rpcID,
	}
	if err := h.processes.register(tracked); err != nil {
		endConnectStream(w, flusher, asConnectError(err))
		return
	}
	defer h.processes.detachWriter(sandboxID, pid, tracked)

	if err := writeConnectStreamFrame(w, flusher, connectFlagMessage, encodeProcessEventEnvelope(codec, processEvent{
		Start: &processStartEvent{
			PID: pid,
		},
	})); err != nil {
		return
	}
	if err := forwardProcessFrames(w, flusher, conn, rpcID, isPTY, codec); err != nil {
		endConnectStream(w, flusher, asConnectError(err))
		return
	}
	endConnectStream(w, flusher, nil)
}

func (h *Handler) handleProcessConnect(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string, codec connectCodec) {
	payload, err := readSingleStreamOrUnaryBody(r, codec)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	req, err := decodeConnectRequest(codec, payload)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	procID, pid, isPTY, err := h.resolveGuestProcess(r.Context(), principal, sandboxID, req.Process)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	flusher := beginConnectStream(w, codec)
	conn, err := h.services.Dataplane.Connect(r.Context(), principal, sandboxID)
	if err != nil {
		endConnectStream(w, flusher, domainErrToConnect(err))
		return
	}
	defer func() {
		_ = conn.Close()
	}()
	stop := context.AfterFunc(r.Context(), func() {
		_ = conn.Close()
	})
	defer stop()

	if err := writeConnectStreamFrame(w, flusher, connectFlagMessage, encodeProcessEventEnvelope(codec, processEvent{
		Start: &processStartEvent{
			PID: pid,
		},
	})); err != nil {
		return
	}
	if err := streamAttachLoop(w, flusher, conn, "1", procID, isPTY, codec); err != nil {
		endConnectStream(w, flusher, asConnectError(err))
		return
	}
	endConnectStream(w, flusher, nil)
}

func (h *Handler) handleProcessList(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string, codec connectCodec) {
	if _, err := readConnectUnaryBody(r); err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	reply, err := h.callGuestUnary(r.Context(), principal, sandboxID, "proc_ps", nil)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	known := h.processes.snapshot(sandboxID)
	rawList, _ := reply["processes"].([]any)
	out := make([]processInfo, 0, len(rawList))
	for _, entry := range rawList {
		m, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		if m["exit_code"] != nil {
			continue
		}
		pid := uint32(jsonNumber(m["pid"]))
		item := processInfo{
			PID: pid,
		}
		if tracked, ok := known[pid]; ok {
			cfg := tracked.config
			item.Config = &cfg
			if tracked.tag != "" {
				t := tracked.tag
				item.Tag = &t
			}
		}
		out = append(out, item)
	}
	writeConnectUnaryResponse(w, codec, encodeListProcessesResponse(codec, listProcessesResponse{
		Processes: out,
	}))
}

func (h *Handler) handleProcessUpdate(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string, codec connectCodec) {
	body, err := readConnectUnaryBody(r)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	req, err := decodeUpdateRequest(codec, body)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	procID, _, _, err := h.resolveGuestProcess(r.Context(), principal, sandboxID, req.Process)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	if req.PTY != nil && req.PTY.Size != nil {
		params := map[string]any{
			"process_id": procID,
			"cols":       req.PTY.Size.Cols,
			"rows":       req.PTY.Size.Rows,
		}
		if _, err := h.callGuestUnary(r.Context(), principal, sandboxID, "pty_resize", params); err != nil {
			writeConnectUnaryError(w, asConnectError(err))
			return
		}
	}
	writeEmptyConnectUnary(w, codec)
}

func (h *Handler) handleProcessSendInput(w http.ResponseWriter, r *http.Request, _ auth.Principal, sandboxID string, codec connectCodec) {
	body, err := readConnectUnaryBody(r)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	req, err := decodeSendInputRequest(codec, body)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	tracked, ok := h.processes.lookup(sandboxID, req.Process)
	if !ok {
		writeConnectUnaryError(w, newConnectError(connectCodeNotFound, "process not found"))
		return
	}
	if req.Input != nil {
		data := req.Input.Stdin
		if len(req.Input.PTY) > 0 {
			data = req.Input.PTY
		}
		if err := tracked.writeInput(data, false); err != nil {
			writeConnectUnaryError(w, asConnectError(err))
			return
		}
	}
	writeEmptyConnectUnary(w, codec)
}

func (h *Handler) handleProcessStreamInput(w http.ResponseWriter, r *http.Request, _ auth.Principal, sandboxID string, codec connectCodec) {
	flusher := beginConnectStream(w, codec)
	var tracked *trackedProcess
	for {
		flags, payload, err := readConnectStreamFrame(r.Body)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			endConnectStream(w, flusher, asConnectError(err))
			return
		}
		if flags&connectFlagEndStream != 0 {
			break
		}
		req, err := decodeStreamInputRequest(codec, payload)
		if err != nil {
			endConnectStream(w, flusher, asConnectError(err))
			return
		}
		switch {
		case req.Start != nil:
			p, ok := h.processes.lookup(sandboxID, req.Start.Process)
			if !ok {
				endConnectStream(w, flusher, newConnectError(connectCodeNotFound, "process not found"))
				return
			}
			tracked = p
		case req.Data != nil && req.Data.Input != nil:
			if tracked == nil {
				endConnectStream(w, flusher, newConnectError(connectCodeFailedPrecondition, "stream input missing start event"))
				return
			}
			data := req.Data.Input.Stdin
			if len(req.Data.Input.PTY) > 0 {
				data = req.Data.Input.PTY
			}
			if err := tracked.writeInput(data, false); err != nil {
				endConnectStream(w, flusher, asConnectError(err))
				return
			}
		}
	}
	var respPayload []byte
	if codec.isJSON {
		respPayload = []byte("{}")
	}
	_ = writeConnectStreamFrame(w, flusher, connectFlagMessage, respPayload)
	endConnectStream(w, flusher, nil)
}

func (h *Handler) handleProcessSendSignal(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string, codec connectCodec) {
	body, err := readConnectUnaryBody(r)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	req, err := decodeSendSignalRequest(codec, body)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	procID, _, _, err := h.resolveGuestProcess(r.Context(), principal, sandboxID, req.Process)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	sig := req.Signal
	if sig == 0 {
		sig = 15
	}
	if _, err := h.callGuestUnary(r.Context(), principal, sandboxID, "proc_kill", map[string]any{
		"process_id": procID,
		"signal":     sig,
	}); err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	writeEmptyConnectUnary(w, codec)
}

func (h *Handler) handleProcessCloseStdin(w http.ResponseWriter, r *http.Request, _ auth.Principal, sandboxID string, codec connectCodec) {
	body, err := readConnectUnaryBody(r)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	req, err := decodeCloseStdinRequest(codec, body)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	tracked, ok := h.processes.lookup(sandboxID, req.Process)
	if !ok {
		writeConnectUnaryError(w, newConnectError(connectCodeNotFound, "process not found"))
		return
	}
	if err := tracked.writeInput(nil, true); err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	writeEmptyConnectUnary(w, codec)
}

func (h *Handler) resolveGuestProcess(ctx context.Context, principal auth.Principal, sandboxID string, sel *processSelector) (string, uint32, bool, error) {
	if sel == nil || (sel.PID == 0 && sel.Tag == "") {
		return "", 0, false, newConnectError(connectCodeInvalidArgument, "process selector requires pid or tag")
	}
	if tracked, ok := h.processes.lookup(sandboxID, sel); ok {
		return tracked.processID, tracked.pid, tracked.isPTY, nil
	}
	if sel.PID == 0 {
		return "", 0, false, newConnectError(connectCodeNotFound, "process tag not found")
	}
	reply, err := h.callGuestUnary(ctx, principal, sandboxID, "proc_ps", nil)
	if err != nil {
		return "", 0, false, err
	}
	rawList, _ := reply["processes"].([]any)
	for _, entry := range rawList {
		m, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		if uint32(jsonNumber(m["pid"])) == sel.PID {
			procID, _ := m["process_id"].(string)
			isPTY, _ := m["pty"].(bool)
			return procID, sel.PID, isPTY, nil
		}
	}
	return "", 0, false, newConnectError(connectCodeNotFound, "process not found")
}

func streamAttachLoop(
	w http.ResponseWriter,
	flusher http.Flusher,
	conn net.Conn,
	rpcID, procID string,
	isPTY bool,
	codec connectCodec,
) error {
	if err := protocol.WriteFrame(conn, &protocol.Frame{
		ID:     rpcID,
		Method: "proc_attach",
		Params: map[string]any{
			"process_id": procID,
		},
		EOF: true,
	}); err != nil {
		return newConnectError(connectCodeUnavailable, "failed to attach guest process")
	}
	return forwardProcessFrames(w, flusher, conn, rpcID, isPTY, codec)
}

func forwardProcessFrames(
	w http.ResponseWriter,
	flusher http.Flusher,
	conn net.Conn,
	rpcID string,
	isPTY bool,
	codec connectCodec,
) error {
	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return newConnectError(connectCodeUnavailable, "guest stream closed unexpectedly")
		}
		if frame.ID != rpcID {
			return newConnectError(connectCodeInternal, "unexpected guest RPC frame id")
		}
		if frame.Error != "" {
			return frameErrorToConnect(frame)
		}
		if len(frame.Data) > 0 {
			ev := processEvent{
				Data: &processDataEvent{},
			}
			if isPTY {
				ev.Data.PTY = frame.Data
			} else if stream, _ := frame.Params["stream"].(string); stream == "stderr" {
				ev.Data.Stderr = frame.Data
			} else {
				ev.Data.Stdout = frame.Data
			}
			if err := writeConnectStreamFrame(w, flusher, connectFlagMessage, encodeProcessEventEnvelope(codec, ev)); err != nil {
				return err
			}
		}
		if frame.EOF {
			code := int32(jsonNumber(frame.Params["exit_code"]))
			status := fmt.Sprintf("exit status %d", code)
			if code == 0 {
				status = "exited"
			}
			ev := processEvent{
				End: &processEndEvent{
					ExitCode: code,
					Exited:   true,
					Status:   status,
				},
			}
			return writeConnectStreamFrame(w, flusher, connectFlagMessage, encodeProcessEventEnvelope(codec, ev))
		}
	}
}

func (h *Handler) callGuestUnary(ctx context.Context, principal auth.Principal, sandboxID, method string, params map[string]any) (map[string]any, error) {
	conn, err := h.services.Dataplane.Connect(ctx, principal, sandboxID)
	if err != nil {
		return nil, domainErrToConnect(err)
	}
	defer func() {
		_ = conn.Close()
	}()
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()
	return guestCallUnary(conn, "1", method, params)
}

func guestCallUnary(conn net.Conn, rpcID, method string, params map[string]any) (map[string]any, error) {
	if err := protocol.WriteFrame(conn, &protocol.Frame{
		ID:     rpcID,
		Method: method,
		Params: params,
		EOF:    true,
	}); err != nil {
		return nil, newConnectError(connectCodeUnavailable, "failed to write guest RPC")
	}
	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return nil, newConnectError(connectCodeUnavailable, "failed to read guest RPC")
		}
		if frame.ID != rpcID {
			return nil, newConnectError(connectCodeInternal, "unexpected guest RPC frame id")
		}
		if frame.Error != "" {
			return nil, frameErrorToConnect(frame)
		}
		if frame.EOF {
			if frame.Params == nil {
				return map[string]any{}, nil
			}
			return frame.Params, nil
		}
	}
}

func frameErrorToConnect(frame *protocol.Frame) *connectError {
	code, _ := frame.Params["error_code"].(string)
	return guestErrCodeToConnect(code, frame.Error)
}

func readSingleStreamOrUnaryBody(r *http.Request, codec connectCodec) ([]byte, error) {
	if !codec.isStream {
		return readConnectUnaryBody(r)
	}
	_, payload, err := readConnectStreamFrame(r.Body)
	if err != nil {
		return nil, asConnectError(err)
	}
	return payload, nil
}

func writeEmptyConnectUnary(w http.ResponseWriter, codec connectCodec) {
	if codec.isJSON {
		writeConnectUnaryResponse(w, codec, []byte("{}"))
	} else {
		writeConnectUnaryResponse(w, codec, nil)
	}
}

func validateRequestedUser(r *http.Request) error {
	if u := strings.TrimSpace(r.URL.Query().Get("username")); u != "" {
		if err := checkAllowedUser(u); err != nil {
			return err
		}
	}
	if authHeader := r.Header.Get("Authorization"); strings.HasPrefix(authHeader, "Basic ") {
		raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(authHeader, "Basic "))
		if err == nil {
			user, _, _ := strings.Cut(string(raw), ":")
			if err := checkAllowedUser(strings.TrimSpace(user)); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkAllowedUser(user string) error {
	switch user {
	case "", "user", "sandbox":
		return nil
	case "root":
		return newConnectError(connectCodePermissionDenied, "root workload user is forbidden by silo guest contract")
	default:
		return newConnectError(connectCodeInvalidArgument, "unsupported workload user "+user)
	}
}

func jsonNumber(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}
