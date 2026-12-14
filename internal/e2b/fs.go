package e2b

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/protocol"
)

const (
	defaultSandboxHome = "/home/sandbox"
	defaultE2BFileMode = uint32(0o644)
	maxListDirDepth    = 32
	maxListDirEntries  = 10000
	maxUploadBytes     = int64(1 << 30) // Matches guest 1 GiB limit.
)

func (h *Handler) handleEnvdHealth(w http.ResponseWriter, r *http.Request, sandboxID string) {
	principal, epoch, authed := h.authorizeEnvd(r, sandboxID, "", "")
	if !authed {
		writeE2BError(w, http.StatusUnauthorized, "invalid envd access token")
		return
	}
	if _, err := h.verifyEpoch(r.Context(), principal, sandboxID, epoch); err != nil {
		writeDomainError(w, err)
		return
	}
	if _, err := h.callGuestUnary(r.Context(), principal, sandboxID, "info", nil); err != nil {
		writeE2BError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleEnvdEnvs(w http.ResponseWriter, r *http.Request, sandboxID string) {
	principal, epoch, authed := h.authorizeEnvd(r, sandboxID, "", "")
	if !authed {
		writeE2BError(w, http.StatusUnauthorized, "invalid envd access token")
		return
	}
	if _, err := h.verifyEpoch(r.Context(), principal, sandboxID, epoch); err != nil {
		writeDomainError(w, err)
		return
	}
	view, err := h.services.Dataplane.AdmitData(r.Context(), principal, sandboxID)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	envs := view.Env
	if envs == nil {
		envs = map[string]string{}
	}
	writeJSON(w, http.StatusOK, envs)
}

func (h *Handler) handleEnvdFiles(w http.ResponseWriter, r *http.Request, sandboxID string) {
	if err := validateRequestedUser(r); err != nil {
		ce := asConnectError(err)
		writeE2BError(w, connectHTTPStatus(ce.Code), ce.Message)
		return
	}
	op := "read"
	if r.Method == http.MethodPost {
		op = "write"
	}
	rawPath := r.URL.Query().Get("path")
	principal, epoch, authed := h.authorizeEnvd(r, sandboxID, rawPath, op)
	if !authed {
		writeE2BError(w, http.StatusUnauthorized, "invalid envd access token")
		return
	}
	if _, err := h.verifyEpoch(r.Context(), principal, sandboxID, epoch); err != nil {
		writeDomainError(w, err)
		return
	}
	switch r.Method {
	case http.MethodGet:
		h.handleDownloadFile(w, r, principal, sandboxID, rawPath)
	case http.MethodPost:
		h.handleUploadFiles(w, r, principal, sandboxID, rawPath)
	default:
		writeE2BError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (h *Handler) handleDownloadFile(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID, rawPath string) {
	target, err := resolveGuestPath(rawPath)
	if err != nil {
		writeE2BError(w, http.StatusBadRequest, err.Error())
		return
	}
	conn, err := h.services.Dataplane.Connect(r.Context(), principal, sandboxID)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	defer func() {
		_ = conn.Close()
	}()
	stop := context.AfterFunc(r.Context(), func() {
		_ = conn.Close()
	})
	defer stop()

	if err := protocol.WriteFrame(conn, &protocol.Frame{
		ID:     "1",
		Method: "fs_read",
		Params: map[string]any{
			"path": target,
		},
		EOF: true,
	}); err != nil {
		writeE2BError(w, http.StatusBadGateway, "failed to read file")
		return
	}
	wroteHeader := false
	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			if !wroteHeader {
				writeE2BError(w, http.StatusBadGateway, "file stream interrupted")
			}
			return
		}
		if frame.Error != "" {
			if !wroteHeader {
				ce := frameErrorToConnect(frame)
				writeE2BError(w, connectHTTPStatus(ce.Code), ce.Message)
			}
			return
		}
		if !wroteHeader {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			wroteHeader = true
		}
		if len(frame.Data) > 0 {
			if _, err := w.Write(frame.Data); err != nil {
				return
			}
		}
		if frame.EOF {
			return
		}
	}
}

type uploadedFileResult struct {
	Path string `json:"path"`
	Name string `json:"name"`
	Type string `json:"type"`
}

func (h *Handler) handleUploadFiles(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID, queryPath string) {
	ct := strings.ToLower(r.Header.Get("Content-Type"))
	if strings.HasPrefix(ct, "multipart/form-data") {
		mr, err := r.MultipartReader()
		if err != nil {
			writeE2BError(w, http.StatusBadRequest, "invalid multipart upload")
			return
		}
		var results []uploadedFileResult
		for {
			part, err := mr.NextPart()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				writeE2BError(w, http.StatusBadRequest, "failed reading multipart body")
				return
			}
			destRaw := queryPath
			if destRaw == "" {
				destRaw = part.FileName()
			}
			if destRaw == "" {
				destRaw = part.FormName()
			}
			target, err := resolveGuestPath(destRaw)
			if err != nil {
				_ = part.Close()
				writeE2BError(w, http.StatusBadRequest, err.Error())
				return
			}
			if err := h.writeGuestFileStream(r.Context(), principal, sandboxID, target, part); err != nil {
				_ = part.Close()
				ce := asConnectError(err)
				writeE2BError(w, connectHTTPStatus(ce.Code), ce.Message)
				return
			}
			_ = part.Close()
			results = append(results, uploadedFileResult{
				Path: target,
				Name: path.Base(target),
				Type: "file",
			})
		}
		writeJSON(w, http.StatusOK, results)
		return
	}
	target, err := resolveGuestPath(queryPath)
	if err != nil {
		writeE2BError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.writeGuestFileStream(r.Context(), principal, sandboxID, target, r.Body); err != nil {
		ce := asConnectError(err)
		writeE2BError(w, connectHTTPStatus(ce.Code), ce.Message)
		return
	}
	writeJSON(w, http.StatusOK, []uploadedFileResult{
		{
			Path: target,
			Name: path.Base(target),
			Type: "file",
		},
	})
}

func (h *Handler) writeGuestFileStream(ctx context.Context, principal auth.Principal, sandboxID, target string, src io.Reader) error {
	parent := path.Dir(target)
	if parent != "/" && parent != "." {
		if _, err := h.callGuestUnary(ctx, principal, sandboxID, "fs_mkdir", map[string]any{
			"path": parent,
		}); err != nil {
			return err
		}
	}
	conn, err := h.services.Dataplane.Connect(ctx, principal, sandboxID)
	if err != nil {
		return domainErrToConnect(err)
	}
	defer func() {
		_ = conn.Close()
	}()
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()

	if err := protocol.WriteFrame(conn, &protocol.Frame{
		ID:     "1",
		Method: "fs_write",
		Params: map[string]any{
			"path": target,
			"mode": defaultE2BFileMode,
		},
		EOF: false,
	}); err != nil {
		return newConnectError(connectCodeUnavailable, "failed to start file write")
	}
	buf := make([]byte, protocol.ChunkSize)
	var written int64
	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			written += int64(n)
			if written > maxUploadBytes {
				return newConnectError(connectCodeResourceExhausted, "upload exceeds 1 GiB limit")
			}
			isEOF := errors.Is(readErr, io.EOF)
			if err := protocol.WriteFrame(conn, &protocol.Frame{
				ID:   "1",
				Data: buf[:n],
				EOF:  isEOF,
			}); err != nil {
				return newConnectError(connectCodeUnavailable, "failed writing file chunk")
			}
			if isEOF {
				break
			}
		} else if errors.Is(readErr, io.EOF) {
			if err := protocol.WriteFrame(conn, &protocol.Frame{
				ID:  "1",
				EOF: true,
			}); err != nil {
				return newConnectError(connectCodeUnavailable, "failed finishing file write")
			}
			break
		}
		if readErr != nil {
			return newConnectError(connectCodeInvalidArgument, "failed reading upload body")
		}
	}
	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return newConnectError(connectCodeUnavailable, "failed reading file write ack")
		}
		if frame.Error != "" {
			return frameErrorToConnect(frame)
		}
		if frame.EOF {
			return nil
		}
	}
}

func (h *Handler) handleFSConnectRPC(w http.ResponseWriter, r *http.Request, sandboxID, method string) {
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
	case "Stat":
		h.handleFSStat(w, r, principal, sandboxID, codec)
	case "MakeDir":
		h.handleFSMakeDir(w, r, principal, sandboxID, codec)
	case "Move":
		h.handleFSMove(w, r, principal, sandboxID, codec)
	case "ListDir":
		h.handleFSListDir(w, r, principal, sandboxID, codec)
	case "Remove":
		h.handleFSRemove(w, r, principal, sandboxID, codec)
	case "WatchDir":
		flusher := beginConnectStream(w, codec)
		endConnectStream(w, flusher, newConnectError(connectCodeUnimplemented, "file watching is not supported by silo"))
	case "CreateWatcher", "GetWatcherEvents", "RemoveWatcher":
		writeConnectUnaryError(w, newConnectError(connectCodeUnimplemented, "file watching is not supported by silo"))
	default:
		writeConnectUnaryError(w, newConnectError(connectCodeUnimplemented, "unknown Filesystem method "+method))
	}
}

func (h *Handler) handleFSStat(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string, codec connectCodec) {
	body, err := readConnectUnaryBody(r)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	req, err := decodeFSPathRequest(codec, body)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	target, err := resolveGuestPath(req.Path)
	if err != nil {
		writeConnectUnaryError(w, newConnectError(connectCodeInvalidArgument, err.Error()))
		return
	}
	reply, err := h.callGuestUnary(r.Context(), principal, sandboxID, "fs_stat", map[string]any{
		"path": target,
	})
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	writeConnectUnaryResponse(w, codec, encodeSingleEntryResponse(codec, mapStatToEntryInfo(reply)))
}

func (h *Handler) handleFSMakeDir(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string, codec connectCodec) {
	body, err := readConnectUnaryBody(r)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	req, err := decodeFSPathRequest(codec, body)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	target, err := resolveGuestPath(req.Path)
	if err != nil {
		writeConnectUnaryError(w, newConnectError(connectCodeInvalidArgument, err.Error()))
		return
	}
	if _, err := h.callGuestUnary(r.Context(), principal, sandboxID, "fs_mkdir", map[string]any{
		"path": target,
	}); err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	reply, err := h.callGuestUnary(r.Context(), principal, sandboxID, "fs_stat", map[string]any{
		"path": target,
	})
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	writeConnectUnaryResponse(w, codec, encodeSingleEntryResponse(codec, mapStatToEntryInfo(reply)))
}

func (h *Handler) handleFSMove(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string, codec connectCodec) {
	body, err := readConnectUnaryBody(r)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	req, err := decodeFSMoveRequest(codec, body)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	src, err := resolveGuestPath(req.Source)
	if err != nil {
		writeConnectUnaryError(w, newConnectError(connectCodeInvalidArgument, err.Error()))
		return
	}
	dst, err := resolveGuestPath(req.Destination)
	if err != nil {
		writeConnectUnaryError(w, newConnectError(connectCodeInvalidArgument, err.Error()))
		return
	}
	if parent := path.Dir(dst); parent != "/" && parent != "." {
		if _, err := h.callGuestUnary(r.Context(), principal, sandboxID, "fs_mkdir", map[string]any{
			"path": parent,
		}); err != nil {
			writeConnectUnaryError(w, asConnectError(err))
			return
		}
	}
	if _, err := h.callGuestUnary(r.Context(), principal, sandboxID, "fs_rename", map[string]any{
		"path":        src,
		"destination": dst,
	}); err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	reply, err := h.callGuestUnary(r.Context(), principal, sandboxID, "fs_stat", map[string]any{
		"path": dst,
	})
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	writeConnectUnaryResponse(w, codec, encodeSingleEntryResponse(codec, mapStatToEntryInfo(reply)))
}

func (h *Handler) handleFSListDir(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string, codec connectCodec) {
	body, err := readConnectUnaryBody(r)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	req, err := decodeFSListDirRequest(codec, body)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	target, err := resolveGuestPath(req.Path)
	if err != nil {
		writeConnectUnaryError(w, newConnectError(connectCodeInvalidArgument, err.Error()))
		return
	}
	depth := int(req.Depth)
	if depth <= 0 {
		depth = 1
	}
	if depth > maxListDirDepth {
		depth = maxListDirDepth
	}
	entries, err := h.listDirBFS(r.Context(), principal, sandboxID, target, depth)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	writeConnectUnaryResponse(w, codec, encodeListDirResponse(codec, entries))
}

func (h *Handler) listDirBFS(ctx context.Context, principal auth.Principal, sandboxID, root string, maxDepth int) ([]fsEntryInfo, error) {
	type queueItem struct {
		dir   string
		depth int
	}
	queue := []queueItem{
		{
			dir:   root,
			depth: 1,
		},
	}
	var out []fsEntryInfo
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		reply, err := h.callGuestUnary(ctx, principal, sandboxID, "fs_list", map[string]any{
			"path": cur.dir,
		})
		if err != nil {
			return nil, err
		}
		rawEntries, _ := reply["entries"].([]any)
		for _, item := range rawEntries {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			entry := mapStatToEntryInfo(m)
			out = append(out, entry)
			if len(out) >= maxListDirEntries {
				return out, nil
			}
			if cur.depth < maxDepth && entry.Type == fileTypeDirectory && !entry.IsSymlink {
				queue = append(queue, queueItem{
					dir:   entry.Path,
					depth: cur.depth + 1,
				})
			}
		}
	}
	return out, nil
}

func (h *Handler) handleFSRemove(w http.ResponseWriter, r *http.Request, principal auth.Principal, sandboxID string, codec connectCodec) {
	body, err := readConnectUnaryBody(r)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	req, err := decodeFSPathRequest(codec, body)
	if err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	target, err := resolveGuestPath(req.Path)
	if err != nil {
		writeConnectUnaryError(w, newConnectError(connectCodeInvalidArgument, err.Error()))
		return
	}
	if _, err := h.callGuestUnary(r.Context(), principal, sandboxID, "fs_rm", map[string]any{
		"path":      target,
		"recursive": true,
	}); err != nil {
		writeConnectUnaryError(w, asConnectError(err))
		return
	}
	writeEmptyConnectUnary(w, codec)
}

// resolveGuestPath rejects empty paths, NUL bytes, and ANY raw ".." segment
// BEFORE lexical cleaning so relative paths like "../../etc/hosts" can never
// silently escape defaultSandboxHome.
func resolveGuestPath(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("path must be non-empty")
	}
	if strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("path must not contain NUL bytes")
	}
	for seg := range strings.SplitSeq(raw, "/") {
		if seg == ".." {
			return "", fmt.Errorf("parent traversal '..' is not allowed")
		}
	}
	if strings.HasPrefix(raw, "/") {
		cleaned := path.Clean(raw)
		if !strings.HasPrefix(cleaned, "/") {
			return "", fmt.Errorf("invalid absolute path")
		}
		return cleaned, nil
	}
	joined := path.Clean(defaultSandboxHome + "/" + raw)
	if joined != defaultSandboxHome && !strings.HasPrefix(joined, defaultSandboxHome+"/") {
		return "", fmt.Errorf("relative path escapes sandbox home")
	}
	return joined, nil
}

func mapStatToEntryInfo(m map[string]any) fsEntryInfo {
	p, _ := m["path"].(string)
	isDir, _ := m["directory"].(bool)
	isSym, _ := m["symlink"].(bool)
	mode := uint32(jsonNumber(m["mode"]))
	fileType := int32(fileTypeFile)
	switch {
	case isSym:
		fileType = fileTypeSymlink
	case isDir:
		fileType = fileTypeDirectory
	}
	mtime := jsonNumber(m["mtime_seconds"])
	var modified time.Time
	if mtime > 0 {
		modified = time.Unix(mtime, 0).UTC()
	}
	return fsEntryInfo{
		Name:         path.Base(p),
		Type:         fileType,
		Path:         p,
		Size:         jsonNumber(m["size"]),
		Mode:         mode,
		Permissions:  formatFilePermissions(mode, isDir, isSym),
		Owner:        strconv.FormatInt(jsonNumber(m["uid"]), 10),
		Group:        strconv.FormatInt(jsonNumber(m["gid"]), 10),
		ModifiedTime: modified,
		IsSymlink:    isSym,
	}
}

func formatFilePermissions(mode uint32, isDir, isSym bool) string {
	fm := fs.FileMode(mode & 0o777)
	if isSym {
		fm |= fs.ModeSymlink
	} else if isDir {
		fm |= fs.ModeDir
	}
	return fm.String()
}
