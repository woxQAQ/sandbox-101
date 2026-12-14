package e2b

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

const (
	connectFlagMessage    = 0x00
	connectFlagCompressed = 0x01
	connectFlagEndStream  = 0x02

	maxConnectFrameBytes = 8 << 20
)

// ConnectRPC canonical error codes.
const (
	connectCodeInvalidArgument    = "invalid_argument"
	connectCodeNotFound           = "not_found"
	connectCodePermissionDenied   = "permission_denied"
	connectCodeFailedPrecondition = "failed_precondition"
	connectCodeResourceExhausted  = "resource_exhausted"
	connectCodeUnauthenticated    = "unauthenticated"
	connectCodeUnimplemented      = "unimplemented"
	connectCodeUnavailable        = "unavailable"
	connectCodeInternal           = "internal"
)

type connectError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *connectError) Error() string {
	return e.Code + ": " + e.Message
}

func newConnectError(code, message string) *connectError {
	return &connectError{
		Code:    code,
		Message: message,
	}
}

func connectHTTPStatus(code string) int {
	switch code {
	case connectCodeInvalidArgument:
		return http.StatusBadRequest
	case connectCodeUnauthenticated:
		return http.StatusUnauthorized
	case connectCodePermissionDenied:
		return http.StatusForbidden
	case connectCodeNotFound:
		return http.StatusNotFound
	case connectCodeFailedPrecondition:
		return http.StatusPreconditionFailed
	case connectCodeResourceExhausted:
		return http.StatusTooManyRequests
	case connectCodeUnimplemented:
		return http.StatusNotImplemented
	case connectCodeUnavailable:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

type connectCodec struct {
	isJSON   bool
	isStream bool
}

func parseConnectContentType(ct string) (connectCodec, bool) {
	media := strings.ToLower(strings.TrimSpace(strings.Split(ct, ";")[0]))
	switch media {
	case "application/json":
		return connectCodec{
			isJSON:   true,
			isStream: false,
		}, true
	case "application/proto":
		return connectCodec{
			isJSON:   false,
			isStream: false,
		}, true
	case "application/connect+json":
		return connectCodec{
			isJSON:   true,
			isStream: true,
		}, true
	case "application/connect+proto":
		return connectCodec{
			isJSON:   false,
			isStream: true,
		}, true
	default:
		return connectCodec{}, false
	}
}

func readConnectUnaryBody(r *http.Request) ([]byte, error) {
	reader := io.LimitReader(r.Body, maxConnectFrameBytes+1)
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		gz, err := gzip.NewReader(reader)
		if err != nil {
			return nil, newConnectError(connectCodeInvalidArgument, "invalid gzip body")
		}
		defer func() {
			_ = gz.Close()
		}()
		reader = io.LimitReader(gz, maxConnectFrameBytes+1)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, newConnectError(connectCodeInvalidArgument, "failed to read request body")
	}
	if len(data) > maxConnectFrameBytes {
		return nil, newConnectError(connectCodeResourceExhausted, "request body exceeds limit")
	}
	return data, nil
}

func writeConnectUnaryError(w http.ResponseWriter, err *connectError) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(connectHTTPStatus(err.Code))
	_ = json.NewEncoder(w).Encode(err)
}

func writeConnectUnaryResponse(w http.ResponseWriter, codec connectCodec, payload []byte) {
	if codec.isJSON {
		w.Header().Set("Content-Type", "application/json")
	} else {
		w.Header().Set("Content-Type", "application/proto")
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
}

func readConnectStreamFrame(r io.Reader) (byte, []byte, error) {
	var header [5]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, nil, err
	}
	flags := header[0]
	length := binary.BigEndian.Uint32(header[1:5])
	if length > maxConnectFrameBytes {
		return 0, nil, newConnectError(connectCodeResourceExhausted, "connect frame exceeds limit")
	}
	payload := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, nil, err
		}
	}
	if flags&connectFlagCompressed != 0 {
		gz, err := gzip.NewReader(bytes.NewReader(payload))
		if err != nil {
			return 0, nil, newConnectError(connectCodeInvalidArgument, "invalid gzip connect frame")
		}
		defer func() {
			_ = gz.Close()
		}()
		uncompressed, err := io.ReadAll(io.LimitReader(gz, maxConnectFrameBytes+1))
		if err != nil {
			return 0, nil, newConnectError(connectCodeInvalidArgument, "failed to decompress connect frame")
		}
		if len(uncompressed) > maxConnectFrameBytes {
			return 0, nil, newConnectError(connectCodeResourceExhausted, "decompressed frame exceeds limit")
		}
		payload = uncompressed
	}
	return flags, payload, nil
}

func writeConnectStreamFrame(w io.Writer, flusher http.Flusher, flags byte, payload []byte) error {
	var header [5]byte
	header[0] = flags
	binary.BigEndian.PutUint32(header[1:5], uint32(len(payload)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	if flusher != nil {
		flusher.Flush()
	}
	return nil
}

func beginConnectStream(w http.ResponseWriter, codec connectCodec) http.Flusher {
	if codec.isJSON {
		w.Header().Set("Content-Type", "application/connect+json")
	} else {
		w.Header().Set("Content-Type", "application/connect+proto")
	}
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}
	return flusher
}

func endConnectStream(w io.Writer, flusher http.Flusher, err *connectError) {
	body := []byte("{}")
	if err != nil {
		body, _ = json.Marshal(struct {
			Error *connectError `json:"error"`
		}{
			Error: err,
		})
	}
	_ = writeConnectStreamFrame(w, flusher, connectFlagEndStream, body)
}

func asConnectError(err error) *connectError {
	if ce, ok := errors.AsType[*connectError](err); ok {
		return ce
	}
	return newConnectError(connectCodeInternal, err.Error())
}
