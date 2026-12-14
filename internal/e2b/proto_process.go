package e2b

import (
	"encoding/json"
	"strconv"

	"google.golang.org/protobuf/encoding/protowire"
)

type ptySize struct {
	Cols uint32 `json:"cols"`
	Rows uint32 `json:"rows"`
}

type ptyConfig struct {
	Size *ptySize `json:"size,omitempty"`
}

type processConfig struct {
	Cmd  string            `json:"cmd"`
	Args []string          `json:"args,omitempty"`
	Envs map[string]string `json:"envs,omitempty"`
	Cwd  *string           `json:"cwd,omitempty"`
}

type processSelector struct {
	PID uint32 `json:"pid,omitempty"`
	Tag string `json:"tag,omitempty"`
}

type startProcessRequest struct {
	Process *processConfig `json:"process"`
	PTY     *ptyConfig     `json:"pty,omitempty"`
	Tag     *string        `json:"tag,omitempty"`
	Stdin   *bool          `json:"stdin,omitempty"`
}

type connectProcessRequest struct {
	Process *processSelector `json:"process"`
}

type updateProcessRequest struct {
	Process *processSelector `json:"process"`
	PTY     *ptyConfig       `json:"pty,omitempty"`
}

type processInput struct {
	Stdin []byte `json:"stdin,omitempty"`
	PTY   []byte `json:"pty,omitempty"`
}

type sendInputRequest struct {
	Process *processSelector `json:"process"`
	Input   *processInput    `json:"input"`
}

type streamInputRequest struct {
	Start     *streamInputStart `json:"start,omitempty"`
	Data      *streamInputData  `json:"data,omitempty"`
	KeepAlive *struct{}         `json:"keepalive,omitempty"`
}

type streamInputStart struct {
	Process *processSelector `json:"process"`
}

type streamInputData struct {
	Input *processInput `json:"input"`
}

type sendSignalRequest struct {
	Process *processSelector `json:"process"`
	Signal  int32            `json:"signal"`
}

type closeStdinRequest struct {
	Process *processSelector `json:"process"`
}

type processInfo struct {
	Config *processConfig `json:"config,omitempty"`
	PID    uint32         `json:"pid"`
	Tag    *string        `json:"tag,omitempty"`
}

type listProcessesResponse struct {
	Processes []processInfo `json:"processes,omitempty"`
}

type processEvent struct {
	Start     *processStartEvent `json:"start,omitempty"`
	Data      *processDataEvent  `json:"data,omitempty"`
	End       *processEndEvent   `json:"end,omitempty"`
	KeepAlive *struct{}          `json:"keepalive,omitempty"`
}

type processStartEvent struct {
	PID uint32 `json:"pid"`
}

type processDataEvent struct {
	Stdout []byte `json:"stdout,omitempty"`
	Stderr []byte `json:"stderr,omitempty"`
	PTY    []byte `json:"pty,omitempty"`
}

type processEndEvent struct {
	ExitCode int32   `json:"exitCode"`
	Exited   bool    `json:"exited"`
	Status   string  `json:"status,omitempty"`
	Error    *string `json:"error,omitempty"`
}

type processEventEnvelope struct {
	Event *processEvent `json:"event"`
}

func decodeStartRequest(codec connectCodec, data []byte) (startProcessRequest, error) {
	var req startProcessRequest
	if codec.isJSON {
		if err := json.Unmarshal(data, &req); err != nil {
			return req, newConnectError(connectCodeInvalidArgument, "invalid StartRequest JSON")
		}
		return req, nil
	}
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return req, newConnectError(connectCodeInvalidArgument, "invalid StartRequest proto")
		}
		data = data[n:]
		switch num {
		case 1:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid process field")
			}
			cfg, err := decodeProcessConfigProto(b)
			if err != nil {
				return req, err
			}
			req.Process = &cfg
			data = data[m:]
		case 2:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid pty field")
			}
			pty, err := decodePTYProto(b)
			if err != nil {
				return req, err
			}
			req.PTY = &pty
			data = data[m:]
		case 3:
			s, m := protowire.ConsumeString(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid tag field")
			}
			req.Tag = &s
			data = data[m:]
		case 4:
			v, m := protowire.ConsumeVarint(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid stdin field")
			}
			b := v != 0
			req.Stdin = &b
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid StartRequest field")
			}
			data = data[m:]
		}
	}
	return req, nil
}

func decodeProcessConfigProto(data []byte) (processConfig, error) {
	var cfg processConfig
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return cfg, newConnectError(connectCodeInvalidArgument, "invalid ProcessConfig proto")
		}
		data = data[n:]
		switch num {
		case 1:
			s, m := protowire.ConsumeString(data)
			if m < 0 {
				return cfg, newConnectError(connectCodeInvalidArgument, "invalid cmd")
			}
			cfg.Cmd = s
			data = data[m:]
		case 2:
			s, m := protowire.ConsumeString(data)
			if m < 0 {
				return cfg, newConnectError(connectCodeInvalidArgument, "invalid args")
			}
			cfg.Args = append(cfg.Args, s)
			data = data[m:]
		case 3:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return cfg, newConnectError(connectCodeInvalidArgument, "invalid envs entry")
			}
			k, v, err := decodeStringMapEntry(b)
			if err != nil {
				return cfg, err
			}
			if cfg.Envs == nil {
				cfg.Envs = make(map[string]string)
			}
			cfg.Envs[k] = v
			data = data[m:]
		case 4:
			s, m := protowire.ConsumeString(data)
			if m < 0 {
				return cfg, newConnectError(connectCodeInvalidArgument, "invalid cwd")
			}
			cfg.Cwd = &s
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return cfg, newConnectError(connectCodeInvalidArgument, "invalid ProcessConfig field")
			}
			data = data[m:]
		}
	}
	return cfg, nil
}

func decodeStringMapEntry(data []byte) (string, string, error) {
	var k, v string
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return "", "", newConnectError(connectCodeInvalidArgument, "invalid map entry")
		}
		data = data[n:]
		switch num {
		case 1:
			s, m := protowire.ConsumeString(data)
			if m < 0 {
				return "", "", newConnectError(connectCodeInvalidArgument, "invalid map key")
			}
			k = s
			data = data[m:]
		case 2:
			s, m := protowire.ConsumeString(data)
			if m < 0 {
				return "", "", newConnectError(connectCodeInvalidArgument, "invalid map value")
			}
			v = s
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return "", "", newConnectError(connectCodeInvalidArgument, "invalid map field")
			}
			data = data[m:]
		}
	}
	return k, v, nil
}

func decodePTYProto(data []byte) (ptyConfig, error) {
	var pty ptyConfig
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return pty, newConnectError(connectCodeInvalidArgument, "invalid PTY proto")
		}
		data = data[n:]
		if num == 1 {
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return pty, newConnectError(connectCodeInvalidArgument, "invalid PTY size")
			}
			sz, err := decodePTYSizeProto(b)
			if err != nil {
				return pty, err
			}
			pty.Size = &sz
			data = data[m:]
		} else {
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return pty, newConnectError(connectCodeInvalidArgument, "invalid PTY field")
			}
			data = data[m:]
		}
	}
	return pty, nil
}

func decodePTYSizeProto(data []byte) (ptySize, error) {
	var sz ptySize
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return sz, newConnectError(connectCodeInvalidArgument, "invalid PTY Size proto")
		}
		data = data[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeVarint(data)
			if m < 0 {
				return sz, newConnectError(connectCodeInvalidArgument, "invalid cols")
			}
			sz.Cols = uint32(v)
			data = data[m:]
		case 2:
			v, m := protowire.ConsumeVarint(data)
			if m < 0 {
				return sz, newConnectError(connectCodeInvalidArgument, "invalid rows")
			}
			sz.Rows = uint32(v)
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return sz, newConnectError(connectCodeInvalidArgument, "invalid PTY Size field")
			}
			data = data[m:]
		}
	}
	return sz, nil
}

func decodeSelectorProto(data []byte) (processSelector, error) {
	var sel processSelector
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return sel, newConnectError(connectCodeInvalidArgument, "invalid ProcessSelector proto")
		}
		data = data[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeVarint(data)
			if m < 0 {
				return sel, newConnectError(connectCodeInvalidArgument, "invalid pid")
			}
			sel.PID = uint32(v)
			data = data[m:]
		case 2:
			s, m := protowire.ConsumeString(data)
			if m < 0 {
				return sel, newConnectError(connectCodeInvalidArgument, "invalid tag")
			}
			sel.Tag = s
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return sel, newConnectError(connectCodeInvalidArgument, "invalid ProcessSelector field")
			}
			data = data[m:]
		}
	}
	return sel, nil
}

func decodeProcessInputProto(data []byte) (processInput, error) {
	var in processInput
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return in, newConnectError(connectCodeInvalidArgument, "invalid ProcessInput proto")
		}
		data = data[n:]
		switch num {
		case 1:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return in, newConnectError(connectCodeInvalidArgument, "invalid stdin bytes")
			}
			in.Stdin = append([]byte(nil), b...)
			data = data[m:]
		case 2:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return in, newConnectError(connectCodeInvalidArgument, "invalid pty bytes")
			}
			in.PTY = append([]byte(nil), b...)
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return in, newConnectError(connectCodeInvalidArgument, "invalid ProcessInput field")
			}
			data = data[m:]
		}
	}
	return in, nil
}

func decodeConnectRequest(codec connectCodec, data []byte) (connectProcessRequest, error) {
	var req connectProcessRequest
	if codec.isJSON {
		if err := json.Unmarshal(data, &req); err != nil {
			return req, newConnectError(connectCodeInvalidArgument, "invalid ConnectRequest JSON")
		}
		return req, nil
	}
	sel, err := decodeSingleSelectorProto(data)
	if err != nil {
		return req, err
	}
	req.Process = sel
	return req, nil
}

func decodeCloseStdinRequest(codec connectCodec, data []byte) (closeStdinRequest, error) {
	var req closeStdinRequest
	if codec.isJSON {
		if err := json.Unmarshal(data, &req); err != nil {
			return req, newConnectError(connectCodeInvalidArgument, "invalid CloseStdinRequest JSON")
		}
		return req, nil
	}
	sel, err := decodeSingleSelectorProto(data)
	if err != nil {
		return req, err
	}
	req.Process = sel
	return req, nil
}

func decodeSingleSelectorProto(data []byte) (*processSelector, error) {
	var out *processSelector
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return nil, newConnectError(connectCodeInvalidArgument, "invalid selector request proto")
		}
		data = data[n:]
		if num == 1 {
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return nil, newConnectError(connectCodeInvalidArgument, "invalid selector field")
			}
			sel, err := decodeSelectorProto(b)
			if err != nil {
				return nil, err
			}
			out = &sel
			data = data[m:]
		} else {
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return nil, newConnectError(connectCodeInvalidArgument, "invalid selector request field")
			}
			data = data[m:]
		}
	}
	return out, nil
}

func decodeUpdateRequest(codec connectCodec, data []byte) (updateProcessRequest, error) {
	var req updateProcessRequest
	if codec.isJSON {
		if err := json.Unmarshal(data, &req); err != nil {
			return req, newConnectError(connectCodeInvalidArgument, "invalid UpdateRequest JSON")
		}
		return req, nil
	}
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return req, newConnectError(connectCodeInvalidArgument, "invalid UpdateRequest proto")
		}
		data = data[n:]
		switch num {
		case 1:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid process selector")
			}
			sel, err := decodeSelectorProto(b)
			if err != nil {
				return req, err
			}
			req.Process = &sel
			data = data[m:]
		case 2:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid pty update")
			}
			pty, err := decodePTYProto(b)
			if err != nil {
				return req, err
			}
			req.PTY = &pty
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid UpdateRequest field")
			}
			data = data[m:]
		}
	}
	return req, nil
}

func decodeSendInputRequest(codec connectCodec, data []byte) (sendInputRequest, error) {
	var req sendInputRequest
	if codec.isJSON {
		if err := json.Unmarshal(data, &req); err != nil {
			return req, newConnectError(connectCodeInvalidArgument, "invalid SendInputRequest JSON")
		}
		return req, nil
	}
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return req, newConnectError(connectCodeInvalidArgument, "invalid SendInputRequest proto")
		}
		data = data[n:]
		switch num {
		case 1:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid selector")
			}
			sel, err := decodeSelectorProto(b)
			if err != nil {
				return req, err
			}
			req.Process = &sel
			data = data[m:]
		case 2:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid input")
			}
			in, err := decodeProcessInputProto(b)
			if err != nil {
				return req, err
			}
			req.Input = &in
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid SendInputRequest field")
			}
			data = data[m:]
		}
	}
	return req, nil
}

func decodeStreamInputRequest(codec connectCodec, data []byte) (streamInputRequest, error) {
	var req streamInputRequest
	if codec.isJSON {
		if err := json.Unmarshal(data, &req); err != nil {
			return req, newConnectError(connectCodeInvalidArgument, "invalid StreamInputRequest JSON")
		}
		return req, nil
	}
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return req, newConnectError(connectCodeInvalidArgument, "invalid StreamInputRequest proto")
		}
		data = data[n:]
		switch num {
		case 1:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid stream start")
			}
			sel, err := decodeSingleSelectorProto(b)
			if err != nil {
				return req, err
			}
			req.Start = &streamInputStart{
				Process: sel,
			}
			data = data[m:]
		case 2:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid stream data")
			}
			in, err := decodeStreamInputDataProto(b)
			if err != nil {
				return req, err
			}
			req.Data = &streamInputData{
				Input: in,
			}
			data = data[m:]
		case 3:
			_, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid keepalive")
			}
			req.KeepAlive = &struct{}{}
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid StreamInputRequest field")
			}
			data = data[m:]
		}
	}
	return req, nil
}

func decodeStreamInputDataProto(data []byte) (*processInput, error) {
	var out *processInput
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return nil, newConnectError(connectCodeInvalidArgument, "invalid StreamInput DataEvent")
		}
		data = data[n:]
		if num == 2 {
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return nil, newConnectError(connectCodeInvalidArgument, "invalid StreamInput ProcessInput")
			}
			in, err := decodeProcessInputProto(b)
			if err != nil {
				return nil, err
			}
			out = &in
			data = data[m:]
		} else {
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return nil, newConnectError(connectCodeInvalidArgument, "invalid StreamInput DataEvent field")
			}
			data = data[m:]
		}
	}
	return out, nil
}

func decodeSendSignalRequest(codec connectCodec, data []byte) (sendSignalRequest, error) {
	var req sendSignalRequest
	if codec.isJSON {
		var raw struct {
			Process *processSelector `json:"process"`
			Signal  json.RawMessage  `json:"signal"`
		}
		if err := json.Unmarshal(data, &raw); err != nil {
			return req, newConnectError(connectCodeInvalidArgument, "invalid SendSignalRequest JSON")
		}
		req.Process = raw.Process
		sig, err := parseJSONSignal(raw.Signal)
		if err != nil {
			return req, err
		}
		req.Signal = sig
		return req, nil
	}
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return req, newConnectError(connectCodeInvalidArgument, "invalid SendSignalRequest proto")
		}
		data = data[n:]
		switch num {
		case 1:
			b, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid selector")
			}
			sel, err := decodeSelectorProto(b)
			if err != nil {
				return req, err
			}
			req.Process = &sel
			data = data[m:]
		case 2:
			v, m := protowire.ConsumeVarint(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid signal")
			}
			req.Signal = int32(v)
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid SendSignalRequest field")
			}
			data = data[m:]
		}
	}
	return req, nil
}

func parseJSONSignal(raw json.RawMessage) (int32, error) {
	if len(raw) == 0 {
		return 0, nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		switch s {
		case "SIGNAL_SIGTERM":
			return 15, nil
		case "SIGNAL_SIGKILL":
			return 9, nil
		case "SIGNAL_UNSPECIFIED", "":
			return 0, nil
		default:
			n, err := strconv.Atoi(s)
			if err != nil {
				return 0, newConnectError(connectCodeInvalidArgument, "unknown signal "+s)
			}
			return int32(n), nil
		}
	}
	var n int32
	if err := json.Unmarshal(raw, &n); err != nil {
		return 0, newConnectError(connectCodeInvalidArgument, "invalid signal value")
	}
	return n, nil
}

func encodeProcessEventEnvelope(codec connectCodec, ev processEvent) []byte {
	if codec.isJSON {
		b, _ := json.Marshal(processEventEnvelope{
			Event: &ev,
		})
		return b
	}
	inner := encodeProcessEventProto(ev)
	var out []byte
	out = protowire.AppendTag(out, 1, protowire.BytesType)
	out = protowire.AppendBytes(out, inner)
	return out
}

func encodeProcessEventProto(ev processEvent) []byte {
	var out []byte
	switch {
	case ev.Start != nil:
		var start []byte
		if ev.Start.PID != 0 {
			start = protowire.AppendTag(start, 1, protowire.VarintType)
			start = protowire.AppendVarint(start, uint64(ev.Start.PID))
		}
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, start)
	case ev.Data != nil:
		var data []byte
		if len(ev.Data.Stdout) > 0 {
			data = protowire.AppendTag(data, 1, protowire.BytesType)
			data = protowire.AppendBytes(data, ev.Data.Stdout)
		}
		if len(ev.Data.Stderr) > 0 {
			data = protowire.AppendTag(data, 2, protowire.BytesType)
			data = protowire.AppendBytes(data, ev.Data.Stderr)
		}
		if len(ev.Data.PTY) > 0 {
			data = protowire.AppendTag(data, 3, protowire.BytesType)
			data = protowire.AppendBytes(data, ev.Data.PTY)
		}
		out = protowire.AppendTag(out, 2, protowire.BytesType)
		out = protowire.AppendBytes(out, data)
	case ev.End != nil:
		var end []byte
		if ev.End.ExitCode != 0 {
			end = protowire.AppendTag(end, 1, protowire.VarintType)
			end = protowire.AppendVarint(end, protowire.EncodeZigZag(int64(ev.End.ExitCode)))
		}
		if ev.End.Exited {
			end = protowire.AppendTag(end, 2, protowire.VarintType)
			end = protowire.AppendVarint(end, 1)
		}
		if ev.End.Status != "" {
			end = protowire.AppendTag(end, 3, protowire.BytesType)
			end = protowire.AppendString(end, ev.End.Status)
		}
		if ev.End.Error != nil {
			end = protowire.AppendTag(end, 4, protowire.BytesType)
			end = protowire.AppendString(end, *ev.End.Error)
		}
		out = protowire.AppendTag(out, 3, protowire.BytesType)
		out = protowire.AppendBytes(out, end)
	case ev.KeepAlive != nil:
		out = protowire.AppendTag(out, 4, protowire.BytesType)
		out = protowire.AppendBytes(out, nil)
	}
	return out
}

func encodeListProcessesResponse(codec connectCodec, resp listProcessesResponse) []byte {
	if codec.isJSON {
		b, _ := json.Marshal(resp)
		return b
	}
	var out []byte
	for _, item := range resp.Processes {
		info := encodeProcessInfoProto(item)
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, info)
	}
	return out
}

func encodeProcessInfoProto(info processInfo) []byte {
	var out []byte
	if info.Config != nil {
		cfg := encodeProcessConfigProto(*info.Config)
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, cfg)
	}
	if info.PID != 0 {
		out = protowire.AppendTag(out, 2, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(info.PID))
	}
	if info.Tag != nil {
		out = protowire.AppendTag(out, 3, protowire.BytesType)
		out = protowire.AppendString(out, *info.Tag)
	}
	return out
}

func encodeProcessConfigProto(cfg processConfig) []byte {
	var out []byte
	if cfg.Cmd != "" {
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendString(out, cfg.Cmd)
	}
	for _, arg := range cfg.Args {
		out = protowire.AppendTag(out, 2, protowire.BytesType)
		out = protowire.AppendString(out, arg)
	}
	for k, v := range cfg.Envs {
		var entry []byte
		entry = protowire.AppendTag(entry, 1, protowire.BytesType)
		entry = protowire.AppendString(entry, k)
		entry = protowire.AppendTag(entry, 2, protowire.BytesType)
		entry = protowire.AppendString(entry, v)
		out = protowire.AppendTag(out, 3, protowire.BytesType)
		out = protowire.AppendBytes(out, entry)
	}
	if cfg.Cwd != nil {
		out = protowire.AppendTag(out, 4, protowire.BytesType)
		out = protowire.AppendString(out, *cfg.Cwd)
	}
	return out
}
