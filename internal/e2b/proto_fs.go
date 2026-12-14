package e2b

import (
	"encoding/json"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
)

const (
	fileTypeUnspecified = 0
	fileTypeFile        = 1
	fileTypeDirectory   = 2
	fileTypeSymlink     = 3
)

type fsEntryInfo struct {
	Name          string
	Type          int32
	Path          string
	Size          int64
	Mode          uint32
	Permissions   string
	Owner         string
	Group         string
	ModifiedTime  time.Time
	SymlinkTarget *string
	IsSymlink     bool
}

type fsEntryJSON struct {
	Name          string  `json:"name"`
	Type          string  `json:"type"`
	Path          string  `json:"path"`
	Size          int64   `json:"size,string"`
	Mode          uint32  `json:"mode"`
	Permissions   string  `json:"permissions"`
	Owner         string  `json:"owner"`
	Group         string  `json:"group"`
	ModifiedTime  string  `json:"modifiedTime,omitempty"`
	SymlinkTarget *string `json:"symlinkTarget,omitempty"`
	IsSymlink     bool    `json:"isSymlink,omitempty"`
}

func (e fsEntryInfo) toJSON() fsEntryJSON {
	out := fsEntryJSON{
		Name:          e.Name,
		Type:          fileTypeName(e.Type),
		Path:          e.Path,
		Size:          e.Size,
		Mode:          e.Mode,
		Permissions:   e.Permissions,
		Owner:         e.Owner,
		Group:         e.Group,
		SymlinkTarget: e.SymlinkTarget,
		IsSymlink:     e.IsSymlink,
	}
	if !e.ModifiedTime.IsZero() {
		out.ModifiedTime = e.ModifiedTime.UTC().Format(time.RFC3339Nano)
	}
	return out
}

func fileTypeName(t int32) string {
	switch t {
	case fileTypeFile:
		return "FILE_TYPE_FILE"
	case fileTypeDirectory:
		return "FILE_TYPE_DIRECTORY"
	case fileTypeSymlink:
		return "FILE_TYPE_SYMLINK"
	default:
		return "FILE_TYPE_UNSPECIFIED"
	}
}

type fsPathRequest struct {
	Path string `json:"path"`
}

type fsMoveRequest struct {
	Source      string `json:"source"`
	Destination string `json:"destination"`
}

type fsListDirRequest struct {
	Path  string `json:"path"`
	Depth uint32 `json:"depth"`
}

func decodeFSPathRequest(codec connectCodec, data []byte) (fsPathRequest, error) {
	var req fsPathRequest
	if codec.isJSON {
		if err := json.Unmarshal(data, &req); err != nil {
			return req, newConnectError(connectCodeInvalidArgument, "invalid path request JSON")
		}
		return req, nil
	}
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return req, newConnectError(connectCodeInvalidArgument, "invalid path request proto")
		}
		data = data[n:]
		if num == 1 {
			s, m := protowire.ConsumeString(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid path field")
			}
			req.Path = s
			data = data[m:]
		} else {
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid path request field")
			}
			data = data[m:]
		}
	}
	return req, nil
}

func decodeFSMoveRequest(codec connectCodec, data []byte) (fsMoveRequest, error) {
	var req fsMoveRequest
	if codec.isJSON {
		if err := json.Unmarshal(data, &req); err != nil {
			return req, newConnectError(connectCodeInvalidArgument, "invalid MoveRequest JSON")
		}
		return req, nil
	}
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return req, newConnectError(connectCodeInvalidArgument, "invalid MoveRequest proto")
		}
		data = data[n:]
		switch num {
		case 1:
			s, m := protowire.ConsumeString(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid source")
			}
			req.Source = s
			data = data[m:]
		case 2:
			s, m := protowire.ConsumeString(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid destination")
			}
			req.Destination = s
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid MoveRequest field")
			}
			data = data[m:]
		}
	}
	return req, nil
}

func decodeFSListDirRequest(codec connectCodec, data []byte) (fsListDirRequest, error) {
	var req fsListDirRequest
	if codec.isJSON {
		if err := json.Unmarshal(data, &req); err != nil {
			return req, newConnectError(connectCodeInvalidArgument, "invalid ListDirRequest JSON")
		}
		return req, nil
	}
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return req, newConnectError(connectCodeInvalidArgument, "invalid ListDirRequest proto")
		}
		data = data[n:]
		switch num {
		case 1:
			s, m := protowire.ConsumeString(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid path")
			}
			req.Path = s
			data = data[m:]
		case 2:
			v, m := protowire.ConsumeVarint(data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid depth")
			}
			req.Depth = uint32(v)
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, data)
			if m < 0 {
				return req, newConnectError(connectCodeInvalidArgument, "invalid ListDirRequest field")
			}
			data = data[m:]
		}
	}
	return req, nil
}

func encodeSingleEntryResponse(codec connectCodec, entry fsEntryInfo) []byte {
	if codec.isJSON {
		b, _ := json.Marshal(struct {
			Entry fsEntryJSON `json:"entry"`
		}{
			Entry: entry.toJSON(),
		})
		return b
	}
	encoded := encodeEntryInfoProto(entry)
	var out []byte
	out = protowire.AppendTag(out, 1, protowire.BytesType)
	out = protowire.AppendBytes(out, encoded)
	return out
}

func encodeListDirResponse(codec connectCodec, entries []fsEntryInfo) []byte {
	if codec.isJSON {
		out := make([]fsEntryJSON, 0, len(entries))
		for _, e := range entries {
			out = append(out, e.toJSON())
		}
		b, _ := json.Marshal(struct {
			Entries []fsEntryJSON `json:"entries"`
		}{
			Entries: out,
		})
		return b
	}
	var out []byte
	for _, e := range entries {
		encoded := encodeEntryInfoProto(e)
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, encoded)
	}
	return out
}

func encodeEntryInfoProto(e fsEntryInfo) []byte {
	var out []byte
	if e.Name != "" {
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendString(out, e.Name)
	}
	if e.Type != 0 {
		out = protowire.AppendTag(out, 2, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(e.Type))
	}
	if e.Path != "" {
		out = protowire.AppendTag(out, 3, protowire.BytesType)
		out = protowire.AppendString(out, e.Path)
	}
	if e.Size != 0 {
		out = protowire.AppendTag(out, 4, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(e.Size))
	}
	if e.Mode != 0 {
		out = protowire.AppendTag(out, 5, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(e.Mode))
	}
	if e.Permissions != "" {
		out = protowire.AppendTag(out, 6, protowire.BytesType)
		out = protowire.AppendString(out, e.Permissions)
	}
	if e.Owner != "" {
		out = protowire.AppendTag(out, 7, protowire.BytesType)
		out = protowire.AppendString(out, e.Owner)
	}
	if e.Group != "" {
		out = protowire.AppendTag(out, 8, protowire.BytesType)
		out = protowire.AppendString(out, e.Group)
	}
	if !e.ModifiedTime.IsZero() {
		ts := encodeTimestampProto(e.ModifiedTime)
		out = protowire.AppendTag(out, 9, protowire.BytesType)
		out = protowire.AppendBytes(out, ts)
	}
	if e.SymlinkTarget != nil {
		out = protowire.AppendTag(out, 10, protowire.BytesType)
		out = protowire.AppendString(out, *e.SymlinkTarget)
	}
	if e.IsSymlink {
		out = protowire.AppendTag(out, 12, protowire.VarintType)
		out = protowire.AppendVarint(out, 1)
	}
	return out
}

func encodeTimestampProto(t time.Time) []byte {
	var out []byte
	sec := t.Unix()
	nanos := t.Nanosecond()
	if sec != 0 {
		out = protowire.AppendTag(out, 1, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(sec))
	}
	if nanos != 0 {
		out = protowire.AppendTag(out, 2, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(nanos))
	}
	return out
}
