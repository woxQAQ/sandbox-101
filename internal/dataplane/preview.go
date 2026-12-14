package dataplane

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net"
	"strconv"
	"time"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
	"github.com/woxQAQ/silo/internal/store"
	"github.com/woxQAQ/silo/types"
)

type previewCapability struct {
	Sandbox string `json:"s"`
	Tenant  string `json:"t"`
	Epoch   string `json:"e"`
	Port    int    `json:"p"`
	Expires int64  `json:"x"`
}

// PreviewTarget binds a guest forward to the identity admitted for this request.
// PoolHost identifies reusable sockets for this tenant, sandbox birth, instance,
// and activation revision. The transport keys connections by PoolHost and Port.
type PreviewTarget struct {
	PoolHost string
	Port     int
	Forward  func(context.Context) (net.Conn, error)
}

// PreviewRequest fixes the target and requested lifetime of one signed
// capability. The granted expiry remains bounded by the current sandbox lease.
type PreviewRequest struct {
	SandboxID string
	Port      int
	TTL       time.Duration
}

func (p *Plane) PreviewURL(ctx context.Context, principal auth.Principal, request PreviewRequest) (string, error) {
	id, port, ttl := request.SandboxID, request.Port, request.TTL
	sb, err := p.catalog.Get(ctx, principal, id)
	if err != nil {
		return "", err
	}
	if sb.State != types.StateRunning && sb.State != types.StatePaused {
		return "", errs.Fail(ErrConflict, "dataplane.preview_url.unavailable",
			slog.String("sandbox", id),
			slog.String("state", sb.State),
		)
	}
	if port < 1 || port > 65535 || ttl <= 0 {
		return "", errs.InvalidInput("dataplane.preview_url", "valid port and positive duration required")
	}
	now := time.Now()
	expires := now.Add(ttl)
	limit := previewLeaseBound(sb, now)
	if expires.After(limit) {
		expires = limit
	}
	if !expires.After(now) {
		return "", errs.Fail(ErrConflict, "dataplane.preview_url.lease_expired", slog.String("sandbox", id))
	}
	value := previewCapability{
		Sandbox: sb.ID,
		Tenant:  sb.TenantID,
		Epoch:   sb.Epoch,
		Port:    port,
		Expires: expires.Unix(),
	}
	body := base64.RawURLEncoding.EncodeToString(store.MarshalDoc(value))
	return "/preview/" + body + "." + p.previewMAC("preview-v1", body) + "/", nil
}

func (p *Plane) AdmitPreview(ctx context.Context, body, signature string) (PreviewTarget, error) {
	denied := errs.Fail(ErrNotFound, "dataplane.admit_preview")
	if !p.verifyPreviewMAC(signature, "preview-v1", body) {
		return PreviewTarget{}, denied
	}
	value, ok := decodePreviewCapability(body, time.Now())
	if !ok {
		return PreviewTarget{}, denied
	}
	principal := auth.Principal{
		TenantID:  value.Tenant,
		SandboxID: value.Sandbox,
	}
	sb, err := p.catalog.Get(ctx, principal, value.Sandbox)
	if err != nil || sb.Epoch != value.Epoch || sb.State == types.StateTerminated || value.Expires > previewPreAdmitLimit(sb).Unix() {
		return PreviewTarget{}, denied
	}
	var stream streamAdmission
	view, err := p.admit(ctx, principal, value.Sandbox, &stream)
	if err != nil {
		return PreviewTarget{}, err
	}
	if view.Epoch != value.Epoch || time.Now().Unix() >= value.Expires || value.Expires > view.Deadline.Unix() {
		return PreviewTarget{}, denied
	}
	return PreviewTarget{
		PoolHost: previewPoolKey(view, stream.identity),
		Port:     value.Port,
		Forward: func(ctx context.Context) (net.Conn, error) {
			return p.open(ctx, stream, value.Port)
		},
	}, nil
}

// ForwardPort admits a sandbox for an already-authorized principal and returns
// a pooled port-forward target bound to the admitted instance and revision.
func (p *Plane) ForwardPort(ctx context.Context, principal auth.Principal, sandboxID string, port int) (PreviewTarget, error) {
	if port < 1 || port > 65535 {
		return PreviewTarget{}, errs.InvalidInput("dataplane.forward_port", "port must be between 1 and 65535")
	}
	var stream streamAdmission
	view, err := p.admit(ctx, principal, sandboxID, &stream)
	if err != nil {
		return PreviewTarget{}, err
	}
	return PreviewTarget{
		PoolHost: previewPoolKey(view, stream.identity),
		Port:     port,
		Forward: func(ctx context.Context) (net.Conn, error) {
			return p.open(ctx, stream, port)
		},
	}, nil
}

func decodePreviewCapability(body string, now time.Time) (previewCapability, bool) {
	payload, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		return previewCapability{}, false
	}
	var value previewCapability
	if json.Unmarshal(payload, &value) != nil {
		return previewCapability{}, false
	}
	if value.Port < 1 || value.Port > 65535 || now.Unix() >= value.Expires {
		return previewCapability{}, false
	}
	return value, true
}

func previewPreAdmitLimit(sb types.Sandbox) time.Time {
	if sb.State == types.StatePaused {
		return sb.PausedUntil
	}
	return sb.Deadline
}

func previewLeaseBound(sb types.Sandbox, now time.Time) time.Time {
	limit := previewPreAdmitLimit(sb)
	if sb.State == types.StatePaused && sb.TTLSeconds > 0 {
		resumedLimit := now.Add(time.Duration(sb.TTLSeconds) * time.Second)
		if resumedLimit.Before(limit) {
			return resumedLimit
		}
	}
	return limit
}

// previewPoolKey is the deterministic in-process lookup key for reusable preview
// connections of one tenant, sandbox birth, instance, and activation revision.
func previewPoolKey(view types.Sandbox, identity connectionIdentity) string {
	sum := sha256.Sum256([]byte("preview-pool-v1\x00" + view.TenantID + "\x00" + view.ID + "\x00" + view.Epoch + "\x00" + identity.Instance + "\x00" + strconv.FormatInt(identity.ActiveRevision, 10)))
	return hex.EncodeToString(sum[:])
}
