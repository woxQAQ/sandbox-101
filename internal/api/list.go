package api

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/woxQAQ/silo/types"
)

type state interface {
	~string
	Valid() bool
}

func filters[S state](r *request, extra ...string) ([]S, int, error) {
	if err := r.parse(append(extra, "state", "states", "limit", "cursor")...); err != nil {
		return nil, 0, err
	}
	var limit int
	if r.query.Has("limit") {
		value, err := strconv.ParseUint(r.query.Get("limit"), 10, strconv.IntSize-1)
		if err != nil {
			return nil, 0, invalid
		}
		limit = int(value)
	}
	var states []S
	for _, raw := range append(r.query["state"], r.query["states"]...) {
		for name := range strings.SplitSeq(raw, ",") {
			if !S(name).Valid() {
				return nil, 0, invalid
			}
			states = append(states, S(name))
		}
	}
	return states, limit, nil
}

func (h *BusinessHandler) listSandboxes(_ http.ResponseWriter, r *request) (any, error) {
	states, limit, err := filters[types.SandboxState](r, "label", "labels")
	if err != nil {
		return nil, err
	}
	req := types.ListSandboxesRequest{
		States: states,
		Limit:  limit,
		Cursor: r.query.Get("cursor"),
	}
	for _, raw := range append(r.query["label"], r.query["labels"]...) {
		k, v, ok := strings.Cut(raw, "=")
		if !ok || !validID(k) {
			return nil, invalid
		}
		if prev, exists := req.Labels[k]; exists && prev != v {
			return nil, invalid
		}
		if req.Labels == nil {
			req.Labels = map[string]string{}
		}
		req.Labels[k] = v
	}
	return h.cfg.Engine.ListSandboxes(r.Context(), r.cap.Namespace, req)
}

func (h *BusinessHandler) listSnapshots(_ http.ResponseWriter, r *request) (any, error) {
	states, limit, err := filters[types.SnapshotState](r, "source_sandbox_id")
	if err != nil {
		return nil, err
	}
	source := r.query.Get("source_sandbox_id")
	if r.query.Has("source_sandbox_id") && !validID(source) {
		return nil, invalid
	}
	return h.cfg.Engine.ListSnapshots(r.Context(), r.cap.Namespace, types.ListSnapshotsRequest{
		States:          states,
		Limit:           limit,
		Cursor:          r.query.Get("cursor"),
		SourceSandboxID: source,
	})
}

func (h *AdminHandler) listImages(_ http.ResponseWriter, r *request) (any, error) {
	states, limit, err := filters[types.ImageState](r)
	if err != nil {
		return nil, err
	}
	return h.cfg.Engine.ListImages(r.Context(), types.ListImagesRequest{
		States: states,
		Limit:  limit,
		Cursor: r.query.Get("cursor"),
	})
}
