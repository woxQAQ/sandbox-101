package main

import (
	"path/filepath"
	"slices"
	"testing"
)

func TestHavenRouteReport(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	r, err := analyze(root)
	if err != nil {
		t.Fatal(err)
	}
	routes := map[[3]string]route{}
	for _, entry := range r.Routes {
		key := [3]string{
			entry.Surface,
			entry.Method,
			entry.Path,
		}
		if _, exists := routes[key]; exists {
			t.Fatalf("duplicate route %v", key)
		}
		routes[key] = entry
		for _, h := range entry.Handlers {
			if fn, ok := r.Functions[h.Function]; !ok || fn.At == "" {
				t.Fatalf("missing handler definition for %v: %s", key, h.Function)
			}
		}
	}
	business := routes[[3]string{
		"business",
		"GET",
		"/v1/status",
	}]
	management := routes[[3]string{
		"management",
		"GET",
		"/v1/status",
	}]
	if len(business.Handlers) < 2 || len(management.Handlers) < 2 || slices.Equal(handlerNames(business), handlerNames(management)) {
		t.Fatalf("expected distinct handler/auth chains for business vs management /v1/status: %v vs %v", handlerNames(business), handlerNames(management))
	}
	pause := routes[[3]string{
		"business",
		"POST",
		"/v1/sandboxes/:id/pause",
	}]
	if len(pause.Handlers) == 0 {
		t.Fatalf("missing pause route: %+v", pause)
	}
	terminal := pause.Handlers[len(pause.Handlers)-1]
	const wantHandler = "(*github.com/woxQAQ/haven/internal/api.Services).pauseSandbox"
	if terminal.Function != wantHandler {
		t.Fatalf("pause handler = %s, want %s", terminal.Function, wantHandler)
	}
	const pauseMethod = "(*github.com/woxQAQ/haven/internal/sandbox.Service).Pause"
	if !reaches(r.Functions, terminal.Function, pauseMethod) {
		t.Fatalf("pause handler %s cannot reach %s in analyzed call graph", terminal.Function, pauseMethod)
	}
	for caller, fn := range r.Functions {
		for _, call := range fn.Calls {
			for _, target := range call.Targets {
				if local, ok := r.Functions[target]; ok && !slices.Contains(local.Callers, caller) {
					t.Fatalf("missing caller %s for %s", caller, target)
				}
			}
		}
	}
}

func handlerNames(entry route) []string {
	out := make([]string, len(entry.Handlers))
	for i, h := range entry.Handlers {
		out[i] = h.Function
	}
	return out
}

func reaches(functions map[string]function, start, target string) bool {
	seen := map[string]bool{
		start: true,
	}
	queue := []string{
		start,
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur == target {
			return true
		}
		fn, ok := functions[cur]
		if !ok {
			continue
		}
		for _, call := range fn.Calls {
			for _, next := range call.Targets {
				if !seen[next] {
					seen[next] = true
					queue = append(queue, next)
				}
			}
		}
	}
	return false
}
