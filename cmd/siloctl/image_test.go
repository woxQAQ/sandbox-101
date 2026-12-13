package main

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/woxQAQ/silo/types"
)

func importSocket(t *testing.T, want types.ImageImport) string {
	t.Helper()
	socket := filepath.Join(t.TempDir(), "s.sock")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req types.ManagementRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
			}
			if req.Action != types.ManagementActionImport || req.Import == nil || *req.Import != want {
				t.Errorf("unexpected action %q or import %+v", req.Action, req.Import)
			}
			_, _ = io.WriteString(w, `{}`)
		}),
	}
	go func() {
		_ = server.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = server.Close()
	})
	return socket
}

func TestImageImportArchiveOverManagementSocket(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	socket := importSocket(t, types.ImageImport{
		Reference: "guest:v1",
		Archive:   filepath.Join(dir, "guest.tar.gz"),
	})
	if err := os.WriteFile("guest.tar.gz", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var output strings.Builder
	args := []string{"image", "import", "guest:v1", "./guest.tar.gz", "--socket", socket}
	if err := runWithOutput(args, &output); err != nil || strings.TrimSpace(output.String()) != "{}" {
		t.Fatalf("image import returned %q, %v", output.String(), err)
	}
	if err := runWithOutput([]string{"image", "import", "guest:v1", ".", "--socket", socket}, io.Discard); err == nil {
		t.Fatal("directory import accepted")
	}
}

func TestImageImportOCILayoutOverManagementSocket(t *testing.T) {
	want := types.ImageImport{
		Layout:   "/tmp/oci",
		Digest:   "sha256:abc",
		MaxFiles: 50,
	}
	socket := importSocket(t, want)
	args := []string{
		"--socket",
		socket,
		"image",
		"import",
		"--oci-layout",
		want.Layout,
		"--digest",
		want.Digest,
		"--max-files",
		"50",
	}
	var output strings.Builder
	if err := runWithOutput(args, &output); err != nil || strings.TrimSpace(output.String()) != "{}" {
		t.Fatalf("image import oci layout returned %q, %v", output.String(), err)
	}
}

func TestImageCommandBoundary(t *testing.T) {
	var groupHelp strings.Builder
	if err := runWithOutput([]string{"image", "--help"}, &groupHelp); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(groupHelp.String(), "siloctl image <command>") || !slices.Equal(helpFlagNames(groupHelp.String()), []string{"--config", "--socket"}) {
		t.Fatalf("unexpected image --help:\n%s", groupHelp.String())
	}

	var leafHelp strings.Builder
	if err := runWithOutput([]string{"image", "import", "--help"}, &leafHelp); err != nil {
		t.Fatal(err)
	}
	wantFlags := []string{
		"--config",
		"--digest",
		"--materialization",
		"--max-bytes",
		"--max-files",
		"--oci-layout",
		"--socket",
	}
	if !strings.Contains(leafHelp.String(), "siloctl image import [<name[:tag]> <archive>]") || !slices.Equal(helpFlagNames(leafHelp.String()), wantFlags) {
		t.Fatalf("unexpected image import --help:\n%s", leafHelp.String())
	}

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"admin", "status"}, `unknown command "admin" for "siloctl"`},
		{[]string{"image", "import", "guest", "guest.tar", "--oci-layout", "layout"}, "not both"},
		{[]string{"image", "import", "guest", "guest.tar", "--dry-run"}, "unknown flag: --dry-run"},
		{[]string{"image", "gc"}, `unknown command "gc" for "siloctl image"`},
		{[]string{"image", "import", "guest"}, "usage: siloctl image import"},
		{[]string{"image", "import"}, "requires either"},
	} {
		if err := runWithOutput(tc.args, io.Discard); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v returned %v, want %q", tc.args, err, tc.want)
		}
	}
}

func helpFlagNames(help string) []string {
	var names []string
	for _, line := range strings.Split(help, "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && strings.HasPrefix(fields[0], "--") {
			names = append(names, fields[0])
		}
	}
	return names
}
