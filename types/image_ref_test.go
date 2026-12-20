package types

import (
	"strings"
	"testing"
)

func TestImageSourceIdentity(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	for input, key := range map[string]string{
		"alpine":                                      "docker.io/library/alpine:latest",
		"index.docker.io/alpine:latest":               "docker.io/library/alpine:latest",
		"registry-1.docker.io/team/api":               "docker.io/team/api:latest",
		"team/api:Release_1":                          "docker.io/team/api:Release_1",
		"REG.example:5443/team/a__b--c:dev@" + digest: "reg.example:5443/team/a__b--c@" + digest,
		"localhost:5000/test":                         "localhost:5000/test:latest",
		"[fd00::1]:443/api@" + digest:                 "[fd00::1]:443/api@" + digest,
	} {
		create, err := ParseSandboxImageSource(input)
		if err != nil || create.Kind != SandboxImageSourceRef || create.Ref.Canonical() != key {
			t.Fatalf("create %q: %+v, %v", input, create, err)
		}
		for _, value := range []string{input, key} {
			admin, err := ParseImportSource(value)
			if err != nil || admin.Kind != ImportSourceRef || admin.Ref.Canonical() != key {
				t.Fatalf("import %q: %+v, %v", value, admin, err)
			}
		}
	}
	local, err := ParseSandboxImageSource(digest)
	if err != nil || local.Kind != SandboxImageSourceDigest || local.Digest != digest {
		t.Fatalf("bare digest classified as remote: %+v, %v", local, err)
	}
}

func TestImageRequestTrustBoundaries(t *testing.T) {
	digest := "sha256:" + strings.Repeat("1", 64)
	for _, input := range []string{
		"",
		"/",
		"//host/path",
		"./image",
		"../image",
		"/tmp/../data",
		"c:\\image",
		"host/a/./b",
		"host/a/../b",
		"a//b",
		"https://reg.example/image",
		"user:pass@host/repo",
		"host/repo?q",
		"host/repo#x",
		"a%2fb",
		"reg..example/a",
		"reg.example:0/a",
		"host:65536/a",
		"host:port/a",
		"[::1]invalid/a",
		"[fe80::1%eth0]/a",
		"a:b:c",
		"repo:",
		"A/b",
		"repo/Name",
		"repo@",
		"repo@sha256:abc",
		"sha256:abc",
		"sha256:" + strings.Repeat("A", 64),
		"repo@" + digest + "@" + digest,
		"a\x00b",
		"a\nb",
		"a b",
		"repo:" + strings.Repeat("x", 129),
	} {
		src := SandboxSource{
			Kind: SandboxSourceImage,
			ID:   input,
		}
		req := ImportImageRequest{
			Reference: input,
		}
		if src.Validate() == nil || req.Validate() == nil {
			t.Errorf("accepted ambiguous image source %q", input)
		}
	}
	path := "/srv/images/base.tar.zst"
	admin := ImportImageRequest{
		Reference: path,
		Digest:    digest,
	}
	src := SandboxSource{
		Kind: SandboxSourceImage,
		ID:   path,
	}
	if admin.Validate() != nil || src.Validate() == nil {
		t.Fatal("only the local administrator may import a host archive")
	}
	admin.Digest = "sha256:bad"
	if admin.Validate() == nil {
		t.Fatal("invalid expected manifest digest accepted")
	}
	src.ID, admin.Reference, admin.Digest = digest, digest, ""
	if src.Validate() != nil || admin.Validate() == nil {
		t.Fatal("a bare digest can only select a local image")
	}
}
