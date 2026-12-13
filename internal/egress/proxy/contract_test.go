package proxy_test

import (
	"testing"

	"github.com/woxQAQ/silo/internal/egress"
	"github.com/woxQAQ/silo/internal/egress/egresstest"
	"github.com/woxQAQ/silo/internal/egress/proxy"
)

func TestProxyManagerContract(t *testing.T) {
	egresstest.RunPortalContract(t, func(t *testing.T) egress.Portal {
		t.Helper()
		m, err := proxy.New(proxy.Options{})
		if err != nil {
			t.Fatalf("proxy.New: %v", err)
		}
		return m
	})
}
