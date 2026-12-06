//go:build linux

package loomnet

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/google/nftables/binaryutil"
	mdnetlink "github.com/mdlayher/netlink"
	"golang.org/x/sys/unix"

	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
)

func TestIPv4IntervalElementsCanonicalMerging(t *testing.T) {
	elems, err := ipv4IntervalElements([]string{
		"1.1.1.1/32",
		"1.1.1.2/32",
		"1.1.1.0/30",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Merged to [1.1.1.0, 1.1.1.3], requiring leading 0.0.0.0 end sentinel,
	// start 1.1.1.0, and exclusive end 1.1.1.4.
	if len(elems) != 3 {
		t.Fatalf("expected 3 interval elements, got %d: %+v", len(elems), elems)
	}
	if !elems[0].IntervalEnd || !bytes.Equal(elems[0].Key, []byte{
		0,
		0,
		0,
		0,
	}) {
		t.Fatalf("unexpected leading sentinel: %+v", elems[0])
	}
	if elems[1].IntervalEnd || !bytes.Equal(elems[1].Key, []byte{
		1,
		1,
		1,
		0,
	}) {
		t.Fatalf("unexpected start element: %+v", elems[1])
	}
	if !elems[2].IntervalEnd || !bytes.Equal(elems[2].Key, []byte{
		1,
		1,
		1,
		4,
	}) {
		t.Fatalf("unexpected end element: %+v", elems[2])
	}

	allElems, err := ipv4IntervalElements([]string{
		"0.0.0.0/0",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(allElems) != 1 || allElems[0].IntervalEnd || !bytes.Equal(allElems[0].Key, []byte{
		0,
		0,
		0,
		0,
	}) {
		t.Fatalf("unexpected /0 interval elements: %+v", allElems)
	}

	deniedCIDRs := loomtypes.DirectDeniedCIDRs()
	deniedElems, err := ipv4IntervalElements(deniedCIDRs)
	if err != nil || len(deniedElems) < len(deniedCIDRs) {
		t.Fatalf("unexpected denied interval encoding: len=%d err=%v", len(deniedElems), err)
	}
}

func TestBuildPolicyBatchBaselineAndAllowedStructure(t *testing.T) {
	baseline, err := buildPolicyBatch(nil)
	if err != nil {
		t.Fatal(err)
	}
	// add table, del table, add table, 3 base chains, 2 loopback rules (input/output).
	var rules, sets int
	for _, msg := range baseline {
		switch msg.Header.Type {
		case nftMsgNewRule:
			rules++
		case nftMsgNewSet:
			sets++
		}
	}
	if sets != 0 || rules != 2 {
		t.Fatalf("baseline policy should install only loopback input/output rules, got sets=%d rules=%d", sets, rules)
	}

	policy := &loomtypes.NetworkPolicy{
		Version: 1,
		AllowedCIDRs: []string{
			"0.0.0.0/0",
		},
		MaxConnections: 256,
	}
	full, err := buildPolicyBatch(policy)
	if err != nil {
		t.Fatal(err)
	}
	rules, sets = 0, 0
	for _, msg := range full {
		switch msg.Header.Type {
		case nftMsgNewRule:
			rules++
		case nftMsgNewSet:
			sets++
		}
	}
	if sets != 3 || rules != 13 {
		t.Fatalf("unexpected policy batch shape: sets=%d rules=%d", sets, rules)
	}
}

func makeTestNFTMsg(t *testing.T, msgType mdnetlink.HeaderType, fam uint8, attrs []mdnetlink.Attribute) mdnetlink.Message {
	t.Helper()
	body, err := mdnetlink.MarshalAttributes(attrs)
	if err != nil {
		t.Fatal(err)
	}
	return mdnetlink.Message{
		Header: mdnetlink.Header{
			Type: msgType,
		},
		Data: append(nfgenHeader(fam, 0), body...),
	}
}

func TestHashRulesetSnapshotDetectsEnforcementChangesAndIgnoresHandles(t *testing.T) {
	build := func(handle uint64, chainUse, policy uint32, exprBytes []byte, extraRule bool) rawRulesetSnapshot {
		snap := rawRulesetSnapshot{
			Tables: []mdnetlink.Message{
				makeTestNFTMsg(t, nftMsgNewTable, unix.NFPROTO_INET, []mdnetlink.Attribute{
					{
						Type: unix.NFTA_TABLE_NAME,
						Data: []byte("engine_policy\x00"),
					},
					{
						Type: nftaTableHandle,
						Data: binaryutil.BigEndian.PutUint64(handle),
					},
					{
						Type: unix.NFTA_TABLE_USE,
						Data: binaryutil.BigEndian.PutUint32(chainUse),
					},
				}),
			},
			Chains: []mdnetlink.Message{
				makeTestNFTMsg(t, nftMsgNewChain, unix.NFPROTO_INET, []mdnetlink.Attribute{
					{
						Type: unix.NFTA_CHAIN_TABLE,
						Data: []byte("engine_policy\x00"),
					},
					{
						Type: unix.NFTA_CHAIN_NAME,
						Data: []byte("forward\x00"),
					},
					{
						Type: unix.NFTA_CHAIN_HANDLE,
						Data: binaryutil.BigEndian.PutUint64(handle + 1),
					},
					{
						Type: unix.NFTA_CHAIN_USE,
						Data: binaryutil.BigEndian.PutUint32(chainUse),
					},
					{
						Type: unix.NFTA_CHAIN_POLICY,
						Data: binaryutil.BigEndian.PutUint32(policy),
					},
				}),
			},
			Rules: []mdnetlink.Message{
				makeTestNFTMsg(t, nftMsgNewRule, unix.NFPROTO_INET, []mdnetlink.Attribute{
					{
						Type: unix.NFTA_RULE_TABLE,
						Data: []byte("engine_policy\x00"),
					},
					{
						Type: unix.NFTA_RULE_CHAIN,
						Data: []byte("forward\x00"),
					},
					{
						Type: unix.NFTA_RULE_HANDLE,
						Data: binaryutil.BigEndian.PutUint64(handle + 2),
					},
					{
						Type: unix.NFTA_RULE_POSITION,
						Data: binaryutil.BigEndian.PutUint64(handle),
					},
					{
						Type: unix.NLA_F_NESTED | unix.NFTA_RULE_EXPRESSIONS,
						Data: exprBytes,
					},
				}),
			},
		}
		if extraRule {
			snap.Rules = append(snap.Rules, makeTestNFTMsg(t, nftMsgNewRule, unix.NFPROTO_INET, []mdnetlink.Attribute{
				{
					Type: unix.NFTA_RULE_TABLE,
					Data: []byte("engine_policy\x00"),
				},
				{
					Type: unix.NFTA_RULE_CHAIN,
					Data: []byte("forward\x00"),
				},
				{
					Type: unix.NLA_F_NESTED | unix.NFTA_RULE_EXPRESSIONS,
					Data: []byte{
						0xde,
						0xad,
						0xbe,
						0xef,
					},
				},
			}))
		}
		return snap
	}

	var exprA [4]byte
	binary.BigEndian.PutUint32(exprA[:], 256)
	var exprB [4]byte
	binary.BigEndian.PutUint32(exprB[:], 257)

	base, err := hashRulesetSnapshot(build(4, 1, 0, exprA[:], false))
	if err != nil {
		t.Fatal(err)
	}
	same, err := hashRulesetSnapshot(build(99, 7, 0, exprA[:], false))
	if err != nil || same != base {
		t.Fatalf("handle or use-count change altered ruleset hash: base=%s same=%s err=%v", base, same, err)
	}
	for name, mutated := range map[string]rawRulesetSnapshot{
		"chain policy": build(4, 1, 1, exprA[:], false),
		"expr payload": build(4, 1, 0, exprB[:], false),
		"added rule":   build(4, 1, 0, exprA[:], true),
		"unknown raw expr": build(4, 1, 0, []byte{
			1,
			2,
			3,
			4,
		}, false),
	} {
		got, err := hashRulesetSnapshot(mutated)
		if err != nil || got == base {
			t.Fatalf("%s mutation was not detected: got=%s err=%v", name, got, err)
		}
	}
	if _, err := hashRulesetSnapshot(rawRulesetSnapshot{}); err == nil {
		t.Fatal("accepted empty ruleset")
	}
}
