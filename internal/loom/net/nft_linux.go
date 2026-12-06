//go:build linux

package loomnet

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sort"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	mdnetlink "github.com/mdlayher/netlink"
	"golang.org/x/sys/unix"

	loomtypes "github.com/woxQAQ/haven/internal/loom/types"
)

const (
	hostAdmissionTable = "sandbox_engine"
	hostIfacesSet      = "active_ifaces"
	hostIPsSet         = "active_ips"

	vmNATTable    = "engine_vm"
	vmPolicyTable = "engine_policy"

	// Kernel nft_ct_keys values for inet-family IPv4 conntrack addresses.
	nftCTKeySrcIP uint32 = 19 // NFT_CT_SRC_IP
	nftCTKeyDstIP uint32 = 20 // NFT_CT_DST_IP

	// Kernel attributes added after golang.org/x/sys/unix's generated snapshot
	// (linux/netfilter/nf_tables.h).
	nftaTableHandle uint16 = 4  // NFTA_TABLE_HANDLE
	nftaSetHandle   uint16 = 16 // NFTA_SET_HANDLE

	ipCTDirOriginal uint8 = 0
	ipCTDirReply    uint8 = 1
)

var (
	guestIPv4 = net.IPv4(192, 168, 127, 2).To4()

	nfSubsysNFT = uint16(unix.NFNL_SUBSYS_NFTABLES) << 8

	nftMsgBatchBegin = mdnetlink.HeaderType((unix.NFNL_SUBSYS_NONE << 8) | unix.NFNL_MSG_BATCH_BEGIN)
	nftMsgBatchEnd   = mdnetlink.HeaderType((unix.NFNL_SUBSYS_NONE << 8) | unix.NFNL_MSG_BATCH_END)

	nftMsgNewTable   = mdnetlink.HeaderType(nfSubsysNFT | unix.NFT_MSG_NEWTABLE)
	nftMsgGetTable   = mdnetlink.HeaderType(nfSubsysNFT | unix.NFT_MSG_GETTABLE)
	nftMsgDelTable   = mdnetlink.HeaderType(nfSubsysNFT | unix.NFT_MSG_DELTABLE)
	nftMsgNewChain   = mdnetlink.HeaderType(nfSubsysNFT | unix.NFT_MSG_NEWCHAIN)
	nftMsgGetChain   = mdnetlink.HeaderType(nfSubsysNFT | unix.NFT_MSG_GETCHAIN)
	nftMsgNewRule    = mdnetlink.HeaderType(nfSubsysNFT | unix.NFT_MSG_NEWRULE)
	nftMsgGetRule    = mdnetlink.HeaderType(nfSubsysNFT | unix.NFT_MSG_GETRULE)
	nftMsgNewSet     = mdnetlink.HeaderType(nfSubsysNFT | unix.NFT_MSG_NEWSET)
	nftMsgGetSet     = mdnetlink.HeaderType(nfSubsysNFT | unix.NFT_MSG_GETSET)
	nftMsgNewSetElem = mdnetlink.HeaderType(nfSubsysNFT | unix.NFT_MSG_NEWSETELEM)
	nftMsgGetSetElem = mdnetlink.HeaderType(nfSubsysNFT | unix.NFT_MSG_GETSETELEM)
)

// ifNameKey encodes a Linux interface name into the fixed 16-byte IFNAMSIZ
// key layout used by nftables ifname sets and meta iifname/oifname matches.
func ifNameKey(name string) []byte {
	key := make([]byte, 16)
	copy(key, name)
	return key
}

func ipv4Key(raw string) ([]byte, error) {
	ip := net.ParseIP(raw).To4()
	if ip == nil {
		return nil, fmt.Errorf("invalid IPv4 address %q", raw)
	}
	return []byte(ip), nil
}

// checkHostAdmissionSets verifies via netlink that the host firewall table
// `inet sandbox_engine` exposes both `active_ifaces` and `active_ips`.
func checkHostAdmissionSets() error {
	conn, err := nftables.New()
	if err != nil {
		return fmt.Errorf("host nftables connection failed: %w", err)
	}
	table := &nftables.Table{
		Family: nftables.TableFamilyINet,
		Name:   hostAdmissionTable,
	}
	for _, setName := range []string{
		hostIfacesSet,
		hostIPsSet,
	} {
		set, err := conn.GetSetByName(table, setName)
		if err != nil || set == nil {
			return fmt.Errorf("host admission set %s missing: %v", setName, err)
		}
	}
	return nil
}

func hostAdmissionSetElem(present bool, setName string, key []byte) error {
	conn, err := nftables.New()
	if err != nil {
		return fmt.Errorf("host nftables connection failed: %w", err)
	}
	table := &nftables.Table{
		Family: nftables.TableFamilyINet,
		Name:   hostAdmissionTable,
	}
	set, err := conn.GetSetByName(table, setName)
	if err != nil {
		return fmt.Errorf("host admission set %s lookup failed: %w", setName, err)
	}
	elems, err := conn.GetSetElements(set)
	if err != nil {
		return fmt.Errorf("host admission set %s elements: %w", setName, err)
	}
	exists := false
	for _, elem := range elems {
		if bytes.Equal(elem.Key, key) {
			exists = true
			break
		}
	}
	if present == exists {
		return nil
	}
	target := []nftables.SetElement{
		{
			Key: key,
		},
	}
	if present {
		if err := conn.SetAddElements(set, target); err != nil {
			return err
		}
	} else {
		if err := conn.SetDeleteElements(set, target); err != nil {
			return err
		}
	}
	return conn.Flush()
}

// installNamespaceNAT configures the per-VM SNAT/DNAT table `ip engine_vm`
// inside nsFd using google/nftables over netlink.
func installNamespaceNAT(nsFd int, mappedIP string) error {
	mappedKey, err := ipv4Key(mappedIP)
	if err != nil {
		return err
	}
	conn, err := nftables.New(nftables.WithNetNSFd(nsFd))
	if err != nil {
		return fmt.Errorf("namespace nftables connection: %w", err)
	}
	table := conn.AddTable(&nftables.Table{
		Family: nftables.TableFamilyIPv4,
		Name:   vmNATTable,
	})
	accept := nftables.ChainPolicyAccept
	pre := conn.AddChain(&nftables.Chain{
		Name:     "pre",
		Table:    table,
		Type:     nftables.ChainTypeNAT,
		Hooknum:  nftables.ChainHookPrerouting,
		Priority: nftables.ChainPriorityNATDest,
		Policy:   &accept,
	})
	post := conn.AddChain(&nftables.Chain{
		Name:     "post",
		Table:    table,
		Type:     nftables.ChainTypeNAT,
		Hooknum:  nftables.ChainHookPostrouting,
		Priority: nftables.ChainPriorityNATSource,
		Policy:   &accept,
	})
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: pre,
		Exprs: []expr.Any{
			&expr.Meta{
				Key:      expr.MetaKeyIIFNAME,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     ifNameKey("uplink"),
			},
			&expr.Payload{
				DestRegister: 1,
				Base:         expr.PayloadBaseNetworkHeader,
				Offset:       16,
				Len:          4,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     mappedKey,
			},
			&expr.Immediate{
				Register: 1,
				Data:     guestIPv4,
			},
			&expr.NAT{
				Type:       expr.NATTypeDestNAT,
				Family:     unix.NFPROTO_IPV4,
				RegAddrMin: 1,
			},
		},
	})
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: post,
		Exprs: []expr.Any{
			&expr.Meta{
				Key:      expr.MetaKeyOIFNAME,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     ifNameKey("uplink"),
			},
			&expr.Payload{
				DestRegister: 1,
				Base:         expr.PayloadBaseNetworkHeader,
				Offset:       12,
				Len:          4,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     guestIPv4,
			},
			&expr.Immediate{
				Register: 1,
				Data:     mappedKey,
			},
			&expr.NAT{
				Type:       expr.NATTypeSourceNAT,
				Family:     unix.NFPROTO_IPV4,
				RegAddrMin: 1,
			},
		},
	})
	return conn.Flush()
}

type ipRange struct {
	start uint32
	end   uint32
}

// ipv4IntervalElements merges overlapping or adjacent IPv4 CIDRs and emits the
// canonical nftables half-open interval set elements expected by the kernel.
func ipv4IntervalElements(cidrs []string) ([]nftables.SetElement, error) {
	if len(cidrs) == 0 {
		return []nftables.SetElement{
			{
				Key: []byte{
					0,
					0,
					0,
					0,
				},
				IntervalEnd: true,
			},
		}, nil
	}
	ranges := make([]ipRange, 0, len(cidrs))
	for _, raw := range cidrs {
		prefix, err := netip.ParsePrefix(raw)
		if err != nil || !prefix.Addr().Is4() {
			return nil, fmt.Errorf("invalid IPv4 CIDR %q", raw)
		}
		prefix = prefix.Masked()
		addr4 := prefix.Addr().As4()
		start := binary.BigEndian.Uint32(addr4[:])
		var hostMask uint32
		if prefix.Bits() < 32 {
			hostMask = (uint32(1) << (32 - prefix.Bits())) - 1
		}
		ranges = append(ranges, ipRange{
			start: start,
			end:   start | hostMask,
		})
	}
	sort.Slice(ranges, func(i, j int) bool {
		if ranges[i].start != ranges[j].start {
			return ranges[i].start < ranges[j].start
		}
		return ranges[i].end < ranges[j].end
	})
	merged := ranges[:0]
	for _, r := range ranges {
		if len(merged) == 0 {
			merged = append(merged, r)
			continue
		}
		last := &merged[len(merged)-1]
		if uint64(r.start) <= uint64(last.end)+1 {
			if r.end > last.end {
				last.end = r.end
			}
			continue
		}
		merged = append(merged, r)
	}
	elems := make([]nftables.SetElement, 0, len(merged)*2+1)
	if merged[0].start > 0 {
		elems = append(elems, nftables.SetElement{
			Key: []byte{
				0,
				0,
				0,
				0,
			},
			IntervalEnd: true,
		})
	}
	put4 := func(v uint32) []byte {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], v)
		return b[:]
	}
	for _, r := range merged {
		elems = append(elems, nftables.SetElement{
			Key: put4(r.start),
		})
		if r.end < ^uint32(0) {
			elems = append(elems, nftables.SetElement{
				Key:         put4(r.end + 1),
				IntervalEnd: true,
			})
		}
	}
	return elems, nil
}

// nfgenHeader builds the 4-byte nfgenmsg header preceding every nfnetlink payload.
func nfgenHeader(family uint8, resID uint16) []byte {
	var b [4]byte
	b[0] = family
	b[1] = unix.NFNETLINK_V0
	binary.BigEndian.PutUint16(b[2:4], resID)
	return b[:]
}

func marshalStandardExpr(fam byte, e expr.Any) ([]byte, error) {
	return expr.Marshal(fam, e)
}

// marshalCTOriginalIP encodes an inet-family `ct original ip saddr/daddr`
// expression (`NFT_CT_SRC_IP` / `NFT_CT_DST_IP` with 1-byte NFTA_CT_DIRECTION).
func marshalCTOriginalIP(key, destReg uint32) ([]byte, error) {
	data, err := mdnetlink.MarshalAttributes([]mdnetlink.Attribute{
		{
			Type: unix.NFTA_CT_KEY,
			Data: binaryutil.BigEndian.PutUint32(key),
		},
		{
			Type: unix.NFTA_CT_DREG,
			Data: binaryutil.BigEndian.PutUint32(destReg),
		},
		{
			Type: unix.NFTA_CT_DIRECTION,
			Data: []byte{
				ipCTDirOriginal,
			},
		},
	})
	if err != nil {
		return nil, err
	}
	return mdnetlink.MarshalAttributes([]mdnetlink.Attribute{
		{
			Type: unix.NFTA_EXPR_NAME,
			Data: []byte("ct\x00"),
		},
		{
			Type: unix.NLA_F_NESTED | unix.NFTA_EXPR_DATA,
			Data: data,
		},
	})
}

type policyBatch struct {
	msgs []mdnetlink.Message
	err  error
}

func (b *policyBatch) add(msgType mdnetlink.HeaderType, flags mdnetlink.HeaderFlags, family uint8, attrs []mdnetlink.Attribute) {
	if b.err != nil {
		return
	}
	body, err := mdnetlink.MarshalAttributes(attrs)
	if err != nil {
		b.err = err
		return
	}
	b.msgs = append(b.msgs, mdnetlink.Message{
		Header: mdnetlink.Header{
			Type:  msgType,
			Flags: flags,
		},
		Data: append(nfgenHeader(family, 0), body...),
	})
}

func (b *policyBatch) addTable(name string) {
	b.add(
		nftMsgNewTable,
		mdnetlink.Request|mdnetlink.Acknowledge|mdnetlink.Create,
		unix.NFPROTO_INET,
		[]mdnetlink.Attribute{
			{
				Type: unix.NFTA_TABLE_NAME,
				Data: []byte(name + "\x00"),
			},
		},
	)
}

func (b *policyBatch) delTable(name string) {
	b.add(
		nftMsgDelTable,
		mdnetlink.Request|mdnetlink.Acknowledge,
		unix.NFPROTO_INET,
		[]mdnetlink.Attribute{
			{
				Type: unix.NFTA_TABLE_NAME,
				Data: []byte(name + "\x00"),
			},
		},
	)
}

func (b *policyBatch) addRegularChain(table, name string) {
	b.add(
		nftMsgNewChain,
		mdnetlink.Request|mdnetlink.Acknowledge|mdnetlink.Create,
		unix.NFPROTO_INET,
		[]mdnetlink.Attribute{
			{
				Type: unix.NFTA_CHAIN_TABLE,
				Data: []byte(table + "\x00"),
			},
			{
				Type: unix.NFTA_CHAIN_NAME,
				Data: []byte(name + "\x00"),
			},
		},
	)
}

func (b *policyBatch) addBaseDropChain(table, name string, hook uint32, priority int32) {
	if b.err != nil {
		return
	}
	hookAttr, err := mdnetlink.MarshalAttributes([]mdnetlink.Attribute{
		{
			Type: unix.NFTA_HOOK_HOOKNUM,
			Data: binaryutil.BigEndian.PutUint32(hook),
		},
		{
			Type: unix.NFTA_HOOK_PRIORITY,
			Data: binaryutil.BigEndian.PutUint32(uint32(priority)),
		},
	})
	if err != nil {
		b.err = err
		return
	}
	b.add(
		nftMsgNewChain,
		mdnetlink.Request|mdnetlink.Acknowledge|mdnetlink.Create,
		unix.NFPROTO_INET,
		[]mdnetlink.Attribute{
			{
				Type: unix.NFTA_CHAIN_TABLE,
				Data: []byte(table + "\x00"),
			},
			{
				Type: unix.NFTA_CHAIN_NAME,
				Data: []byte(name + "\x00"),
			},
			{
				Type: unix.NFTA_CHAIN_TYPE,
				Data: []byte("filter\x00"),
			},
			{
				Type: unix.NLA_F_NESTED | unix.NFTA_CHAIN_HOOK,
				Data: hookAttr,
			},
			{
				Type: unix.NFTA_CHAIN_POLICY,
				Data: binaryutil.BigEndian.PutUint32(uint32(nftables.ChainPolicyDrop)),
			},
		},
	)
}

func (b *policyBatch) addSet(table, name string, id, keyType, keyLen, flags uint32, elems []nftables.SetElement) {
	if b.err != nil {
		return
	}
	attrs := []mdnetlink.Attribute{
		{
			Type: unix.NFTA_SET_TABLE,
			Data: []byte(table + "\x00"),
		},
		{
			Type: unix.NFTA_SET_NAME,
			Data: []byte(name + "\x00"),
		},
		{
			Type: unix.NFTA_SET_ID,
			Data: binaryutil.BigEndian.PutUint32(id),
		},
		{
			Type: unix.NFTA_SET_KEY_TYPE,
			Data: binaryutil.BigEndian.PutUint32(keyType),
		},
		{
			Type: unix.NFTA_SET_KEY_LEN,
			Data: binaryutil.BigEndian.PutUint32(keyLen),
		},
	}
	if flags != 0 {
		attrs = append(attrs, mdnetlink.Attribute{
			Type: unix.NFTA_SET_FLAGS,
			Data: binaryutil.BigEndian.PutUint32(flags),
		})
	}
	b.add(
		nftMsgNewSet,
		mdnetlink.Request|mdnetlink.Acknowledge|mdnetlink.Create,
		unix.NFPROTO_INET,
		attrs,
	)
	if len(elems) == 0 || b.err != nil {
		return
	}
	elemAttrs := make([]mdnetlink.Attribute, 0, len(elems))
	for _, elem := range elems {
		keyData, err := mdnetlink.MarshalAttributes([]mdnetlink.Attribute{
			{
				Type: unix.NFTA_DATA_VALUE,
				Data: elem.Key,
			},
		})
		if err != nil {
			b.err = err
			return
		}
		item := []mdnetlink.Attribute{
			{
				Type: unix.NLA_F_NESTED | unix.NFTA_SET_ELEM_KEY,
				Data: keyData,
			},
		}
		if elem.IntervalEnd {
			item = append(item, mdnetlink.Attribute{
				Type: unix.NFTA_SET_ELEM_FLAGS,
				Data: binaryutil.BigEndian.PutUint32(unix.NFT_SET_ELEM_INTERVAL_END),
			})
		}
		encoded, err := mdnetlink.MarshalAttributes(item)
		if err != nil {
			b.err = err
			return
		}
		elemAttrs = append(elemAttrs, mdnetlink.Attribute{
			Type: unix.NLA_F_NESTED | unix.NFTA_LIST_ELEM,
			Data: encoded,
		})
	}
	listData, err := mdnetlink.MarshalAttributes(elemAttrs)
	if err != nil {
		b.err = err
		return
	}
	b.add(
		nftMsgNewSetElem,
		mdnetlink.Request|mdnetlink.Acknowledge|mdnetlink.Create,
		unix.NFPROTO_INET,
		[]mdnetlink.Attribute{
			{
				Type: unix.NFTA_SET_ELEM_LIST_TABLE,
				Data: []byte(table + "\x00"),
			},
			{
				Type: unix.NFTA_SET_ELEM_LIST_SET,
				Data: []byte(name + "\x00"),
			},
			{
				Type: unix.NFTA_SET_ELEM_LIST_SET_ID,
				Data: binaryutil.BigEndian.PutUint32(id),
			},
			{
				Type: unix.NLA_F_NESTED | unix.NFTA_SET_ELEM_LIST_ELEMENTS,
				Data: listData,
			},
		},
	)
}

func (b *policyBatch) addRuleRaw(table, chain string, rawExprs [][]byte) {
	if b.err != nil {
		return
	}
	exprAttrs := make([]mdnetlink.Attribute, len(rawExprs))
	for i, raw := range rawExprs {
		exprAttrs[i] = mdnetlink.Attribute{
			Type: unix.NLA_F_NESTED | unix.NFTA_LIST_ELEM,
			Data: raw,
		}
	}
	listData, err := mdnetlink.MarshalAttributes(exprAttrs)
	if err != nil {
		b.err = err
		return
	}
	b.add(
		nftMsgNewRule,
		mdnetlink.Request|mdnetlink.Acknowledge|mdnetlink.Create|unix.NLM_F_APPEND,
		unix.NFPROTO_INET,
		[]mdnetlink.Attribute{
			{
				Type: unix.NFTA_RULE_TABLE,
				Data: []byte(table + "\x00"),
			},
			{
				Type: unix.NFTA_RULE_CHAIN,
				Data: []byte(chain + "\x00"),
			},
			{
				Type: unix.NLA_F_NESTED | unix.NFTA_RULE_EXPRESSIONS,
				Data: listData,
			},
		},
	)
}

func encodeExprs(items ...any) ([][]byte, error) {
	out := make([][]byte, 0, len(items))
	for _, item := range items {
		switch v := item.(type) {
		case []byte:
			out = append(out, v)
		case expr.Any:
			b, err := marshalStandardExpr(unix.NFPROTO_INET, v)
			if err != nil {
				return nil, err
			}
			out = append(out, b)
		default:
			return nil, fmt.Errorf("unsupported nftables expression item %T", item)
		}
	}
	return out, nil
}

// buildPolicyBatch constructs the atomic netlink batch that replaces
// `table inet engine_policy` without ever dropping the default-drop boundary.
func buildPolicyBatch(p *loomtypes.NetworkPolicy) ([]mdnetlink.Message, error) {
	var b policyBatch
	// Add non-exclusively then delete so the same atomic transaction works
	// whether or not `engine_policy` already exists, without touching other tables.
	b.addTable(vmPolicyTable)
	b.delTable(vmPolicyTable)
	b.addTable(vmPolicyTable)

	if p != nil {
		allowedElems, err := ipv4IntervalElements(p.AllowedCIDRs)
		if err != nil {
			return nil, err
		}
		deniedElems, err := ipv4IntervalElements(loomtypes.DirectDeniedCIDRs())
		if err != nil {
			return nil, err
		}
		b.addSet(vmPolicyTable, "allowed", 1, 7 /* ipv4_addr */, 4, unix.NFT_SET_INTERVAL, allowedElems)
		b.addSet(vmPolicyTable, "denied", 2, 7 /* ipv4_addr */, 4, unix.NFT_SET_INTERVAL, deniedElems)
		b.addSet(vmPolicyTable, "allowed_protos", 3, 12 /* inet_proto */, 1, unix.NFT_SET_CONSTANT, []nftables.SetElement{
			{
				Key: []byte{
					unix.IPPROTO_ICMP,
				},
			},
			{
				Key: []byte{
					unix.IPPROTO_TCP,
				},
			},
			{
				Key: []byte{
					unix.IPPROTO_UDP,
				},
			},
		})
		b.addRegularChain(vmPolicyTable, "egress")
		b.addRegularChain(vmPolicyTable, "budget")
	}

	b.addBaseDropChain(vmPolicyTable, "forward", unix.NF_INET_FORWARD, 0)
	b.addBaseDropChain(vmPolicyTable, "output", unix.NF_INET_LOCAL_OUT, 0)
	b.addBaseDropChain(vmPolicyTable, "input", unix.NF_INET_LOCAL_IN, 0)

	addRule := func(chain string, items ...any) error {
		raw, err := encodeExprs(items...)
		if err != nil {
			return err
		}
		b.addRuleRaw(vmPolicyTable, chain, raw)
		return b.err
	}

	if p != nil {
		// chain egress:
		//  ip daddr @denied drop
		if err := addRule("egress",
			&expr.Meta{
				Key:      expr.MetaKeyNFPROTO,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data: []byte{
					unix.NFPROTO_IPV4,
				},
			},
			&expr.Payload{
				DestRegister: 1,
				Base:         expr.PayloadBaseNetworkHeader,
				Offset:       16,
				Len:          4,
			},
			&expr.Lookup{
				SourceRegister: 1,
				SetName:        "denied",
				SetID:          2,
			},
			&expr.Verdict{
				Kind: expr.VerdictDrop,
			},
		); err != nil {
			return nil, err
		}
		//  ip daddr != @allowed drop
		if err := addRule("egress",
			&expr.Meta{
				Key:      expr.MetaKeyNFPROTO,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data: []byte{
					unix.NFPROTO_IPV4,
				},
			},
			&expr.Payload{
				DestRegister: 1,
				Base:         expr.PayloadBaseNetworkHeader,
				Offset:       16,
				Len:          4,
			},
			&expr.Lookup{
				SourceRegister: 1,
				SetName:        "allowed",
				SetID:          1,
				Invert:         true,
			},
			&expr.Verdict{
				Kind: expr.VerdictDrop,
			},
		); err != nil {
			return nil, err
		}
		//  meta l4proto != { tcp, udp, icmp } drop
		if err := addRule("egress",
			&expr.Meta{
				Key:      expr.MetaKeyL4PROTO,
				Register: 1,
			},
			&expr.Lookup{
				SourceRegister: 1,
				SetName:        "allowed_protos",
				SetID:          3,
				Invert:         true,
			},
			&expr.Verdict{
				Kind: expr.VerdictDrop,
			},
		); err != nil {
			return nil, err
		}
		//  jump budget
		if err := addRule("egress",
			&expr.Verdict{
				Kind:  expr.VerdictJump,
				Chain: "budget",
			},
		); err != nil {
			return nil, err
		}

		// chain budget (shared across egress and reply):
		//  ct count over <MaxConnections> drop
		if err := addRule("budget",
			&expr.Connlimit{
				Count: uint32(p.MaxConnections),
				Flags: expr.NFT_CONNLIMIT_F_INV,
			},
			&expr.Verdict{
				Kind: expr.VerdictDrop,
			},
		); err != nil {
			return nil, err
		}
		//  ct state { new, established, related } accept
		validStates := binaryutil.NativeEndian.PutUint32(
			expr.CtStateBitNEW | expr.CtStateBitESTABLISHED | expr.CtStateBitRELATED,
		)
		zero32 := binaryutil.NativeEndian.PutUint32(0)
		if err := addRule("budget",
			&expr.Ct{
				Key:      expr.CtKeySTATE,
				Register: 1,
			},
			&expr.Bitwise{
				SourceRegister: 1,
				DestRegister:   1,
				Len:            4,
				Mask:           validStates,
				Xor:            zero32,
			},
			&expr.Cmp{
				Op:       expr.CmpOpNeq,
				Register: 1,
				Data:     zero32,
			},
			&expr.Verdict{
				Kind: expr.VerdictAccept,
			},
		); err != nil {
			return nil, err
		}

		// chain forward:
		//  meta nfproto != ipv4 drop
		if err := addRule("forward",
			&expr.Meta{
				Key:      expr.MetaKeyNFPROTO,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpNeq,
				Register: 1,
				Data: []byte{
					unix.NFPROTO_IPV4,
				},
			},
			&expr.Verdict{
				Kind: expr.VerdictDrop,
			},
		); err != nil {
			return nil, err
		}
		//  ct state invalid drop
		invalidState := binaryutil.NativeEndian.PutUint32(expr.CtStateBitINVALID)
		if err := addRule("forward",
			&expr.Ct{
				Key:      expr.CtKeySTATE,
				Register: 1,
			},
			&expr.Bitwise{
				SourceRegister: 1,
				DestRegister:   1,
				Len:            4,
				Mask:           invalidState,
				Xor:            zero32,
			},
			&expr.Cmp{
				Op:       expr.CmpOpNeq,
				Register: 1,
				Data:     zero32,
			},
			&expr.Verdict{
				Kind: expr.VerdictDrop,
			},
		); err != nil {
			return nil, err
		}
		//  iifname "tap0" oifname "uplink" ip saddr 192.168.127.2 jump egress
		if err := addRule("forward",
			&expr.Meta{
				Key:      expr.MetaKeyIIFNAME,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     ifNameKey("tap0"),
			},
			&expr.Meta{
				Key:      expr.MetaKeyOIFNAME,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     ifNameKey("uplink"),
			},
			&expr.Meta{
				Key:      expr.MetaKeyNFPROTO,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data: []byte{
					unix.NFPROTO_IPV4,
				},
			},
			&expr.Payload{
				DestRegister: 1,
				Base:         expr.PayloadBaseNetworkHeader,
				Offset:       12,
				Len:          4,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     guestIPv4,
			},
			&expr.Verdict{
				Kind:  expr.VerdictJump,
				Chain: "egress",
			},
		); err != nil {
			return nil, err
		}

		ctOrigSrc, err := marshalCTOriginalIP(nftCTKeySrcIP, 1)
		if err != nil {
			return nil, err
		}
		ctOrigDst, err := marshalCTOriginalIP(nftCTKeyDstIP, 1)
		if err != nil {
			return nil, err
		}
		estRel := binaryutil.NativeEndian.PutUint32(expr.CtStateBitESTABLISHED | expr.CtStateBitRELATED)

		//  iifname "uplink" oifname "tap0" ip daddr 192.168.127.2 ct direction reply
		//    ct state { established, related } ct original ip saddr 192.168.127.2
		//    ct original ip daddr @denied drop
		if err := addRule("forward",
			&expr.Meta{
				Key:      expr.MetaKeyIIFNAME,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     ifNameKey("uplink"),
			},
			&expr.Meta{
				Key:      expr.MetaKeyOIFNAME,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     ifNameKey("tap0"),
			},
			&expr.Meta{
				Key:      expr.MetaKeyNFPROTO,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data: []byte{
					unix.NFPROTO_IPV4,
				},
			},
			&expr.Payload{
				DestRegister: 1,
				Base:         expr.PayloadBaseNetworkHeader,
				Offset:       16,
				Len:          4,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     guestIPv4,
			},
			&expr.Ct{
				Key:      expr.CtKeyDIRECTION,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data: []byte{
					ipCTDirReply,
				},
			},
			&expr.Ct{
				Key:      expr.CtKeySTATE,
				Register: 1,
			},
			&expr.Bitwise{
				SourceRegister: 1,
				DestRegister:   1,
				Len:            4,
				Mask:           estRel,
				Xor:            zero32,
			},
			&expr.Cmp{
				Op:       expr.CmpOpNeq,
				Register: 1,
				Data:     zero32,
			},
			ctOrigSrc,
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     guestIPv4,
			},
			ctOrigDst,
			&expr.Lookup{
				SourceRegister: 1,
				SetName:        "denied",
				SetID:          2,
			},
			&expr.Verdict{
				Kind: expr.VerdictDrop,
			},
		); err != nil {
			return nil, err
		}

		//  iifname "uplink" oifname "tap0" ip daddr 192.168.127.2 ct direction reply
		//    ct state { established, related } ct original ip saddr 192.168.127.2
		//    ct original ip daddr @allowed meta l4proto { tcp, udp, icmp } jump budget
		if err := addRule("forward",
			&expr.Meta{
				Key:      expr.MetaKeyIIFNAME,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     ifNameKey("uplink"),
			},
			&expr.Meta{
				Key:      expr.MetaKeyOIFNAME,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     ifNameKey("tap0"),
			},
			&expr.Meta{
				Key:      expr.MetaKeyNFPROTO,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data: []byte{
					unix.NFPROTO_IPV4,
				},
			},
			&expr.Payload{
				DestRegister: 1,
				Base:         expr.PayloadBaseNetworkHeader,
				Offset:       16,
				Len:          4,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     guestIPv4,
			},
			&expr.Ct{
				Key:      expr.CtKeyDIRECTION,
				Register: 1,
			},
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data: []byte{
					ipCTDirReply,
				},
			},
			&expr.Ct{
				Key:      expr.CtKeySTATE,
				Register: 1,
			},
			&expr.Bitwise{
				SourceRegister: 1,
				DestRegister:   1,
				Len:            4,
				Mask:           estRel,
				Xor:            zero32,
			},
			&expr.Cmp{
				Op:       expr.CmpOpNeq,
				Register: 1,
				Data:     zero32,
			},
			ctOrigSrc,
			&expr.Cmp{
				Op:       expr.CmpOpEq,
				Register: 1,
				Data:     guestIPv4,
			},
			ctOrigDst,
			&expr.Lookup{
				SourceRegister: 1,
				SetName:        "allowed",
				SetID:          1,
			},
			&expr.Meta{
				Key:      expr.MetaKeyL4PROTO,
				Register: 1,
			},
			&expr.Lookup{
				SourceRegister: 1,
				SetName:        "allowed_protos",
				SetID:          3,
			},
			&expr.Verdict{
				Kind:  expr.VerdictJump,
				Chain: "budget",
			},
		); err != nil {
			return nil, err
		}
	}

	// chain output: oifname "lo" accept
	if err := addRule("output",
		&expr.Meta{
			Key:      expr.MetaKeyOIFNAME,
			Register: 1,
		},
		&expr.Cmp{
			Op:       expr.CmpOpEq,
			Register: 1,
			Data:     ifNameKey("lo"),
		},
		&expr.Verdict{
			Kind: expr.VerdictAccept,
		},
	); err != nil {
		return nil, err
	}
	// chain input: iifname "lo" accept
	if err := addRule("input",
		&expr.Meta{
			Key:      expr.MetaKeyIIFNAME,
			Register: 1,
		},
		&expr.Cmp{
			Op:       expr.CmpOpEq,
			Register: 1,
			Data:     ifNameKey("lo"),
		},
		&expr.Verdict{
			Kind: expr.VerdictAccept,
		},
	); err != nil {
		return nil, err
	}
	if b.err != nil {
		return nil, b.err
	}
	return b.msgs, nil
}

func installNamespacePolicy(nsFd int, p *loomtypes.NetworkPolicy) error {
	body, err := buildPolicyBatch(p)
	if err != nil {
		return err
	}
	conn, err := mdnetlink.Dial(unix.NETLINK_NETFILTER, &mdnetlink.Config{
		NetNS: nsFd,
	})
	if err != nil {
		return fmt.Errorf("dial namespace nfnetlink: %w", err)
	}
	defer func() {
		_ = conn.Close()
	}()
	return executeNFTBatch(conn, body)
}

func executeNFTBatch(conn *mdnetlink.Conn, body []mdnetlink.Message) error {
	batch := make([]mdnetlink.Message, 0, len(body)+2)
	batch = append(batch, mdnetlink.Message{
		Header: mdnetlink.Header{
			Type:  nftMsgBatchBegin,
			Flags: mdnetlink.Request,
		},
		Data: nfgenHeader(unix.AF_UNSPEC, unix.NFNL_SUBSYS_NFTABLES),
	})
	batch = append(batch, body...)
	batch = append(batch, mdnetlink.Message{
		Header: mdnetlink.Header{
			Type:  nftMsgBatchEnd,
			Flags: mdnetlink.Request,
		},
		Data: nfgenHeader(unix.AF_UNSPEC, unix.NFNL_SUBSYS_NFTABLES),
	})
	sent, err := conn.SendMessages(batch)
	if err != nil {
		return fmt.Errorf("send nftables batch: %w", err)
	}
	// Every message in body requested Acknowledge. Read replies until the last
	// body sequence is acknowledged or any kernel error is returned.
	expectedAcks := 0
	for _, m := range sent {
		if m.Header.Flags&mdnetlink.Acknowledge != 0 {
			expectedAcks++
		}
	}
	seenAcks := 0
	for seenAcks < expectedAcks {
		replies, err := conn.Receive()
		if err != nil {
			return fmt.Errorf("nftables batch commit failed: %w", err)
		}
		for _, r := range replies {
			if r.Header.Type == mdnetlink.Error {
				if len(r.Data) >= 4 {
					errno := int32(binary.NativeEndian.Uint32(r.Data[:4]))
					if errno != 0 {
						return fmt.Errorf("nftables batch rejected: %w", unix.Errno(-errno))
					}
				}
				seenAcks++
			}
		}
	}
	return nil
}

// canonicalAttr strips kernel-assigned dynamic identifiers while preserving
// every enforcement attribute verbatim, including expression types unknown to
// high-level wrappers.
type canonicalAttr struct {
	Type uint16
	Data []byte
}

func decodeFilteredAttrs(raw []byte, dropTypes map[uint16]bool) ([]canonicalAttr, error) {
	ad, err := mdnetlink.NewAttributeDecoder(raw)
	if err != nil {
		return nil, err
	}
	ad.ByteOrder = binary.BigEndian
	var attrs []canonicalAttr
	for ad.Next() {
		t := ad.Type()
		if dropTypes[t] {
			continue
		}
		val := append([]byte(nil), ad.Bytes()...)
		attrs = append(attrs, canonicalAttr{
			Type: t,
			Data: val,
		})
	}
	if err := ad.Err(); err != nil {
		return nil, err
	}
	sort.Slice(attrs, func(i, j int) bool {
		if attrs[i].Type != attrs[j].Type {
			return attrs[i].Type < attrs[j].Type
		}
		return bytes.Compare(attrs[i].Data, attrs[j].Data) < 0
	})
	return attrs, nil
}

func encodeCanonicalAttrs(attrs []canonicalAttr) []byte {
	var buf bytes.Buffer
	var hdr [6]byte
	for _, a := range attrs {
		binary.BigEndian.PutUint16(hdr[0:2], a.Type)
		binary.BigEndian.PutUint32(hdr[2:6], uint32(len(a.Data)))
		buf.Write(hdr[:])
		buf.Write(a.Data)
	}
	return buf.Bytes()
}

type rawRulesetSnapshot struct {
	Tables   []mdnetlink.Message
	Chains   []mdnetlink.Message
	Sets     []mdnetlink.Message
	SetElems map[string][]mdnetlink.Message
	Rules    []mdnetlink.Message
}

func dumpNFTMessages(conn *mdnetlink.Conn, msgType mdnetlink.HeaderType, family uint8, attrs []mdnetlink.Attribute) ([]mdnetlink.Message, error) {
	var body []byte
	if len(attrs) > 0 {
		var err error
		body, err = mdnetlink.MarshalAttributes(attrs)
		if err != nil {
			return nil, err
		}
	}
	req := mdnetlink.Message{
		Header: mdnetlink.Header{
			Type:  msgType,
			Flags: mdnetlink.Request | mdnetlink.Dump,
		},
		Data: append(nfgenHeader(family, 0), body...),
	}
	return conn.Execute(req)
}

func dumpNamespaceRuleset(nsFd int) (rawRulesetSnapshot, error) {
	conn, err := mdnetlink.Dial(unix.NETLINK_NETFILTER, &mdnetlink.Config{
		NetNS: nsFd,
	})
	if err != nil {
		return rawRulesetSnapshot{}, fmt.Errorf("dial namespace nfnetlink: %w", err)
	}
	defer func() {
		_ = conn.Close()
	}()
	var snap rawRulesetSnapshot
	if snap.Tables, err = dumpNFTMessages(conn, nftMsgGetTable, unix.AF_UNSPEC, nil); err != nil {
		return snap, fmt.Errorf("dump nft tables: %w", err)
	}
	if snap.Chains, err = dumpNFTMessages(conn, nftMsgGetChain, unix.AF_UNSPEC, nil); err != nil {
		return snap, fmt.Errorf("dump nft chains: %w", err)
	}
	if snap.Sets, err = dumpNFTMessages(conn, nftMsgGetSet, unix.AF_UNSPEC, nil); err != nil {
		return snap, fmt.Errorf("dump nft sets: %w", err)
	}
	snap.SetElems = make(map[string][]mdnetlink.Message, len(snap.Sets))
	for _, setMsg := range snap.Sets {
		if len(setMsg.Data) < 4 {
			return snap, errors.New("truncated nft set message")
		}
		fam := setMsg.Data[0]
		tableName, setName, err := extractSetIdentity(setMsg.Data[4:])
		if err != nil {
			return snap, err
		}
		elems, err := dumpNFTMessages(conn, nftMsgGetSetElem, fam, []mdnetlink.Attribute{
			{
				Type: unix.NFTA_SET_ELEM_LIST_TABLE,
				Data: []byte(tableName + "\x00"),
			},
			{
				Type: unix.NFTA_SET_ELEM_LIST_SET,
				Data: []byte(setName + "\x00"),
			},
		})
		if err != nil {
			return snap, fmt.Errorf("dump nft set elements %s/%s: %w", tableName, setName, err)
		}
		key := fmt.Sprintf("%d:%s:%s", fam, tableName, setName)
		snap.SetElems[key] = elems
	}
	if snap.Rules, err = dumpNFTMessages(conn, nftMsgGetRule, unix.AF_UNSPEC, nil); err != nil {
		return snap, fmt.Errorf("dump nft rules: %w", err)
	}
	return snap, nil
}

func extractSetIdentity(raw []byte) (table, name string, err error) {
	ad, err := mdnetlink.NewAttributeDecoder(raw)
	if err != nil {
		return "", "", err
	}
	for ad.Next() {
		switch ad.Type() {
		case unix.NFTA_SET_TABLE:
			table = ad.String()
		case unix.NFTA_SET_NAME:
			name = ad.String()
		}
	}
	if err := ad.Err(); err != nil {
		return "", "", err
	}
	if table == "" || name == "" {
		return "", "", errors.New("nft set missing table or name")
	}
	return table, name, nil
}

func extractRuleChainKey(msg mdnetlink.Message) (string, error) {
	if len(msg.Data) < 4 {
		return "", errors.New("truncated nft rule message")
	}
	ad, err := mdnetlink.NewAttributeDecoder(msg.Data[4:])
	if err != nil {
		return "", err
	}
	var table, chain string
	for ad.Next() {
		switch ad.Type() {
		case unix.NFTA_RULE_TABLE:
			table = ad.String()
		case unix.NFTA_RULE_CHAIN:
			chain = ad.String()
		}
	}
	if err := ad.Err(); err != nil {
		return "", err
	}
	return fmt.Sprintf("%d:%s:%s", msg.Data[0], table, chain), nil
}

var (
	dropTableAttrs = map[uint16]bool{
		nftaTableHandle:     true,
		unix.NFTA_TABLE_USE: true,
	}
	dropChainAttrs = map[uint16]bool{
		unix.NFTA_CHAIN_HANDLE: true,
		unix.NFTA_CHAIN_USE:    true,
	}
	dropSetAttrs = map[uint16]bool{
		nftaSetHandle:      true,
		unix.NFTA_SET_ID:   true,
		unix.NFTA_SET_DESC: true,
	}
	dropRuleAttrs = map[uint16]bool{
		unix.NFTA_RULE_HANDLE:   true,
		unix.NFTA_RULE_POSITION: true,
		unix.NFTA_RULE_ID:       true,
	}
)

// hashRulesetSnapshot computes a deterministic SHA-256 fingerprint over the
// entire kernel nftables ruleset from raw netlink messages. Only kernel
// allocation handles and reference counts are ignored; rule order within each
// chain, chain hooks/priorities/policies, set definitions/elements, and every
// raw rule expression byte (including expressions unknown to high-level
// libraries) contribute to the hash.
func hashRulesetSnapshot(snap rawRulesetSnapshot) (string, error) {
	if len(snap.Tables) == 0 {
		return "", errors.New("namespace nft ruleset is empty")
	}
	h := sha256.New()
	writeSection := func(tag string, items [][]byte) {
		sort.Slice(items, func(i, j int) bool {
			return bytes.Compare(items[i], items[j]) < 0
		})
		_, _ = fmt.Fprintf(h, "%s:%d\n", tag, len(items))
		var n [4]byte
		for _, item := range items {
			binary.BigEndian.PutUint32(n[:], uint32(len(item)))
			h.Write(n[:])
			h.Write(item)
		}
	}
	encodeMsgs := func(msgs []mdnetlink.Message, drop map[uint16]bool) ([][]byte, error) {
		out := make([][]byte, 0, len(msgs))
		for _, m := range msgs {
			if len(m.Data) < 4 {
				return nil, errors.New("truncated nfnetlink message")
			}
			attrs, err := decodeFilteredAttrs(m.Data[4:], drop)
			if err != nil {
				return nil, err
			}
			rec := append([]byte{
				m.Data[0],
			}, encodeCanonicalAttrs(attrs)...)
			out = append(out, rec)
		}
		return out, nil
	}

	tables, err := encodeMsgs(snap.Tables, dropTableAttrs)
	if err != nil {
		return "", err
	}
	writeSection("tables", tables)

	chains, err := encodeMsgs(snap.Chains, dropChainAttrs)
	if err != nil {
		return "", err
	}
	writeSection("chains", chains)

	sets, err := encodeMsgs(snap.Sets, dropSetAttrs)
	if err != nil {
		return "", err
	}
	writeSection("sets", sets)

	elemKeys := make([]string, 0, len(snap.SetElems))
	for k := range snap.SetElems {
		elemKeys = append(elemKeys, k)
	}
	sort.Strings(elemKeys)
	for _, key := range elemKeys {
		var elems [][]byte
		for _, msg := range snap.SetElems[key] {
			if len(msg.Data) < 4 {
				return "", errors.New("truncated nft set element message")
			}
			ad, err := mdnetlink.NewAttributeDecoder(msg.Data[4:])
			if err != nil {
				return "", err
			}
			for ad.Next() {
				if ad.Type() != unix.NFTA_SET_ELEM_LIST_ELEMENTS {
					continue
				}
				ad.Do(func(listBytes []byte) error {
					lad, err := mdnetlink.NewAttributeDecoder(listBytes)
					if err != nil {
						return err
					}
					for lad.Next() {
						attrs, err := decodeFilteredAttrs(lad.Bytes(), map[uint16]bool{
							unix.NFTA_SET_ELEM_EXPIRATION: true,
							unix.NFTA_SET_ELEM_TIMEOUT:    true,
						})
						if err != nil {
							return err
						}
						elems = append(elems, encodeCanonicalAttrs(attrs))
					}
					return lad.Err()
				})
			}
			if err := ad.Err(); err != nil {
				return "", err
			}
		}
		writeSection("set_elems:"+key, elems)
	}

	// Preserve kernel rule evaluation order within each (family, table, chain).
	byChain := make(map[string][][]byte)
	for _, msg := range snap.Rules {
		key, err := extractRuleChainKey(msg)
		if err != nil {
			return "", err
		}
		attrs, err := decodeFilteredAttrs(msg.Data[4:], dropRuleAttrs)
		if err != nil {
			return "", err
		}
		byChain[key] = append(byChain[key], encodeCanonicalAttrs(attrs))
	}
	chainKeys := make([]string, 0, len(byChain))
	for k := range byChain {
		chainKeys = append(chainKeys, k)
	}
	sort.Strings(chainKeys)
	for _, key := range chainKeys {
		rules := byChain[key]
		_, _ = fmt.Fprintf(h, "rules:%s:%d\n", key, len(rules))
		var n [4]byte
		for _, rule := range rules {
			binary.BigEndian.PutUint32(n[:], uint32(len(rule)))
			h.Write(n[:])
			h.Write(rule)
		}
	}

	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

func namespaceRulesetHash(nsFd int) (string, error) {
	snap, err := dumpNamespaceRuleset(nsFd)
	if err != nil {
		return "", err
	}
	return hashRulesetSnapshot(snap)
}
