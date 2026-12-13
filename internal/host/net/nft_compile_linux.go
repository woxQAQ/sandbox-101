package hostnet

import (
	"encoding/binary"
	"fmt"
	"net"
	"net/netip"
	"sort"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	mdnetlink "github.com/mdlayher/netlink"
	"golang.org/x/sys/unix"

	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

const (
	vmPolicyTable = "engine_policy"

	// Kernel nft_ct_keys values for inet-family IPv4 conntrack addresses.
	nftCTKeySrcIP uint32 = 19 // NFT_CT_SRC_IP
	nftCTKeyDstIP uint32 = 20 // NFT_CT_DST_IP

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

func loadIPv4HeaderAddr(offset uint32) *expr.Payload {
	return &expr.Payload{
		DestRegister: 1,
		Base:         expr.PayloadBaseNetworkHeader,
		Offset:       offset,
		Len:          4,
	}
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
				Key:         []byte{0, 0, 0, 0},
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
			Key:         []byte{0, 0, 0, 0},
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
			Data: []byte{ipCTDirOriginal},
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

type nftSetSpec struct {
	table   string
	name    string
	id      uint32
	keyType uint32
	keyLen  uint32
	flags   uint32
	elems   []nftables.SetElement
}

func marshalSetElements(elems []nftables.SetElement) ([]byte, error) {
	elemAttrs := make([]mdnetlink.Attribute, 0, len(elems))
	for _, elem := range elems {
		keyData, err := mdnetlink.MarshalAttributes([]mdnetlink.Attribute{
			{
				Type: unix.NFTA_DATA_VALUE,
				Data: elem.Key,
			},
		})
		if err != nil {
			return nil, err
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
			return nil, err
		}
		elemAttrs = append(elemAttrs, mdnetlink.Attribute{
			Type: unix.NLA_F_NESTED | unix.NFTA_LIST_ELEM,
			Data: encoded,
		})
	}
	return mdnetlink.MarshalAttributes(elemAttrs)
}

func (b *policyBatch) addSetElements(spec nftSetSpec) {
	listData, err := marshalSetElements(spec.elems)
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
				Data: []byte(spec.table + "\x00"),
			},
			{
				Type: unix.NFTA_SET_ELEM_LIST_SET,
				Data: []byte(spec.name + "\x00"),
			},
			{
				Type: unix.NFTA_SET_ELEM_LIST_SET_ID,
				Data: binaryutil.BigEndian.PutUint32(spec.id),
			},
			{
				Type: unix.NLA_F_NESTED | unix.NFTA_SET_ELEM_LIST_ELEMENTS,
				Data: listData,
			},
		},
	)
}

func (b *policyBatch) addSet(spec nftSetSpec) {
	if b.err != nil {
		return
	}
	attrs := []mdnetlink.Attribute{
		{
			Type: unix.NFTA_SET_TABLE,
			Data: []byte(spec.table + "\x00"),
		},
		{
			Type: unix.NFTA_SET_NAME,
			Data: []byte(spec.name + "\x00"),
		},
		{
			Type: unix.NFTA_SET_ID,
			Data: binaryutil.BigEndian.PutUint32(spec.id),
		},
		{
			Type: unix.NFTA_SET_KEY_TYPE,
			Data: binaryutil.BigEndian.PutUint32(spec.keyType),
		},
		{
			Type: unix.NFTA_SET_KEY_LEN,
			Data: binaryutil.BigEndian.PutUint32(spec.keyLen),
		},
	}
	if spec.flags != 0 {
		attrs = append(attrs, mdnetlink.Attribute{
			Type: unix.NFTA_SET_FLAGS,
			Data: binaryutil.BigEndian.PutUint32(spec.flags),
		})
	}
	b.add(
		nftMsgNewSet,
		mdnetlink.Request|mdnetlink.Acknowledge|mdnetlink.Create,
		unix.NFPROTO_INET,
		attrs,
	)
	if len(spec.elems) == 0 || b.err != nil {
		return
	}
	b.addSetElements(spec)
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
		case []expr.Any:
			for _, e := range v {
				b, err := marshalStandardExpr(unix.NFPROTO_INET, e)
				if err != nil {
					return nil, err
				}
				out = append(out, b)
			}
		case []any:
			nested, err := encodeExprs(v...)
			if err != nil {
				return nil, err
			}
			out = append(out, nested...)
		default:
			return nil, fmt.Errorf("unsupported nftables expression item %T", item)
		}
	}
	return out, nil
}

func (b *policyBatch) addRule(chain string, items ...any) error {
	raw, err := encodeExprs(items...)
	if err != nil {
		return err
	}
	b.addRuleRaw(vmPolicyTable, chain, raw)
	return b.err
}

func matchIfaceExprs(key expr.MetaKey, name string) []expr.Any {
	return []expr.Any{
		&expr.Meta{
			Key:      key,
			Register: 1,
		},
		&expr.Cmp{
			Op:       expr.CmpOpEq,
			Register: 1,
			Data:     ifNameKey(name),
		},
	}
}

func matchNFProtoIPv4Exprs(op expr.CmpOp) []expr.Any {
	return []expr.Any{
		&expr.Meta{
			Key:      expr.MetaKeyNFPROTO,
			Register: 1,
		},
		&expr.Cmp{
			Op:       op,
			Register: 1,
			Data:     []byte{unix.NFPROTO_IPV4},
		},
	}
}

func matchCTStateExprs(stateMask uint32) []expr.Any {
	mask := binaryutil.NativeEndian.PutUint32(stateMask)
	zero32 := binaryutil.NativeEndian.PutUint32(0)
	return []expr.Any{
		&expr.Ct{
			Key:      expr.CtKeySTATE,
			Register: 1,
		},
		&expr.Bitwise{
			SourceRegister: 1,
			DestRegister:   1,
			Len:            4,
			Mask:           mask,
			Xor:            zero32,
		},
		&expr.Cmp{
			Op:       expr.CmpOpNeq,
			Register: 1,
			Data:     zero32,
		},
	}
}

func (b *policyBatch) addPolicySetsAndChains(p *hosttypes.NetworkPolicy) error {
	allowedElems, err := ipv4IntervalElements(p.AllowedCIDRs)
	if err != nil {
		return err
	}
	deniedElems, err := ipv4IntervalElements(hosttypes.DirectDeniedCIDRs())
	if err != nil {
		return err
	}
	b.addSet(nftSetSpec{
		table:   vmPolicyTable,
		name:    "allowed",
		id:      1,
		keyType: 7, // ipv4_addr
		keyLen:  4,
		flags:   unix.NFT_SET_INTERVAL,
		elems:   allowedElems,
	})
	b.addSet(nftSetSpec{
		table:   vmPolicyTable,
		name:    "denied",
		id:      2,
		keyType: 7, // ipv4_addr
		keyLen:  4,
		flags:   unix.NFT_SET_INTERVAL,
		elems:   deniedElems,
	})
	b.addSet(nftSetSpec{
		table:   vmPolicyTable,
		name:    "allowed_protos",
		id:      3,
		keyType: 12, // inet_proto
		keyLen:  1,
		flags:   unix.NFT_SET_CONSTANT,
		elems: []nftables.SetElement{
			{
				Key: []byte{unix.IPPROTO_ICMP},
			},
			{
				Key: []byte{unix.IPPROTO_TCP},
			},
			{
				Key: []byte{unix.IPPROTO_UDP},
			},
		},
	})
	b.addRegularChain(vmPolicyTable, "egress")
	b.addRegularChain(vmPolicyTable, "budget")
	return b.err
}

func (b *policyBatch) addEgressRules() error {
	// chain egress:
	//  ip daddr @denied drop
	if err := b.addRule("egress",
		matchNFProtoIPv4Exprs(expr.CmpOpEq),
		loadIPv4HeaderAddr(16),
		&expr.Lookup{
			SourceRegister: 1,
			SetName:        "denied",
			SetID:          2,
		},
		&expr.Verdict{
			Kind: expr.VerdictDrop,
		},
	); err != nil {
		return err
	}
	//  ip daddr != @allowed drop
	if err := b.addRule("egress",
		matchNFProtoIPv4Exprs(expr.CmpOpEq),
		loadIPv4HeaderAddr(16),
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
		return err
	}
	//  meta l4proto != { tcp, udp, icmp } drop
	if err := b.addRule("egress",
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
		return err
	}
	//  jump budget
	return b.addRule("egress",
		&expr.Verdict{
			Kind:  expr.VerdictJump,
			Chain: "budget",
		},
	)
}

func (b *policyBatch) addBudgetRules(maxConnections int) error {
	// chain budget (shared across egress and reply):
	//  ct count over <MaxConnections> drop
	if err := b.addRule("budget",
		&expr.Connlimit{
			Count: uint32(maxConnections),
			Flags: expr.NFT_CONNLIMIT_F_INV,
		},
		&expr.Verdict{
			Kind: expr.VerdictDrop,
		},
	); err != nil {
		return err
	}
	//  ct state { new, established, related } accept
	validStates := uint32(expr.CtStateBitNEW | expr.CtStateBitESTABLISHED | expr.CtStateBitRELATED)
	return b.addRule("budget",
		matchCTStateExprs(validStates),
		&expr.Verdict{
			Kind: expr.VerdictAccept,
		},
	)
}

func replyForwardPrefix(ctOrigSrc []byte) []any {
	estRel := uint32(expr.CtStateBitESTABLISHED | expr.CtStateBitRELATED)
	return []any{
		matchIfaceExprs(expr.MetaKeyIIFNAME, "uplink"),
		matchIfaceExprs(expr.MetaKeyOIFNAME, "tap0"),
		matchNFProtoIPv4Exprs(expr.CmpOpEq),
		loadIPv4HeaderAddr(16),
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
			Data:     []byte{ipCTDirReply},
		},
		matchCTStateExprs(estRel),
		ctOrigSrc,
		&expr.Cmp{
			Op:       expr.CmpOpEq,
			Register: 1,
			Data:     guestIPv4,
		},
	}
}

func (b *policyBatch) addForwardReplyRules() error {
	ctOrigSrc, err := marshalCTOriginalIP(nftCTKeySrcIP, 1)
	if err != nil {
		return err
	}
	ctOrigDst, err := marshalCTOriginalIP(nftCTKeyDstIP, 1)
	if err != nil {
		return err
	}
	prefix := replyForwardPrefix(ctOrigSrc)
	//  iifname "uplink" oifname "tap0" ip daddr 192.168.127.2 ct direction reply
	//    ct state { established, related } ct original ip saddr 192.168.127.2
	//    ct original ip daddr @denied drop
	if err := b.addRule("forward",
		prefix,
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
		return err
	}
	//  iifname "uplink" oifname "tap0" ip daddr 192.168.127.2 ct direction reply
	//    ct state { established, related } ct original ip saddr 192.168.127.2
	//    ct original ip daddr @allowed meta l4proto { tcp, udp, icmp } jump budget
	return b.addRule("forward",
		prefix,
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
	)
}

func (b *policyBatch) addForwardRules() error {
	// chain forward:
	//  meta nfproto != ipv4 drop
	if err := b.addRule("forward",
		matchNFProtoIPv4Exprs(expr.CmpOpNeq),
		&expr.Verdict{
			Kind: expr.VerdictDrop,
		},
	); err != nil {
		return err
	}
	//  ct state invalid drop
	if err := b.addRule("forward",
		matchCTStateExprs(expr.CtStateBitINVALID),
		&expr.Verdict{
			Kind: expr.VerdictDrop,
		},
	); err != nil {
		return err
	}
	//  iifname "tap0" oifname "uplink" ip saddr 192.168.127.2 jump egress
	if err := b.addRule("forward",
		matchIfaceExprs(expr.MetaKeyIIFNAME, "tap0"),
		matchIfaceExprs(expr.MetaKeyOIFNAME, "uplink"),
		matchNFProtoIPv4Exprs(expr.CmpOpEq),
		loadIPv4HeaderAddr(12),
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
		return err
	}
	return b.addForwardReplyRules()
}

func (b *policyBatch) addLoopbackRules() error {
	// chain output: oifname "lo" accept
	if err := b.addRule("output",
		matchIfaceExprs(expr.MetaKeyOIFNAME, "lo"),
		&expr.Verdict{
			Kind: expr.VerdictAccept,
		},
	); err != nil {
		return err
	}
	// chain input: iifname "lo" accept
	return b.addRule("input",
		matchIfaceExprs(expr.MetaKeyIIFNAME, "lo"),
		&expr.Verdict{
			Kind: expr.VerdictAccept,
		},
	)
}

// buildPolicyBatch constructs the atomic netlink batch that replaces
// `table inet engine_policy` without ever dropping the default-drop boundary.
func buildPolicyBatch(p *hosttypes.NetworkPolicy) ([]mdnetlink.Message, error) {
	var b policyBatch
	// Add non-exclusively then delete so the same atomic transaction works
	// whether or not `engine_policy` already exists, without touching other tables.
	b.addTable(vmPolicyTable)
	b.delTable(vmPolicyTable)
	b.addTable(vmPolicyTable)

	if p != nil {
		if err := b.addPolicySetsAndChains(p); err != nil {
			return nil, err
		}
	}

	b.addBaseDropChain(vmPolicyTable, "forward", unix.NF_INET_FORWARD, 0)
	b.addBaseDropChain(vmPolicyTable, "output", unix.NF_INET_LOCAL_OUT, 0)
	b.addBaseDropChain(vmPolicyTable, "input", unix.NF_INET_LOCAL_IN, 0)

	if p != nil {
		if err := b.addEgressRules(); err != nil {
			return nil, err
		}
		if err := b.addBudgetRules(p.MaxConnections); err != nil {
			return nil, err
		}
		if err := b.addForwardRules(); err != nil {
			return nil, err
		}
	}

	if err := b.addLoopbackRules(); err != nil {
		return nil, err
	}
	if b.err != nil {
		return nil, b.err
	}
	return b.msgs, nil
}
