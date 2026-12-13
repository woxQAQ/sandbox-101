package hostnet

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"

	mdnetlink "github.com/mdlayher/netlink"
	"golang.org/x/sys/unix"
)

const (
	// Kernel attributes added after golang.org/x/sys/unix's generated snapshot
	// (linux/netfilter/nf_tables.h).
	nftaTableHandle uint16 = 4  // NFTA_TABLE_HANDLE
	nftaSetHandle   uint16 = 16 // NFTA_SET_HANDLE
)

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
	dropSetElemAttrs = map[uint16]bool{
		unix.NFTA_SET_ELEM_EXPIRATION: true,
		unix.NFTA_SET_ELEM_TIMEOUT:    true,
	}
)

func writeHashedItems(w io.Writer, header string, items [][]byte) {
	_, _ = io.WriteString(w, header)
	var n [4]byte
	for _, item := range items {
		binary.BigEndian.PutUint32(n[:], uint32(len(item)))
		_, _ = w.Write(n[:])
		_, _ = w.Write(item)
	}
}

func writeSortedHashedSection(w io.Writer, tag string, items [][]byte) {
	sort.Slice(items, func(i, j int) bool {
		return bytes.Compare(items[i], items[j]) < 0
	})
	writeHashedItems(w, fmt.Sprintf("%s:%d\n", tag, len(items)), items)
}

func encodeCanonicalMessages(msgs []mdnetlink.Message, drop map[uint16]bool) ([][]byte, error) {
	out := make([][]byte, 0, len(msgs))
	for _, m := range msgs {
		if len(m.Data) < 4 {
			return nil, errors.New("truncated nfnetlink message")
		}
		attrs, err := decodeFilteredAttrs(m.Data[4:], drop)
		if err != nil {
			return nil, err
		}
		rec := append([]byte{m.Data[0]}, encodeCanonicalAttrs(attrs)...)
		out = append(out, rec)
	}
	return out, nil
}

func decodeSetElemMessages(msgs []mdnetlink.Message) ([][]byte, error) {
	var elems [][]byte
	for _, msg := range msgs {
		if len(msg.Data) < 4 {
			return nil, errors.New("truncated nft set element message")
		}
		ad, err := mdnetlink.NewAttributeDecoder(msg.Data[4:])
		if err != nil {
			return nil, err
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
					attrs, err := decodeFilteredAttrs(lad.Bytes(), dropSetElemAttrs)
					if err != nil {
						return err
					}
					elems = append(elems, encodeCanonicalAttrs(attrs))
				}
				return lad.Err()
			})
		}
		if err := ad.Err(); err != nil {
			return nil, err
		}
	}
	return elems, nil
}

func hashSetElements(w io.Writer, setElems map[string][]mdnetlink.Message) error {
	elemKeys := make([]string, 0, len(setElems))
	for k := range setElems {
		elemKeys = append(elemKeys, k)
	}
	sort.Strings(elemKeys)
	for _, key := range elemKeys {
		elems, err := decodeSetElemMessages(setElems[key])
		if err != nil {
			return err
		}
		writeSortedHashedSection(w, "set_elems:"+key, elems)
	}
	return nil
}

func hashRulesByChain(w io.Writer, rules []mdnetlink.Message) error {
	// Preserve kernel rule evaluation order within each (family, table, chain).
	byChain := make(map[string][][]byte)
	for _, msg := range rules {
		key, err := extractRuleChainKey(msg)
		if err != nil {
			return err
		}
		attrs, err := decodeFilteredAttrs(msg.Data[4:], dropRuleAttrs)
		if err != nil {
			return err
		}
		byChain[key] = append(byChain[key], encodeCanonicalAttrs(attrs))
	}
	chainKeys := make([]string, 0, len(byChain))
	for k := range byChain {
		chainKeys = append(chainKeys, k)
	}
	sort.Strings(chainKeys)
	for _, key := range chainKeys {
		chainRules := byChain[key]
		writeHashedItems(w, fmt.Sprintf("rules:%s:%d\n", key, len(chainRules)), chainRules)
	}
	return nil
}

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

	tables, err := encodeCanonicalMessages(snap.Tables, dropTableAttrs)
	if err != nil {
		return "", err
	}
	writeSortedHashedSection(h, "tables", tables)

	chains, err := encodeCanonicalMessages(snap.Chains, dropChainAttrs)
	if err != nil {
		return "", err
	}
	writeSortedHashedSection(h, "chains", chains)

	sets, err := encodeCanonicalMessages(snap.Sets, dropSetAttrs)
	if err != nil {
		return "", err
	}
	writeSortedHashedSection(h, "sets", sets)

	if err := hashSetElements(h, snap.SetElems); err != nil {
		return "", err
	}
	if err := hashRulesByChain(h, snap.Rules); err != nil {
		return "", err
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
