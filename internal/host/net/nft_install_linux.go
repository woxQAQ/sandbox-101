package hostnet

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"

	"github.com/google/nftables"
	"github.com/google/nftables/expr"
	mdnetlink "github.com/mdlayher/netlink"
	"golang.org/x/sys/unix"

	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

const (
	hostAdmissionTable = "sandbox_engine"
	hostIfacesSet      = "active_ifaces"
	hostIPsSet         = "active_ips"

	vmNATTable = "engine_vm"
)

var hostAdmissionMu sync.Mutex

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
	for _, setName := range []string{hostIfacesSet, hostIPsSet} {
		set, err := conn.GetSetByName(table, setName)
		if err != nil || set == nil {
			return fmt.Errorf("host admission set %s missing: %v", setName, err)
		}
	}
	return nil
}

func hostAdmissionSetElem(present bool, setName string, key []byte) error {
	hostAdmissionMu.Lock()
	defer hostAdmissionMu.Unlock()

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

func natDNATExprs(mappedKey []byte) []expr.Any {
	return []expr.Any{
		&expr.Meta{
			Key:      expr.MetaKeyIIFNAME,
			Register: 1,
		},
		&expr.Cmp{
			Op:       expr.CmpOpEq,
			Register: 1,
			Data:     ifNameKey("uplink"),
		},
		loadIPv4HeaderAddr(16),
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
	}
}

func natSNATExprs(mappedKey []byte) []expr.Any {
	return []expr.Any{
		&expr.Meta{
			Key:      expr.MetaKeyOIFNAME,
			Register: 1,
		},
		&expr.Cmp{
			Op:       expr.CmpOpEq,
			Register: 1,
			Data:     ifNameKey("uplink"),
		},
		loadIPv4HeaderAddr(12),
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
	}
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
		Exprs: natDNATExprs(mappedKey),
	})
	conn.AddRule(&nftables.Rule{
		Table: table,
		Chain: post,
		Exprs: natSNATExprs(mappedKey),
	})
	return conn.Flush()
}

func installNamespacePolicy(nsFd int, p *hosttypes.NetworkPolicy) error {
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
