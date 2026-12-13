// Package hostnet manages per-VM Linux network namespaces, veth/TAP plumbing,
// host firewall admission sets, and per-namespace nftables egress policies
// directly over netlink without shelling out to ip, nft, or sysctl.
package hostnet

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"

	"github.com/vishvananda/netlink"
	"github.com/vishvananda/netns"
	"golang.org/x/sys/unix"

	"github.com/woxQAQ/silo/internal/fsutil"
	hosttypes "github.com/woxQAQ/silo/internal/host/types"
)

// Manager executes explicit Linux networking and firewall operations for
// Cloud Hypervisor instances.
type Manager struct {
	UID uint32
}

type networkReceipt struct {
	Token string `json:"token"`
	Inode uint64 `json:"inode"`
}

type networkPolicyReceipt struct {
	Version   int                      `json:"version"`
	Instance  string                   `json:"instance"`
	Namespace networkReceipt           `json:"namespace"`
	Policy    *hosttypes.NetworkPolicy `json:"policy"`
	RulesHash string                   `json:"rules_hash"`
}

var tapMAC = net.HardwareAddr{0x02, 0x00, 0x00, 0x00, 0x00, 0x01}

// CheckHostPolicy verifies host IPv4 forwarding and presence of the host
// nftables admission sets over netlink.
func (m Manager) CheckHostPolicy(_ context.Context) error {
	if err := checkHostAdmissionSets(); err != nil {
		return err
	}
	forwarding, err := os.ReadFile("/proc/sys/net/ipv4/ip_forward")
	if err != nil || strings.TrimSpace(string(forwarding)) != "1" {
		return errors.New("host IPv4 forwarding must be enabled")
	}
	return nil
}

func (m Manager) initNamespace() error {
	if err := writeSysctl("/proc/sys/net/ipv4/ip_forward", "1"); err != nil {
		return fmt.Errorf("enable namespace ipv4 forwarding: %w", err)
	}
	if err := writeSysctl("/proc/sys/net/ipv6/conf/all/disable_ipv6", "1"); err != nil {
		return fmt.Errorf("disable namespace ipv6 all: %w", err)
	}
	if err := writeSysctl("/proc/sys/net/ipv6/conf/default/disable_ipv6", "1"); err != nil {
		return fmt.Errorf("disable namespace ipv6 default: %w", err)
	}
	return createPersistentTap("tap0", m.UID)
}

func setupHostVeth(hostHandle *netlink.Handle, nsHandle netns.NsHandle, ep Endpoints, linkAlias string) error {
	veth := &netlink.Veth{
		LinkAttrs: netlink.LinkAttrs{
			Name: ep.Host,
			MTU:  1500,
		},
		PeerName:      ep.Peer,
		PeerNamespace: netlink.NsFd(int(nsHandle)),
		PeerMTU:       1500,
	}
	if err := hostHandle.LinkAdd(veth); err != nil {
		return fmt.Errorf("create veth %s/%s: %w", ep.Host, ep.Peer, err)
	}
	hostLink, err := hostHandle.LinkByName(ep.Host)
	if err != nil {
		return fmt.Errorf("lookup host veth %s: %w", ep.Host, err)
	}
	if err := hostHandle.LinkSetAlias(hostLink, linkAlias); err != nil {
		return fmt.Errorf("set host veth alias: %w", err)
	}
	if err := hostHandle.LinkSetMTU(hostLink, 1500); err != nil {
		return fmt.Errorf("set host veth mtu: %w", err)
	}
	hostAddr, err := netlink.ParseAddr(ep.HostIP + "/31")
	if err != nil {
		return err
	}
	if err := hostHandle.AddrAdd(hostLink, hostAddr); err != nil {
		return fmt.Errorf("assign host veth address: %w", err)
	}
	return nil
}

func setupNamespaceLinks(nsNetlink *netlink.Handle, ep Endpoints, linkAlias string) error {
	peerLink, err := nsNetlink.LinkByName(ep.Peer)
	if err != nil {
		return fmt.Errorf("lookup namespace peer %s: %w", ep.Peer, err)
	}
	if err := nsNetlink.LinkSetAlias(peerLink, linkAlias); err != nil {
		return fmt.Errorf("set peer alias: %w", err)
	}
	if err := nsNetlink.LinkSetMTU(peerLink, 1500); err != nil {
		return fmt.Errorf("set peer mtu: %w", err)
	}
	peerAddr, err := netlink.ParseAddr(ep.PeerIP + "/31")
	if err != nil {
		return err
	}
	if err := nsNetlink.AddrAdd(peerLink, peerAddr); err != nil {
		return fmt.Errorf("assign peer address: %w", err)
	}

	tapLink, err := nsNetlink.LinkByName("tap0")
	if err != nil {
		return fmt.Errorf("lookup namespace tap0: %w", err)
	}
	if err := nsNetlink.LinkSetAlias(tapLink, linkAlias); err != nil {
		return fmt.Errorf("set tap0 alias: %w", err)
	}
	if err := nsNetlink.LinkSetHardwareAddr(tapLink, tapMAC); err != nil {
		return fmt.Errorf("set tap0 mac: %w", err)
	}
	if err := nsNetlink.LinkSetMTU(tapLink, 1500); err != nil {
		return fmt.Errorf("set tap0 mtu: %w", err)
	}
	tapAddr, err := netlink.ParseAddr("192.168.127.1/30")
	if err != nil {
		return err
	}
	if err := nsNetlink.AddrAdd(tapLink, tapAddr); err != nil {
		return fmt.Errorf("assign tap0 address: %w", err)
	}

	loLink, err := nsNetlink.LinkByName("lo")
	if err != nil {
		return fmt.Errorf("lookup namespace lo: %w", err)
	}
	if err := nsNetlink.LinkSetUp(loLink); err != nil {
		return fmt.Errorf("bring up namespace lo: %w", err)
	}
	return nil
}

// Prepare creates the named network namespace, veth pair, persistent TAP
// device, IPv4 addresses, NAT table, and initial default-deny filter policy.
func (m Manager) Prepare(ctx context.Context, r hosttypes.Resource) error {
	if r.Slot < 0 || r.Slot >= 32768 {
		return fmt.Errorf("network slot %d out of supported IPv4 range", r.Slot)
	}
	ep := Names(r)
	receiptPath := filepath.Join(r.Dir, "network.json")
	var receipt networkReceipt
	if err := fsutil.ReadJSON(receiptPath, &receipt); err == nil {
		_, err = m.Inspect(ctx, r)
		return err
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	// Never delete a partially prepared namespace on error. The durable VM intent
	// and named namespace remain a recovery anchor for explicit diagnosis.
	if err := createNamedNetNS(ep.Namespace, m.initNamespace); err != nil {
		return err
	}

	nsHandle, err := netns.GetFromPath(netnsPath(ep.Namespace))
	if err != nil {
		return fmt.Errorf("open created netns %s: %w", ep.Namespace, err)
	}
	defer func() {
		_ = nsHandle.Close()
	}()

	hostHandle, err := netlink.NewHandle()
	if err != nil {
		return fmt.Errorf("open host netlink handle: %w", err)
	}
	defer hostHandle.Close()

	nsNetlink, err := netlink.NewHandleAt(nsHandle)
	if err != nil {
		return fmt.Errorf("open namespace netlink handle: %w", err)
	}
	defer nsNetlink.Close()

	linkAlias := alias(r)
	if err := setupHostVeth(hostHandle, nsHandle, ep, linkAlias); err != nil {
		return err
	}
	if err := setupNamespaceLinks(nsNetlink, ep, linkAlias); err != nil {
		return err
	}

	if err := installNamespaceNAT(int(nsHandle), ep.Mapped); err != nil {
		return fmt.Errorf("install namespace NAT: %w", err)
	}
	// NAT alone never grants access. The initial inet policy blocks both IPv4
	// and IPv6 forwarding and all VMM sockets except namespace loopback.
	if err := installNamespacePolicy(int(nsHandle), nil); err != nil {
		return fmt.Errorf("install initial default-deny policy: %w", err)
	}

	st, err := os.Stat(netnsPath(ep.Namespace))
	if err != nil {
		return err
	}
	receipt = networkReceipt{
		Token: r.NetworkToken,
		Inode: st.Sys().(*syscall.Stat_t).Ino,
	}
	return fsutil.WriteJSON(receiptPath, receipt)
}

func linkIsUp(link netlink.Link) bool {
	return (link.Attrs().RawFlags & unix.IFF_UP) != 0
}

func inspectRemovingState(dir, ns string, receipt networkReceipt) (bool, error) {
	var removing networkReceipt
	err := fsutil.ReadJSON(filepath.Join(dir, "network-removing.json"), &removing)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	if removing != receipt {
		return true, errors.New("network cleanup receipt mismatch")
	}
	st, err := os.Stat(netnsPath(ns))
	if os.IsNotExist(err) {
		return true, nil
	}
	if err != nil {
		return true, err
	}
	if st.Sys().(*syscall.Stat_t).Ino != receipt.Inode {
		return true, errors.New("namespace replaced during cleanup")
	}
	return true, nil
}

func verifyNamespaceLinks(nsNetlink *netlink.Handle, hostLink netlink.Link, peer, linkAlias string) (bool, error) {
	tapLink, err := nsNetlink.LinkByName("tap0")
	if err != nil {
		return false, errors.New("TAP/veth identity or pairing mismatch")
	}
	upLink, err := nsNetlink.LinkByName(peer)
	if err != nil {
		return false, errors.New("TAP/veth identity or pairing mismatch")
	}
	if tapLink.Attrs().Alias != linkAlias || upLink.Attrs().Alias != linkAlias {
		return false, errors.New("TAP/veth identity or pairing mismatch")
	}
	if hostLink.Attrs().ParentIndex != upLink.Attrs().Index || upLink.Attrs().ParentIndex != hostLink.Attrs().Index {
		return false, errors.New("TAP/veth identity or pairing mismatch")
	}
	// Conservatively report any active interface. Policy replacement requires
	// every interface down, not merely absence of a complete forwarding path.
	return linkIsUp(hostLink) || linkIsUp(tapLink) || linkIsUp(upLink), nil
}

// Inspect verifies namespace/veth/TAP ownership receipts and reports whether
// any owned interface is currently UP.
func (m Manager) Inspect(_ context.Context, r hosttypes.Resource) (bool, error) {
	ep := Names(r)
	ns, host, peer := ep.Namespace, ep.Host, ep.Peer
	var receipt networkReceipt
	err := fsutil.ReadJSON(filepath.Join(r.Dir, "network.json"), &receipt)
	if errors.Is(err, os.ErrNotExist) {
		if _, x := os.Stat(netnsPath(ns)); os.IsNotExist(x) {
			return false, nil
		}
		return false, errors.New("network preparation incomplete; ownership receipt absent")
	}
	if err != nil {
		return false, err
	}
	if removing, err := inspectRemovingState(r.Dir, ns, receipt); removing {
		return false, err
	}
	st, err := os.Stat(netnsPath(ns))
	if err != nil {
		return false, errors.New("owned namespace missing; cannot prove host resources were cleaned")
	}
	if receipt.Token != r.NetworkToken || receipt.Inode != st.Sys().(*syscall.Stat_t).Ino {
		return false, errors.New("network namespace identity mismatch")
	}

	linkAlias := alias(r)
	hostHandle, err := netlink.NewHandle()
	if err != nil {
		return false, err
	}
	defer hostHandle.Close()
	hostLink, err := hostHandle.LinkByName(host)
	if err != nil {
		return false, err
	}
	if hostLink.Attrs().Alias != linkAlias {
		return false, errors.New("host veth ownership mismatch")
	}

	nsHandle, err := netns.GetFromPath(netnsPath(ns))
	if err != nil {
		return false, err
	}
	defer func() {
		_ = nsHandle.Close()
	}()
	nsNetlink, err := netlink.NewHandleAt(nsHandle)
	if err != nil {
		return false, err
	}
	defer nsNetlink.Close()

	return verifyNamespaceLinks(nsNetlink, hostLink, peer, linkAlias)
}

// ensureRoute accepts only an absent route or the exact route for the verified
// namespace/link identity. Never replaces an unrelated host route.
func ensureRoute(h *netlink.Handle, dst *net.IPNet, gw net.IP, link netlink.Link) error {
	routes, err := h.RouteListFiltered(netlink.FAMILY_V4, &netlink.Route{
		Table: unix.RT_TABLE_MAIN,
	}, netlink.RT_FILTER_TABLE)
	if err != nil {
		return err
	}
	var matched []netlink.Route
	for _, rt := range routes {
		if ipNetsEqual(rt.Dst, dst) {
			matched = append(matched, rt)
		}
	}
	if len(matched) != 0 {
		if len(matched) != 1 ||
			!matched[0].Gw.Equal(gw) ||
			matched[0].LinkIndex != link.Attrs().Index ||
			(matched[0].Type != 0 && matched[0].Type != unix.RTN_UNICAST) {
			return fmt.Errorf("network route ownership mismatch for %v", dst)
		}
		return nil
	}
	return h.RouteAdd(&netlink.Route{
		LinkIndex: link.Attrs().Index,
		Dst:       dst,
		Gw:        gw,
		Flags:     int(netlink.FLAG_ONLINK),
	})
}

func ipNetsEqual(a, b *net.IPNet) bool {
	if isDefaultIPv4Net(a) && isDefaultIPv4Net(b) {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.IP.Equal(b.IP) && bytesEqual(a.Mask, b.Mask)
}

func isDefaultIPv4Net(n *net.IPNet) bool {
	if n == nil {
		return true
	}
	ones, bits := n.Mask.Size()
	return ones == 0 && (bits == 0 || bits == 32) && (n.IP == nil || n.IP.IsUnspecified())
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

type netlinkHandles struct {
	host      *netlink.Handle
	nsNetlink *netlink.Handle
}

func (m Manager) enableForwarding(
	ctx context.Context,
	r hosttypes.Resource,
	handles netlinkHandles,
	mappedKey []byte,
) error {
	ep := Names(r)
	if err := m.CheckHostPolicy(ctx); err != nil {
		return err
	}
	var installed networkPolicyReceipt
	if err := fsutil.ReadJSON(filepath.Join(r.Dir, "network-policy.json"), &installed); err != nil {
		return fmt.Errorf("direct policy receipt required: %v", err)
	}
	if installed.Policy == nil {
		return errors.New("direct policy revoked")
	}
	if err := m.VerifyPolicy(ctx, r, installed.Policy); err != nil {
		return err
	}
	if err := hostAdmissionSetElem(true, hostIfacesSet, ifNameKey(ep.Host)); err != nil {
		return err
	}
	if err := hostAdmissionSetElem(true, hostIPsSet, mappedKey); err != nil {
		return err
	}
	peerLink, err := handles.nsNetlink.LinkByName(ep.Peer)
	if err != nil {
		return err
	}
	if err := handles.nsNetlink.LinkSetUp(peerLink); err != nil {
		return err
	}
	hostLink, err := handles.host.LinkByName(ep.Host)
	if err != nil {
		return err
	}
	if err := handles.host.LinkSetUp(hostLink); err != nil {
		return err
	}
	if err := ensureRoute(handles.nsNetlink, nil, net.ParseIP(ep.HostIP), peerLink); err != nil {
		return err
	}
	_, mappedNet, err := net.ParseCIDR(ep.Mapped + "/32")
	if err != nil {
		return err
	}
	if err := ensureRoute(handles.host, mappedNet, net.ParseIP(ep.PeerIP), hostLink); err != nil {
		return err
	}
	tapLink, err := handles.nsNetlink.LinkByName("tap0")
	if err != nil {
		return err
	}
	return handles.nsNetlink.LinkSetUp(tapLink)
}

func (m Manager) disableForwarding(
	ctx context.Context,
	r hosttypes.Resource,
	handles netlinkHandles,
	mappedKey []byte,
) error {
	ep := Names(r)
	var errs []error
	for _, name := range []string{"tap0", ep.Peer} {
		link, err := handles.nsNetlink.LinkByName(name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if err := handles.nsNetlink.LinkSetDown(link); err != nil {
			errs = append(errs, err)
		}
	}
	if hostLink, err := handles.host.LinkByName(ep.Host); err != nil {
		errs = append(errs, err)
	} else if err := handles.host.LinkSetDown(hostLink); err != nil {
		errs = append(errs, err)
	}
	if err := hostAdmissionSetElem(false, hostIfacesSet, ifNameKey(ep.Host)); err != nil {
		errs = append(errs, err)
	}
	if err := hostAdmissionSetElem(false, hostIPsSet, mappedKey); err != nil {
		errs = append(errs, err)
	}
	if len(errs) == 0 {
		if active, err := m.Inspect(ctx, r); err != nil {
			errs = append(errs, err)
		} else if active {
			errs = append(errs, errors.New("interface shutdown unconfirmed"))
		}
	}
	return errors.Join(errs...)
}

// SetEnabled enables or disables the VM's forwarding path and host firewall
// admission entries atomically with fail-closed rollback on activation failure.
func (m Manager) SetEnabled(ctx context.Context, r hosttypes.Resource, enable bool) (result error) {
	ep := Names(r)
	if _, x := os.Stat(filepath.Join(r.Dir, "network-removing.json")); x == nil {
		if enable {
			return errors.New("network cleanup in progress")
		}
		_, x = m.Inspect(ctx, r)
		return x
	}
	if _, err := m.Inspect(ctx, r); err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(r.Dir, "network.json")); os.IsNotExist(err) {
		if enable {
			return errors.New("network not prepared")
		}
		return nil
	}

	mappedKey, err := ipv4Key(ep.Mapped)
	if err != nil {
		return err
	}
	hostHandle, err := netlink.NewHandle()
	if err != nil {
		return err
	}
	defer hostHandle.Close()

	nsHandle, err := netns.GetFromPath(netnsPath(ep.Namespace))
	if err != nil {
		return err
	}
	defer func() {
		_ = nsHandle.Close()
	}()
	nsNetlink, err := netlink.NewHandleAt(nsHandle)
	if err != nil {
		return err
	}
	defer nsNetlink.Close()

	handles := netlinkHandles{
		host:      hostHandle,
		nsNetlink: nsNetlink,
	}
	if enable {
		// Set admission precedes link activation. Host or policy verification
		// failure also closes links that were already active before this call.
		defer func() {
			if result != nil {
				result = errors.Join(result, m.SetEnabled(context.WithoutCancel(ctx), r, false))
			}
		}()
		return m.enableForwarding(ctx, r, handles, mappedKey)
	}
	return m.disableForwarding(ctx, r, handles, mappedKey)
}

func (m Manager) ensureRemovalMarker(ctx context.Context, r hosttypes.Resource, receipt networkReceipt) error {
	// A cleanup marker is written only after full ownership verification. It
	// permits retry after the owned veth has already been deleted.
	marker := filepath.Join(r.Dir, "network-removing.json")
	if _, err := os.Stat(marker); os.IsNotExist(err) {
		if _, err = m.Inspect(ctx, r); err != nil {
			return err
		}
		if err = m.SetEnabled(ctx, r, false); err != nil {
			return err
		}
		if err = fsutil.WriteJSON(marker, receipt); err != nil {
			return err
		}
	}
	var saved networkReceipt
	if err := fsutil.ReadJSON(marker, &saved); err != nil {
		return err
	}
	if saved != receipt {
		return errors.New("cleanup ownership marker mismatch")
	}
	ns := Names(r).Namespace
	if st, err := os.Stat(netnsPath(ns)); err == nil && st.Sys().(*syscall.Stat_t).Ino != receipt.Inode {
		return errors.New("namespace replaced during cleanup")
	} else if err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func cleanupHostResources(ep Endpoints, linkAlias string) error {
	hostHandle, err := netlink.NewHandle()
	if err != nil {
		return err
	}
	defer hostHandle.Close()

	links, err := hostHandle.LinkList()
	if err != nil {
		return err
	}
	for _, link := range links {
		if link.Attrs().Name == ep.Host && link.Attrs().Alias != linkAlias {
			return errors.New("reused veth name during cleanup")
		}
	}

	mappedKey, err := ipv4Key(ep.Mapped)
	if err != nil {
		return err
	}
	if err := hostAdmissionSetElem(false, hostIfacesSet, ifNameKey(ep.Host)); err != nil {
		return err
	}
	if err := hostAdmissionSetElem(false, hostIPsSet, mappedKey); err != nil {
		return err
	}

	_, mappedNet, err := net.ParseCIDR(ep.Mapped + "/32")
	if err != nil {
		return err
	}
	hostLink, lookupErr := hostHandle.LinkByName(ep.Host)
	if lookupErr != nil {
		if _, notFound := lookupErr.(netlink.LinkNotFoundError); notFound {
			return nil
		}
		return lookupErr
	}
	if hostLink.Attrs().Alias != linkAlias {
		return errors.New("reused veth name during cleanup")
	}
	routes, err := hostHandle.RouteListFiltered(netlink.FAMILY_V4, &netlink.Route{
		LinkIndex: hostLink.Attrs().Index,
		Table:     unix.RT_TABLE_MAIN,
	}, netlink.RT_FILTER_OIF|netlink.RT_FILTER_TABLE)
	if err != nil {
		return err
	}
	for _, rt := range routes {
		if ipNetsEqual(rt.Dst, mappedNet) {
			if err := hostHandle.RouteDel(&rt); err != nil {
				return err
			}
		}
	}
	return hostHandle.LinkDel(hostLink)
}

// Remove verifies ownership, records the cleanup marker, tears down host
// admission sets, routes, veth, and named namespace, then deletes network.json.
func (m Manager) Remove(ctx context.Context, r hosttypes.Resource) error {
	ep := Names(r)
	var receipt networkReceipt
	if err := fsutil.ReadJSON(filepath.Join(r.Dir, "network.json"), &receipt); errors.Is(err, os.ErrNotExist) {
		_, err = m.Inspect(ctx, r)
		return err
	} else if err != nil {
		return err
	}
	if err := m.ensureRemovalMarker(ctx, r, receipt); err != nil {
		return err
	}
	if err := cleanupHostResources(ep, alias(r)); err != nil {
		return err
	}
	// The named namespace is deliberately the final kernel-resource anchor.
	if _, x := os.Stat(netnsPath(ep.Namespace)); x == nil {
		if err := deleteNamedNetNS(ep.Namespace); err != nil {
			return err
		}
	}
	if err := os.Remove(filepath.Join(r.Dir, "network.json")); err != nil && !os.IsNotExist(err) {
		return err
	}
	return fsutil.SyncDir(r.Dir)
}

func namespacePolicyHash(r hosttypes.Resource) (string, error) {
	ns := Names(r).Namespace
	nsHandle, err := netns.GetFromPath(netnsPath(ns))
	if err != nil {
		return "", err
	}
	defer func() {
		_ = nsHandle.Close()
	}()
	return namespaceRulesetHash(int(nsHandle))
}

// InstallPolicy atomically replaces the VM namespace's nftables egress filter
// while all owned interfaces are DOWN, then writes a receipt bound to the
// canonical netlink ruleset hash.
func (m Manager) InstallPolicy(ctx context.Context, r hosttypes.Resource, p *hosttypes.NetworkPolicy) error {
	if r.Instance == "" {
		return errors.New("direct policy requires a running instance identity")
	}
	if err := hosttypes.ValidateNetworkPolicy(p); err != nil {
		return err
	}
	active, err := m.Inspect(ctx, r)
	if err != nil {
		return err
	}
	if active {
		return errors.New("all owned interfaces must be down before policy replacement")
	}
	if _, err = os.Stat(filepath.Join(r.Dir, "network-removing.json")); err == nil {
		return errors.New("network cleanup in progress")
	} else if !os.IsNotExist(err) {
		return err
	}
	var nsReceipt networkReceipt
	if err = fsutil.ReadJSON(filepath.Join(r.Dir, "network.json"), &nsReceipt); err != nil {
		return err
	}
	// A new key with an identical policy is a verified no-op. Stale receipts or
	// kernel rules are repaired only here, under the off-only precondition.
	if m.VerifyPolicy(ctx, r, p) == nil {
		return nil
	}
	ns := Names(r).Namespace
	nsHandle, err := netns.GetFromPath(netnsPath(ns))
	if err != nil {
		return err
	}
	defer func() {
		_ = nsHandle.Close()
	}()
	if err := installNamespacePolicy(int(nsHandle), p); err != nil {
		return err
	}
	hash, err := namespaceRulesetHash(int(nsHandle))
	if err != nil {
		return err
	}
	return fsutil.WriteJSON(
		filepath.Join(r.Dir, "network-policy.json"),
		networkPolicyReceipt{
			Version:   1,
			Instance:  r.Instance,
			Namespace: nsReceipt,
			Policy:    p,
			RulesHash: hash,
		},
	)
}

// VerifyPolicy verifies the persisted policy receipt and compares its hash
// against the live kernel nftables ruleset dumped directly over netlink.
func (m Manager) VerifyPolicy(ctx context.Context, r hosttypes.Resource, p *hosttypes.NetworkPolicy) error {
	if err := hosttypes.ValidateNetworkPolicy(p); err != nil {
		return err
	}
	if _, err := m.Inspect(ctx, r); err != nil {
		return err
	}
	var receipt networkPolicyReceipt
	if err := fsutil.ReadJSON(filepath.Join(r.Dir, "network-policy.json"), &receipt); err != nil {
		return fmt.Errorf("network policy receipt unavailable: %v", err)
	}
	var nsReceipt networkReceipt
	if err := fsutil.ReadJSON(filepath.Join(r.Dir, "network.json"), &nsReceipt); err != nil {
		return err
	}
	if receipt.Version != 1 || r.Instance == "" || receipt.Instance != r.Instance || receipt.Namespace != nsReceipt ||
		!reflect.DeepEqual(receipt.Policy, p) {
		return errors.New("network policy receipt does not match current namespace, instance or persisted policy")
	}
	hash, err := namespacePolicyHash(r)
	if err != nil {
		return fmt.Errorf("network policy kernel verification failed: %v", err)
	}
	if receipt.RulesHash != hash {
		return errors.New("namespace rules differ from the installed network policy")
	}
	return nil
}
