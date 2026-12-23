package xray

import (
	"slices"
	"strings"
)

// Xray-core v26.9.30 dropped "finalmask.quicParams.udpHop" in favour of a
// client-only "udphop" UDP mask. The panel still keeps the port range in the
// inbound's quicParams, because share links and subscriptions are generated
// from it, but the core must only ever see the mask, and only on the client.

// TakeUDPHop removes quicParams.udpHop from a stream settings map and returns
// it, dropping quicParams entirely once nothing else is left in it.
func TakeUDPHop(stream map[string]any) map[string]any {
	finalmask, _ := stream["finalmask"].(map[string]any)
	quicParams, _ := finalmask["quicParams"].(map[string]any)
	udpHop, ok := quicParams["udpHop"].(map[string]any)
	if !ok {
		return nil
	}
	delete(quicParams, "udpHop")
	if len(quicParams) == 0 {
		delete(finalmask, "quicParams")
	}
	if len(finalmask) == 0 {
		delete(stream, "finalmask")
	}
	return udpHop
}

// MoveUDPHopToMask rewrites quicParams.udpHop of a client stream into the
// "udphop" UDP mask, which reproduces the old hopping: a fresh local socket to
// another server port on every interval. The mask goes last, since the core
// rejects a mask that opens its own sockets anywhere else (see SortUDPMasks).
func MoveUDPHopToMask(stream map[string]any) bool {
	udpHop := TakeUDPHop(stream)
	ports, ok := udpHop["ports"]
	if !ok || ports == nil || ports == "" {
		return udpHop != nil
	}

	settings := map[string]any{
		"mode":        "intervalLocal,intervalRemote",
		"remotePorts": ports,
	}
	if interval, ok := udpHop["interval"]; ok && interval != nil && interval != "" {
		settings["interval"] = interval
	}

	finalmask, _ := stream["finalmask"].(map[string]any)
	if finalmask == nil {
		finalmask = map[string]any{}
		stream["finalmask"] = finalmask
	}
	udp, _ := finalmask["udp"].([]any)
	for _, mask := range udp {
		if m, _ := mask.(map[string]any); m["type"] == "udphop" {
			SortUDPMasks(stream)
			return true
		}
	}
	finalmask["udp"] = append(udp, map[string]any{"type": "udphop", "settings": settings})
	SortUDPMasks(stream)
	return true
}

// udpMaskOrder ranks a UDP mask for SortUDPMasks. Xray-core reverses the
// "udp" list, so its last entry wraps the raw socket and the first one is the
// outermost layer. A mask that opens its own sockets (udphop, xicmp, turn) is
// only accepted last. xDNS sends through resolver sockets of its own on the client
// and drops the connection it is handed, so whatever sits after it is lost on
// the client but still expected by the server. Realm sends STUN and hole
// punching through the socket it wraps. Everything else keeps its order in
// front of these.
func udpMaskOrder(mask any) int {
	m, _ := mask.(map[string]any)
	switch m["type"] {
	case "udphop", "xicmp", "turn":
		return 3
	case "xdns":
		return 2
	case "realm":
		return 1
	}
	return 0
}

// SortUDPMasks puts the UDP masks of a stream settings map in the order the
// core accepts, and reports whether anything moved. The panel saved socket
// masks first up to v1.15.0, which the core refuses with "incorrect index"
// as soon as another UDP mask is next to them.
func SortUDPMasks(stream map[string]any) bool {
	finalmask, _ := stream["finalmask"].(map[string]any)
	udp, ok := finalmask["udp"].([]any)
	if !ok || slices.IsSortedFunc(udp, compareUDPMasks) {
		return false
	}
	slices.SortStableFunc(udp, compareUDPMasks)
	return true
}

func compareUDPMasks(a, b any) int {
	return udpMaskOrder(a) - udpMaskOrder(b)
}

// Xray-core v26.10.10 changed the xDNS mask again: a domain lists its "names"
// instead of a single "name", and resolvers are {"addrs": [...]} written as
// "udp://host:port" or "tcp://host:port". The panel stored v26.9.30's objects
// ({"name"}, {"type", "settings": {"addr"}}) and, before that, plain strings,
// where a resolver read "name[:type]+udp://addr". The core ignores all of
// these silently, leaving xDNS without domains or resolvers.

var xdnsRecordTypes = map[string]float64{"a": 1, "cname": 5, "txt": 16, "aaaa": 28}

// UpgradeXDNSMasks rewrites every xDNS mask in a stream settings map to the
// v26.10.10 schema and reports whether anything changed.
func UpgradeXDNSMasks(stream map[string]any) bool {
	finalmask, _ := stream["finalmask"].(map[string]any)
	udp, _ := finalmask["udp"].([]any)
	changed := false
	for _, mask := range udp {
		m, _ := mask.(map[string]any)
		if m["type"] != "xdns" {
			continue
		}
		if settings, _ := m["settings"].(map[string]any); settings != nil && upgradeXDNSSettings(settings) {
			changed = true
		}
	}
	return changed
}

func upgradeXDNSSettings(settings map[string]any) bool {
	changed := false
	var domains []any
	var addrs []any

	// addType records a resolver's record type on the domain holding name,
	// adding that domain when no domain names it yet.
	addType := func(name string, recordType float64) {
		for _, d := range domains {
			domain, _ := d.(map[string]any)
			names, _ := domain["names"].([]any)
			for _, n := range names {
				if n != name {
					continue
				}
				types, _ := domain["types"].([]any)
				for _, t := range types {
					if t == recordType {
						return
					}
				}
				domain["types"] = append(types, recordType)
				return
			}
		}
		domains = append(domains, map[string]any{"names": []any{name}, "types": []any{recordType}})
	}

	var listed []any
	if d, ok := settings["domain"]; ok {
		delete(settings, "domain")
		changed = true
		if s, ok := d.(string); ok {
			listed = append(listed, s)
		} else if list, ok := d.([]any); ok {
			listed = append(listed, list...)
		}
	}
	if list, ok := settings["domains"].([]any); ok {
		listed = append(listed, list...)
	}
	for _, d := range listed {
		switch domain := d.(type) {
		case string:
			if domain != "" {
				domains = append(domains, map[string]any{"names": []any{domain}})
			}
			changed = true
		case map[string]any:
			if _, ok := domain["names"]; !ok {
				if name, _ := domain["name"].(string); name != "" {
					domain["names"] = []any{name}
				}
				delete(domain, "name")
				changed = true
			}
			domains = append(domains, domain)
		}
	}

	var resolvers []any
	stored, _ := settings["resolvers"].([]any)
	for _, r := range stored {
		switch resolver := r.(type) {
		case string:
			changed = true
			head, addr, ok := strings.Cut(resolver, "+")
			if !ok || !strings.Contains(addr, "://") {
				continue
			}
			name, recordType, _ := strings.Cut(head, ":")
			code, ok := xdnsRecordTypes[strings.ToLower(recordType)]
			if !ok {
				code = 16
			}
			if name != "" {
				addType(name, code)
			}
			addrs = append(addrs, addr)
		case map[string]any:
			if _, ok := resolver["addrs"]; ok {
				resolvers = append(resolvers, resolver)
				continue
			}
			changed = true
			inner, _ := resolver["settings"].(map[string]any)
			addr, _ := inner["addr"].(string)
			if addr == "" {
				continue
			}
			network, _ := resolver["type"].(string)
			if network == "" {
				network = "udp"
			}
			addrs = append(addrs, network+"://"+addr)
		}
	}
	if !changed {
		return false
	}

	if len(addrs) > 0 {
		resolvers = append(resolvers, map[string]any{"addrs": addrs})
	}
	if len(domains) > 0 {
		settings["domains"] = domains
	} else {
		delete(settings, "domains")
	}
	if len(resolvers) > 0 {
		settings["resolvers"] = resolvers
	} else {
		delete(settings, "resolvers")
	}
	return true
}

// DropServerMasks removes the masks of an inbound that are not for its clients,
// so share links and subscriptions leave them out: "filter" would hand them the
// server's IP lists, and "proxy-protocol" reads the header of a relay in front
// of the inbound, which a client would have to fill in with its own address.
// The players an XMC mask allows go too.
func DropServerMasks(stream map[string]any) {
	finalmask, _ := stream["finalmask"].(map[string]any)
	if finalmask == nil {
		return
	}
	for _, key := range []string{"tcp", "udp"} {
		masks, ok := finalmask[key].([]any)
		if !ok {
			continue
		}
		kept := make([]any, 0, len(masks))
		for _, mask := range masks {
			m, _ := mask.(map[string]any)
			if m["type"] == "filter" || m["type"] == "proxy-protocol" {
				continue
			}
			settings, _ := m["settings"].(map[string]any)
			if yggdrasil, ok := settings["yggdrasil"].(map[string]any); ok {
				delete(yggdrasil, "allow")
			}
			kept = append(kept, mask)
		}
		if len(kept) > 0 {
			finalmask[key] = kept
		} else {
			delete(finalmask, key)
		}
	}
	if len(finalmask) == 0 {
		delete(stream, "finalmask")
	}
}
