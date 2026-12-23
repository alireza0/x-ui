package xray

import (
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/xtls/xray-core/infra/conf"
	"github.com/xtls/xray-core/transport/internet/finalmask/xdns"
	"golang.org/x/net/idna"
)

// Xray-core v26.12.22 dropped or deprecated several outbound settings the
// panel stored up to v1.16.0, from its form or the API. UpgradeOutboundJSON moves them to what the core
// reads now, for the migration of stored outbounds and for outbounds an import
// or the API still brings in the old form.

// legacyMuxConcurrency is what v26.11.9, the core of v1.16.0, ran a
// "concurrency" of 0 with. It did so with any count up to 128 too, but one that
// was set is what its owner asked for, and stays.
const legacyMuxConcurrency = 128

var legacyServerKeys = map[string]string{
	"vmess":       "vnext",
	"vless":       "vnext",
	"trojan":      "servers",
	"shadowsocks": "servers",
	"socks":       "servers",
	"http":        "servers",
}

// UpgradeOutboundJSON returns the settings, stream settings and mux of an
// outbound in the form Xray-core v26.12.22 reads. A value that needs no change,
// or settings that do not parse, come back as they were; mux is always empty
// after a change, since the core ignores it.
func UpgradeOutboundJSON(protocol, settings, stream, mux string) (string, string, string) {
	protocol = strings.ToLower(protocol) // as the core reads it
	settingsMap, streamMap := map[string]any{}, map[string]any{}
	if settings != "" && json.Unmarshal([]byte(settings), &settingsMap) != nil || settingsMap == nil {
		return settings, stream, mux
	}
	if stream != "" && json.Unmarshal([]byte(stream), &streamMap) != nil {
		return settings, stream, mux
	}
	if streamMap == nil { // a JSON null
		streamMap = map[string]any{}
	}

	settingsChanged := flattenServer(protocol, settingsMap)
	settingsChanged = liftMux(protocol, settingsMap, mux) || settingsChanged
	streamChanged := false
	if protocol == "freedom" {
		settingsChanged = renameFinalRules(settingsMap) || settingsChanged
		_, had := settingsMap["proxyProtocol"]
		streamChanged = moveProxyProtocol(settingsMap, streamMap)
		_, left := settingsMap["proxyProtocol"]
		settingsChanged = settingsChanged || had && !left
	}

	newSettings, newStream := settings, stream
	if settingsChanged {
		raw, err := json.MarshalIndent(settingsMap, "", "  ")
		if err != nil {
			return settings, stream, mux
		}
		newSettings = string(raw)
	}
	if streamChanged {
		raw, err := json.MarshalIndent(streamMap, "", "  ")
		if err != nil {
			return settings, stream, mux
		}
		newStream = string(raw)
	}
	return newSettings, newStream, ""
}

// flattenServer moves the first server of "vnext" or "servers", and the first
// of its users, to the top level of the settings. The core refuses the nested
// form, even as null; older cores used only that first entry, and none of it
// next to a flat address.
func flattenServer(protocol string, settings map[string]any) bool {
	key := legacyServerKeys[protocol]
	nested, ok := settings[key]
	if key == "" || !ok {
		return false
	}
	delete(settings, key)
	if address, _ := settings["address"].(string); address != "" {
		return true
	}
	server := firstOf(nested)
	for name, value := range firstOf(server["users"]) {
		settings[name] = value
	}
	for name, value := range server {
		if name != "users" {
			settings[name] = value
		}
	}
	return true
}

func firstOf(list any) map[string]any {
	entries, _ := list.([]any)
	if len(entries) == 0 {
		return nil
	}
	return mapOf(entries[0])
}

// liftMux writes what a legacy outbound mux switched on as "multiplex" in the
// settings. Only VLESS and VMess have one now.
func liftMux(protocol string, settings map[string]any, mux string) bool {
	if !HasMultiplex(protocol) || settings["multiplex"] != nil {
		return false
	}
	if flow, _ := settings["flow"].(string); flow != "" {
		mux = VisionMux(mux)
	}
	multiplex := MultiplexFromMux(mux)
	if multiplex == nil {
		return false
	}
	settings["multiplex"] = multiplex
	return true
}

// HasMultiplex reports whether the core multiplexes this outbound protocol.
func HasMultiplex(protocol string) bool {
	return protocol == "vless" || protocol == "vmess"
}

// VisionMux is a legacy mux object without its TCP part, or "" when nothing is
// left of it: a server takes only UDP in the mux of a VLESS user with a flow,
// and TCP put there fails.
func VisionMux(mux string) string {
	fields := map[string]any{}
	if mux == "" || json.Unmarshal([]byte(mux), &fields) != nil {
		return ""
	}
	enabled, _ := fields["enabled"].(bool)
	if count, _ := fields["xudpConcurrency"].(float64); !enabled || count <= 0 {
		return ""
	}
	fields["concurrency"] = -1
	raw, err := json.Marshal(fields)
	if err != nil {
		return ""
	}
	return string(raw)
}

// MultiplexFromMux translates a legacy mux object to a "multiplex" one, or
// returns nil when it switches nothing on. A negative count meant "off", which
// the core now refuses. Leaving the count out turns TCP off, but UDP without a
// count of its own shares the connections of TCP; the core has no setting left
// for TCP alone.
func MultiplexFromMux(mux string) map[string]any {
	var legacy struct {
		Enabled         bool   `json:"enabled"`
		Concurrency     int    `json:"concurrency"`
		XudpConcurrency int    `json:"xudpConcurrency"`
		XudpProxyUDP443 string `json:"xudpProxyUDP443"`
	}
	if mux == "" || json.Unmarshal([]byte(mux), &legacy) != nil || !legacy.Enabled {
		return nil
	}
	multiplex := map[string]any{}
	if legacy.Concurrency == 0 {
		legacy.Concurrency = legacyMuxConcurrency
	}
	if legacy.Concurrency > 0 {
		multiplex["maxInnerConns"] = legacy.Concurrency
	}
	if legacy.XudpConcurrency > 0 {
		multiplex["xudpMaxInnerConns"] = legacy.XudpConcurrency
	}
	if len(multiplex) == 0 {
		return nil
	}
	if legacy.XudpProxyUDP443 != "" {
		multiplex["xudpProxyUDP443"] = legacy.XudpProxyUDP443
	}
	return multiplex
}

// renameFinalRules renames freedom's "finalRules" to "firewall". The core takes
// "firewall" when both are there.
func renameFinalRules(settings map[string]any) bool {
	rules, ok := settings["finalRules"]
	if !ok {
		return false
	}
	delete(settings, "finalRules")
	if settings["firewall"] == nil && rules != nil {
		settings["firewall"] = rules
	}
	return true
}

// moveProxyProtocol turns freedom's "proxyProtocol" into the finalmask the core
// runs it as, behind any other TCP mask, and reports whether it added one.
func moveProxyProtocol(settings, stream map[string]any) bool {
	value, ok := settings["proxyProtocol"]
	if !ok {
		return false
	}
	version, _ := value.(float64)
	if version != 1 && version != 2 {
		delete(settings, "proxyProtocol")
		return false
	}
	if stream["finalmask"] == nil {
		stream["finalmask"] = map[string]any{}
	}
	finalmask := mapOf(stream["finalmask"])
	if finalmask == nil {
		return false
	}
	delete(settings, "proxyProtocol")
	masks, _ := finalmask["tcp"].([]any)
	for _, mask := range masks {
		if mapOf(mask)["type"] == "proxy-protocol" {
			return false
		}
	}
	finalmask["tcp"] = append(masks, map[string]any{
		"type":     "proxy-protocol",
		"settings": map[string]any{"version": version},
	})
	return true
}

// FixRefusedStreamValues rewrites stream settings Xray-core v26.12.22 began to
// refuse, which keeps all of Xray from starting: the "brutal" congestion, made
// for Hysteria, on XHTTP and in xDNS resolvers, and an XHTTP
// "scMaxEachPostBytes" range starting below 1. Older cores crashed on that
// congestion, so "bbr" takes its place. It reports whether anything changed.
func FixRefusedStreamValues(stream map[string]any) bool {
	finalmask := mapOf(stream["finalmask"])
	changed := false
	udpMasks, _ := finalmask["udp"].([]any)
	for _, entry := range udpMasks {
		mask := mapOf(entry)
		if mask["type"] != "xdns" {
			continue
		}
		resolvers, _ := mapOf(mask["settings"])["resolvers"].([]any)
		for _, resolver := range resolvers {
			changed = replaceBrutal(mapOf(mapOf(resolver)["quicConfig"])) || changed
		}
	}
	// the core reads "method" before "network"
	network, _ := stream["method"].(string)
	if network == "" {
		network, _ = stream["network"].(string)
	}
	network = strings.ToLower(network)
	if network == "xhttp" || network == "splithttp" {
		changed = replaceBrutal(mapOf(finalmask["quicParams"])) || changed
	}
	for _, settings := range xhttpObjects(stream) {
		changed = raisePostBytes(settings) || changed
		if download := mapOf(settings["downloadSettings"]); download != nil {
			changed = FixRefusedStreamValues(download) || changed
		}
	}
	return changed
}

// xhttpObjects lists the objects of a stream that hold XHTTP settings, under
// either name the core reads them by.
func xhttpObjects(stream map[string]any) []map[string]any {
	var objects []map[string]any
	for _, key := range []string{"xhttpSettings", "splithttpSettings"} {
		xhttp := mapOf(stream[key])
		for _, settings := range []map[string]any{xhttp, mapOf(xhttp["extra"])} {
			if settings != nil {
				objects = append(objects, settings)
			}
		}
	}
	return objects
}

// maxXMCPassword is the longest XMC password, in bytes, the core takes.
const maxXMCPassword = 113

// ShortenXMCPasswords cuts the passwords of XMC masks to what Xray-core
// v26.12.22 takes; a longer one keeps all of Xray from starting. No client ever
// got through such a mask, so nothing that worked changes, and both ends come
// to the same password. It is for stored rows: a new one is refused when saved.
func ShortenXMCPasswords(stream map[string]any) bool {
	changed := false
	masks, _ := mapOf(stream["finalmask"])["tcp"].([]any)
	for _, entry := range masks {
		mask := mapOf(entry)
		settings := mapOf(mask["settings"])
		password, _ := settings["password"].(string)
		if mask["type"] != "xmc" || len(password) <= maxXMCPassword {
			continue
		}
		end := maxXMCPassword
		for !utf8.RuneStart(password[end]) {
			end--
		}
		settings["password"] = password[:end]
		changed = true
	}
	for _, settings := range xhttpObjects(stream) {
		if download := mapOf(settings["downloadSettings"]); download != nil {
			changed = ShortenXMCPasswords(download) || changed
		}
	}
	return changed
}

// maxDNSLabel is the longest part of a domain between two dots, in bytes.
const maxDNSLabel = 63

// FixXDNSNames makes the names of xDNS masks ones Xray-core v26.12.22 takes: it
// refuses a name that is empty, has an empty part or one of more than 63 bytes,
// or is over the limits of its domain, which keeps all of Xray from starting.
// Such a mask never worked, and with the name dnsName puts there it stays that
// way instead of leaving the port without it.
// Like ShortenXMCPasswords, it is for stored rows.
func FixXDNSNames(stream map[string]any) bool {
	changed := false
	masks, _ := mapOf(stream["finalmask"])["udp"].([]any)
	for _, entry := range masks {
		mask := mapOf(entry)
		if mask["type"] != "xdns" {
			continue
		}
		domains, _ := mapOf(mask["settings"])["domains"].([]any)
		for _, domain := range domains {
			names, _ := mapOf(domain)["names"].([]any)
			for i, name := range names {
				if name, ok := name.(string); ok {
					if fixed := dnsName(name, mapOf(domain)); fixed != name {
						names[i] = fixed
						changed = true
					}
				}
			}
		}
	}
	for _, settings := range xhttpObjects(stream) {
		if download := mapOf(settings["downloadSettings"]); download != nil {
			changed = FixXDNSNames(download) || changed
		}
	}
	return changed
}

// dnsName returns the name as it is when the core takes it within the domain's
// limits, else with its long parts cut, else a reserved name that is nobody's.
// Limits that leave no room for any name are not its business.
func dnsName(name string, domain map[string]any) string {
	limit := func(key string, unset int) int {
		if value, _ := domain[key].(float64); value > 0 {
			return int(value)
		}
		return unset
	}
	taken := func(name string) bool {
		_, err := xdns.NewDomain(name, limit("lenLimit", 255), limit("labelLimit", maxDNSLabel), []uint16{16}, 0, "")
		return err == nil
	}
	if taken(name) {
		return name
	}
	if ascii, err := idna.ToASCII(name); err == nil {
		labels := strings.Split(strings.Trim(ascii, "."), ".")
		for i, label := range labels {
			labels[i] = label[:min(len(label), maxDNSLabel)]
		}
		// cutting the encoded form of other scripts can leave a broken one
		if cut := strings.Join(labels, "."); taken(cut) {
			return cut
		}
	}
	if taken("invalid") {
		return "invalid"
	}
	return name
}

func replaceBrutal(quic map[string]any) bool {
	if congestion, _ := quic["congestion"].(string); !strings.EqualFold(congestion, "brutal") {
		return false
	}
	quic["congestion"] = "bbr"
	return true
}

// raisePostBytes lifts a "scMaxEachPostBytes" range starting at 0 or below to
// start at 1. A plain 0 asks for the core's default and stays.
func raisePostBytes(xhttp map[string]any) bool {
	var text string
	switch value := xhttp["scMaxEachPostBytes"].(type) {
	case string:
		text = value
	case float64:
		text = strconv.FormatFloat(value, 'f', -1, 64)
	default:
		return false
	}
	left, right, err := conf.ParseRangeString(text)
	if err != nil {
		return false
	}
	from, to := min(left, right), max(left, right)
	if from > 0 || from == 0 && to == 0 {
		return false
	}
	if to <= 0 {
		delete(xhttp, "scMaxEachPostBytes")
	} else {
		xhttp["scMaxEachPostBytes"] = "1-" + strconv.Itoa(to)
	}
	return true
}
