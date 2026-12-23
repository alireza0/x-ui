package xray

import (
	"encoding/json"
	"strconv"
	"strings"

	"github.com/xtls/xray-core/infra/conf"
)

// Xray-core v26.12.22 dropped or deprecated several outbound settings the
// panel saved up to v1.16.0. UpgradeOutboundJSON moves them to what the core
// reads now, for the migration of stored outbounds and for outbounds an import
// or the API still brings in the old form.

// legacyMuxConcurrency is what older cores ran a "concurrency" of 0 with.
const legacyMuxConcurrency = 8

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
	settingsMap, streamMap := map[string]any{}, map[string]any{}
	if settings != "" && json.Unmarshal([]byte(settings), &settingsMap) != nil || settingsMap == nil {
		return settings, stream, mux
	}
	if stream != "" && json.Unmarshal([]byte(stream), &streamMap) != nil || streamMap == nil {
		return settings, stream, mux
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

// MultiplexFromMux translates a legacy mux object to a "multiplex" one, or
// returns nil when it switches nothing on. A negative count meant "off", which
// the core now refuses, and leaving the count out means "off" to it.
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
	xhttp := mapOf(stream["xhttpSettings"])
	for _, settings := range []map[string]any{xhttp, mapOf(xhttp["extra"])} {
		if settings == nil {
			continue
		}
		changed = raisePostBytes(settings) || changed
		if download := mapOf(settings["downloadSettings"]); download != nil {
			changed = FixRefusedStreamValues(download) || changed
		}
	}
	return changed
}

func replaceBrutal(quic map[string]any) bool {
	if quic["congestion"] != "brutal" {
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
