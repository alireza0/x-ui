package xray

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"strings"

	"github.com/alireza0/x-ui/util/common"

	"github.com/xtls/xray-core/infra/conf"
)

// An inbound or outbound the core refuses keeps all of Xray from starting,
// and so does one that makes it panic once running. Both are checked before
// they are saved, with the core's own config code and with the runtime rules
// it only applies later.

// CheckInboundForCore builds an inbound, as it goes to the core, with
// Xray-core's config code.
func CheckInboundForCore(inbound *InboundConfig) error {
	raw, err := json.Marshal(inbound)
	if err != nil {
		return err
	}
	raw, err = withoutCertificateFiles(raw)
	if err != nil {
		return err
	}
	// sniffing exclusions and the like name geoip and geosite entries
	ensureGeodataAssetPath()
	detour := new(conf.InboundDetourConfig)
	if err := json.Unmarshal(raw, detour); err != nil {
		return coreError(err)
	}
	if err := buildSafely(func() error { _, err := detour.Build(); return err }); err != nil {
		return coreError(err)
	}
	if err := checkServerMasks(inbound.StreamSettings); err != nil {
		return err
	}
	if inbound.Protocol == "wireguard" {
		if err := checkWireGuardAddresses(inbound.Settings); err != nil {
			return err
		}
	}
	return checkVLESSTestseed(inbound.Protocol, inbound.Settings)
}

// CheckOutboundForCore builds an outbound, as it goes to the core, with
// Xray-core's config code.
func CheckOutboundForCore(outbound *OutboundConfig) error {
	raw, err := json.Marshal(outbound)
	if err != nil {
		return err
	}
	raw, err = withoutCertificateFiles(raw)
	if err != nil {
		return err
	}
	ensureGeodataAssetPath()
	detour := new(conf.OutboundDetourConfig)
	if err := json.Unmarshal(raw, detour); err != nil {
		return coreError(err)
	}
	if err := buildSafely(func() error { _, err := detour.Build(); return err }); err != nil {
		return coreError(err)
	}
	if err := checkVLESSTestseed(outbound.Protocol, outbound.Settings); err != nil {
		return err
	}
	if outbound.Protocol == "wireguard" {
		return checkWireGuardAddresses(outbound.Settings)
	}
	return nil
}

func coreError(err error) error {
	return common.NewErrorf("Xray-core refuses this config: %v", err)
}

// buildSafely turns a panic of the core's config code into an error.
func buildSafely(build func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%v", r)
		}
	}()
	return build()
}

// withoutCertificateFiles leaves certificates kept in files out of the check:
// the core reads them only when it starts, and they may not be there yet.
func withoutCertificateFiles(raw []byte) ([]byte, error) {
	var config map[string]json.RawMessage
	if err := json.Unmarshal(raw, &config); err != nil {
		return nil, err
	}
	var stream map[string]any
	if json.Unmarshal(config["streamSettings"], &stream) != nil {
		return raw, nil
	}
	tlsSettings, _ := stream["tlsSettings"].(map[string]any)
	certs, _ := tlsSettings["certificates"].([]any)
	if len(certs) == 0 {
		return raw, nil
	}
	kept := make([]any, 0, len(certs))
	for _, cert := range certs {
		c, _ := cert.(map[string]any)
		if c["certificateFile"] != nil || c["keyFile"] != nil {
			continue
		}
		kept = append(kept, cert)
	}
	tlsSettings["certificates"] = kept
	streamRaw, err := json.Marshal(stream)
	if err != nil {
		return nil, err
	}
	config["streamSettings"] = streamRaw
	return json.Marshal(config)
}

// checkServerMasks refuses the UDP masks that only a client can have. The core
// builds such an inbound and then fails to open it, which stops all of Xray.
func checkServerMasks(stream []byte) error {
	var parsed struct {
		Finalmask struct {
			UDP []struct {
				Type string `json:"type"`
			} `json:"udp"`
		} `json:"finalmask"`
	}
	json.Unmarshal(stream, &parsed)
	for _, mask := range parsed.Finalmask.UDP {
		if kind := strings.ToLower(mask.Type); kind == "turn" || kind == "udphop" {
			return common.NewErrorf("the %q mask is only for outbounds", kind)
		}
	}
	return nil
}

// checkVLESSTestseed refuses a Vision padding seed the core panics on: it
// draws random numbers below the second and the fourth value, which must
// therefore be above zero.
func checkVLESSTestseed(protocol string, settings []byte) error {
	if protocol != "vless" || len(settings) == 0 {
		return nil
	}
	var parsed struct {
		Testseed []int64 `json:"testseed"`
		Clients  []struct {
			Testseed []int64 `json:"testseed"`
		} `json:"clients"`
	}
	if json.Unmarshal(settings, &parsed) != nil {
		return nil
	}
	seeds := [][]int64{parsed.Testseed}
	for _, client := range parsed.Clients {
		seeds = append(seeds, client.Testseed)
	}
	for _, seed := range seeds {
		if len(seed) >= 4 && (seed[1] <= 0 || seed[3] <= 0) {
			return common.NewError(`VLESS "testseed": the second and the fourth value must be above 0`)
		}
	}
	return nil
}

// checkWireGuardAddresses refuses the addresses a WireGuard outbound only
// parses once it is dialled: a bad "remoteDNS" makes the core panic, a bad
// "address" fails every connection.
func checkWireGuardAddresses(settings []byte) error {
	var parsed struct {
		Address   []string `json:"address"`
		RemoteDNS []string `json:"remoteDNS"`
	}
	if json.Unmarshal(settings, &parsed) != nil {
		return nil
	}
	for _, address := range parsed.Address {
		if _, err := netip.ParseAddr(address); err == nil {
			continue
		}
		if _, err := netip.ParsePrefix(address); err != nil {
			return common.NewErrorf(`WireGuard "address" %q is not an IP or a CIDR`, strings.TrimSpace(address))
		}
	}
	for _, dns := range parsed.RemoteDNS {
		if _, err := netip.ParseAddr(dns); err != nil {
			return common.NewErrorf(`WireGuard "remoteDNS" %q is not an IP address`, dns)
		}
	}
	return nil
}
