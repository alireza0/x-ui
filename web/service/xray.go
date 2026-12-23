package service

import (
	"encoding/json"
	"errors"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/alireza0/x-ui/database/model"
	"github.com/alireza0/x-ui/logger"
	"github.com/alireza0/x-ui/util/json_util"
	"github.com/alireza0/x-ui/xray"

	"go.uber.org/atomic"
)

var (
	p                 *xray.Process
	lock              sync.Mutex
	isNeedXrayRestart atomic.Bool
	isCoreOutOfStep   atomic.Bool
	result            string
)

var xrayClientKeys = map[string]struct{}{
	"email":    {},
	"id":       {},
	"password": {},
	"flow":     {},
	"method":   {},
	"auth":     {},
	"pass":     {},
	"reverse":  {},
}

var xrayWireguardPeerKeys = map[string]struct{}{
	"email":        {},
	"publicKey":    {},
	"preSharedKey": {},
	"allowedIPs":   {},
	"keepAlive":    {},
}

type XrayService struct {
	inboundService     InboundService
	outboundService    OutboundService
	routingRuleService RoutingRuleService
	settingService     SettingService
	xraySettingService XraySettingService
	xrayAPI            xray.XrayAPI
}

func (s *XrayService) IsXrayRunning() bool {
	return p != nil && p.IsRunning()
}

func (s *XrayService) GetXrayErr() error {
	if p == nil {
		return nil
	}

	err := p.GetErr()
	if err == nil {
		return nil
	}

	if runtime.GOOS == "windows" && err.Error() == "exit status 1" {
		// exit status 1 on Windows means that Xray process was killed
		// as we kill process to stop in on Windows, this is not an error
		return nil
	}

	return err
}

func (s *XrayService) GetXrayResult() string {
	if result != "" {
		return result
	}
	if s.IsXrayRunning() {
		return ""
	}
	if p == nil {
		return ""
	}

	result = p.GetResult()

	if runtime.GOOS == "windows" && result == "exit status 1" {
		// exit status 1 on Windows means that Xray process was killed
		// as we kill process to stop in on Windows, this is not an error
		return ""
	}

	return result
}

func (s *XrayService) GetXrayVersion() string {
	if p == nil {
		return "Unknown"
	}
	return p.GetVersion()
}

// ssServesServerKeyAlone reports whether a Shadowsocks inbound without users
// would accept anyone holding its server key: the multi-user Shadowsocks 2022
// methods fall back to a single-user server on that key. The legacy methods
// just serve nobody, and 2022-blake3-chacha20-poly1305, which has no
// multi-user mode, is meant to run on the key.
func ssServesServerKeyAlone(settings map[string]interface{}) bool {
	method, _ := settings["method"].(string)
	method = strings.ToLower(method)
	return strings.HasPrefix(method, "2022-") && method != "2022-blake3-chacha20-poly1305"
}

func (s *XrayService) GetXrayConfig() (*xray.Config, error) {
	templateConfig, err := s.settingService.GetXrayConfigTemplate()
	if err != nil {
		return nil, err
	}

	xrayConfig := &xray.Config{}
	err = json.Unmarshal([]byte(templateConfig), xrayConfig)
	if err != nil {
		return nil, err
	}

	err = s.xraySettingService.ensureLocalLogFile(xrayConfig, false)
	if err != nil {
		return nil, err
	}

	s.inboundService.AddTraffic(nil, nil)

	inbounds, err := s.inboundService.GetAllInbounds()
	if err != nil {
		return nil, err
	}
	for _, inbound := range inbounds {
		if !inbound.Enable {
			continue
		}
		inboundConfig, include, err := coreInbound(inbound)
		if err != nil {
			return nil, err
		}
		if include {
			xrayConfig.InboundConfigs = append(xrayConfig.InboundConfigs, *inboundConfig)
		}
	}

	xrayConfig.OutboundConfigs = []xray.OutboundConfig{}

	outbounds, err := s.outboundService.GetAllOutbounds()
	if err != nil {
		return nil, err
	}
	for _, outbound := range outbounds {
		stream := map[string]any{}
		if outbound.StreamSettings != "" && json.Unmarshal([]byte(outbound.StreamSettings), &stream) == nil && xray.NormalizeStream(stream) {
			if sorted, err := json.Marshal(stream); err == nil {
				outbound.StreamSettings = string(sorted)
			}
		}
		outboundConfig := outbound.GenXrayOutboundConfig()
		xrayConfig.OutboundConfigs = append(xrayConfig.OutboundConfigs, *outboundConfig)
	}
	mergedRouting, err := s.mergeRoutingRules(xrayConfig.RouterConfig)
	if err != nil {
		return nil, err
	}
	xrayConfig.RouterConfig = mergedRouting
	xrayConfig.DNSConfig = dnsWithServer(xrayConfig.DNSConfig)

	return xrayConfig, nil
}

// dnsWithServer names the system resolver in a DNS section without servers,
// which is what turning DNS on in the panel stores. The core falls back to the
// same resolver there, but in v26.12.22 without a timeout, so every lookup
// fails at once.
func dnsWithServer(raw json_util.RawMessage) json_util.RawMessage {
	var dns map[string]any
	if len(raw) == 0 || json.Unmarshal(raw, &dns) != nil || dns == nil {
		return raw
	}
	if servers, ok := dns["servers"].([]any); dns["servers"] != nil && (!ok || len(servers) > 0) {
		return raw
	}
	// a DNS script finds the core's own fallback under this ID
	dns["servers"] = []any{map[string]any{"id": "localhost", "address": "localhost"}}
	modified, err := json.Marshal(dns)
	if err != nil {
		return raw
	}
	return json_util.RawMessage(modified)
}

func (s *XrayService) mergeRoutingRules(routerConfig json_util.RawMessage) (json_util.RawMessage, error) {
	routing := map[string]interface{}{}
	if len(routerConfig) > 0 {
		json.Unmarshal(routerConfig, &routing)
	}
	// A routing script picks the outbound itself, and Xray-core refuses it
	// next to rules or a domain strategy, so the stored rules stay out of the
	// config while one is set.
	if script, _ := routing["script"].(string); script != "" {
		delete(routing, "rules")
		delete(routing, "domainStrategy")
	} else {
		ruleList, err := s.routingRuleService.BuildDbRulesArray()
		if err != nil {
			return nil, err
		}
		routing["rules"] = ruleList
	}
	b, err := json.Marshal(routing)
	if err != nil {
		return nil, err
	}
	return json_util.RawMessage(b), nil
}

func (s *XrayService) GetXrayTraffic() ([]*xray.Traffic, []*xray.ClientTraffic, error) {
	if !s.IsXrayRunning() {
		return nil, nil, errors.New("xray is not running")
	}
	if err := s.xrayAPI.Init(p.GetAPIAddr()); err != nil {
		return nil, nil, err
	}
	defer s.xrayAPI.Close()
	return s.xrayAPI.GetTraffic(true)
}

func (s *XrayService) RefreshOnlineUsersCache() error {
	if !s.IsXrayRunning() {
		ClearOnlineUsersCache()
		return nil
	}
	if err := s.xrayAPI.Init(p.GetAPIAddr()); err != nil {
		return err
	}
	defer s.xrayAPI.Close()

	users, err := s.xrayAPI.GetUsersOnlineInfo()
	if err != nil {
		return err
	}
	SetOnlineUsersCache(filterActiveOnlineUsers(users, time.Now()))
	return nil
}

func (s *XrayService) GetOnlineUsers() []xray.OnlineUserInfo {
	return GetOnlineUsersCache()
}

func (s *XrayService) RestartXray(isForce bool) error {
	lock.Lock()
	defer lock.Unlock()
	logger.Debug("restart xray, force:", isForce)

	xrayConfig, err := s.GetXrayConfig()
	if err != nil {
		return err
	}

	if p != nil && p.IsRunning() {
		if !isForce && !coreDiffers(p.GetConfig(), xrayConfig) {
			logger.Debug("It does not need to restart xray")
			return nil
		}
		p.Stop()
	}

	isCoreOutOfStep.Store(false)
	p = xray.NewProcess(xrayConfig)
	result = ""
	err = p.Start()
	if err != nil {
		return err
	}
	return nil
}

// coreDiffers reports whether a restart would change anything for a core that
// was started with one config and should have the other.
func coreDiffers(started, wanted *xray.Config) bool {
	return isCoreOutOfStep.Load() || !started.Equals(wanted)
}

func (s *XrayService) StopXray() error {
	lock.Lock()
	defer lock.Unlock()
	logger.Debug("stop xray")
	ClearOnlineUsersCache()
	if s.IsXrayRunning() {
		return p.Stop()
	}
	return errors.New("xray is not running")
}

func (s *XrayService) SetToNeedRestart() {
	isNeedXrayRestart.Store(true)
}

// restartOutOfStep asks for a restart that is not skipped for an equal config:
// the core is not what its config says, after a change that then was not
// saved or without an inbound it should have.
func restartOutOfStep() {
	isCoreOutOfStep.Store(true)
	isNeedXrayRestart.Store(true)
}

func (s *XrayService) IsNeedRestartAndSetFalse() bool {
	return isNeedXrayRestart.CompareAndSwap(true, false)
}

// coreInbound turns a stored inbound into the config the core gets: no
// disabled clients, no panel-only keys, no share link settings. It reports
// whether the inbound goes to the core at all.
func coreInbound(inbound *model.Inbound) (*xray.InboundConfig, bool, error) {
	include := true
	// get settings clients
	settings := map[string]interface{}{}
	json.Unmarshal([]byte(inbound.Settings), &settings)
	clients, ok := settings["clients"].([]interface{})
	if ok {
		ranOut := map[string]bool{}
		for _, clientTraffic := range inbound.ClientStats {
			if !clientTraffic.Enable {
				ranOut[clientTraffic.Email] = true
			}
		}

		// clear client config for additional parameters; an empty list, not
		// null, which the core reads as a single-user Shadowsocks server
		final_clients := []interface{}{}
		for _, client := range clients {

			c := client.(map[string]interface{})

			if email, ok := c["email"].(string); ok && ranOut[email] {
				continue
			}
			if c["enable"] != nil {
				if enable, ok := c["enable"].(bool); ok && !enable {
					continue
				}
			}
			allowedKeys := xrayClientKeys
			if inbound.Protocol == model.Wireguard {
				allowedKeys = xrayWireguardPeerKeys
			}
			for key := range c {
				if _, keep := allowedKeys[key]; !keep {
					delete(c, key)
				}
				if flow, ok := c["flow"].(string); ok && flow == "xtls-rprx-vision-udp443" {
					c["flow"] = "xtls-rprx-vision"
				}
			}
			final_clients = append(final_clients, interface{}(c))
		}

		// Shadowsocks 2022 with no users serves the server key alone, which
		// every user's link contains, so it is left out until one is enabled
		// again (adding that user through the API fails and restarts Xray).
		if len(final_clients) == 0 && inbound.Protocol == model.Shadowsocks && ssServesServerKeyAlone(settings) {
			logger.Info("inbound ", inbound.Tag, " left out: no enabled Shadowsocks 2022 user")
			include = false
		}

		settings["clients"] = final_clients
		modifiedSettings, err := json.MarshalIndent(settings, "", "  ")
		if err != nil {
			return nil, false, err
		}

		inbound.Settings = string(modifiedSettings)
	}

	if len(inbound.StreamSettings) > 0 {
		// Unmarshal stream JSON
		var stream map[string]interface{}
		json.Unmarshal([]byte(inbound.StreamSettings), &stream)

		// Remove the "settings" field under "tlsSettings" and "realitySettings"
		tlsSettings, ok1 := stream["tlsSettings"].(map[string]interface{})
		realitySettings, ok2 := stream["realitySettings"].(map[string]interface{})
		if ok1 || ok2 {
			if ok1 {
				delete(tlsSettings, "settings")
			} else if ok2 {
				delete(realitySettings, "settings")
			}
		}

		delete(stream, "externalProxy")
		// Port hopping is client-only now; the range only feeds share links.
		xray.TakeUDPHop(stream)
		// a stream saved by an older panel may keep masks or placements
		// the core refuses
		xray.NormalizeStream(stream)

		newStream, err := json.MarshalIndent(stream, "", "  ")
		if err != nil {
			return nil, false, err
		}
		inbound.StreamSettings = string(newStream)
	}

	return inbound.GenXrayInboundConfig(), include, nil
}
