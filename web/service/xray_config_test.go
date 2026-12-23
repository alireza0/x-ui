package service

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/alireza0/x-ui/database"
	"github.com/alireza0/x-ui/database/model"
)

// Shadowsocks 2022 with no users runs a single-user server on the server key,
// which every user's link contains, so an inbound whose users are all disabled
// must not reach the core at all; the other methods get an empty user list
// instead of null, which the core would also read as a single-user server.
func TestXrayConfigShadowsocksWithoutEnabledUsers(t *testing.T) {
	newSettingService(t)
	db := database.GetDB()
	seed := []*model.Inbound{
		{UserId: 1, Port: 1001, Tag: "ss2022", Protocol: model.Shadowsocks, Enable: true,
			Settings: `{"method":"2022-blake3-aes-128-gcm","password":"c2VydmVyLWtleS0xNmJ5dA==","network":"tcp,udp",
				"clients":[{"email":"off","password":"dXNlci1rZXktMTZieXRlcw==","enable":false}]}`},
		{UserId: 1, Port: 1002, Tag: "legacy", Protocol: model.Shadowsocks, Enable: true,
			Settings: `{"method":"aes-256-gcm","network":"tcp,udp",
				"clients":[{"email":"off2","method":"aes-256-gcm","password":"p","enable":false}]}`},
		{UserId: 1, Port: 1003, Tag: "chacha", Protocol: model.Shadowsocks, Enable: true,
			Settings: `{"method":"2022-blake3-chacha20-poly1305","password":"MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=","network":"tcp,udp","clients":[]}`},
	}
	for _, inbound := range seed {
		if err := db.Create(inbound).Error; err != nil {
			t.Fatalf("seed %s: %v", inbound.Tag, err)
		}
	}

	config, err := (&XrayService{}).GetXrayConfig()
	if err != nil {
		t.Fatalf("GetXrayConfig: %v", err)
	}
	settings := map[string]map[string]any{}
	for _, inbound := range config.InboundConfigs {
		parsed := map[string]any{}
		if err := json.Unmarshal(inbound.Settings, &parsed); err != nil {
			t.Fatalf("%s settings: %v", inbound.Tag, err)
		}
		settings[inbound.Tag] = parsed
	}

	if _, ok := settings["ss2022"]; ok {
		t.Fatal("a Shadowsocks 2022 inbound without enabled users reached the core")
	}
	if clients, ok := settings["legacy"]["clients"].([]any); !ok || len(clients) != 0 {
		t.Fatalf("legacy Shadowsocks clients = %#v, want []", settings["legacy"]["clients"])
	}
	if _, ok := settings["chacha"]; !ok {
		t.Fatal("the single-user 2022-blake3-chacha20-poly1305 inbound was left out")
	}
}

// Inbounds and outbounds saved or imported from v1.13.0-v1.15.0 can keep the
// socket UDP masks first, which the core refuses; the config is sorted on the
// way out whatever the database holds.
func TestXrayConfigSortsUDPMasks(t *testing.T) {
	newSettingService(t)
	db := database.GetDB()
	const wrong = `{"network":"kcp","finalmask":{"udp":[{"type":"xicmp","settings":{}},{"type":"salamander","settings":{"password":"x"}}]}}`
	if err := db.Create(&model.Inbound{UserId: 1, Port: 1001, Tag: "kcp", Protocol: model.VLESS, Enable: true,
		Settings: `{"clients":[],"decryption":"none"}`, StreamSettings: wrong}).Error; err != nil {
		t.Fatalf("seed inbound: %v", err)
	}
	if err := db.Create(&model.Outbound{Tag: "hy", Protocol: "hysteria", Settings: `{}`,
		StreamSettings: `{"network":"hysteria","finalmask":{"udp":[{"type":"udphop","settings":{}},{"type":"salamander","settings":{"password":"x"}}]}}`}).Error; err != nil {
		t.Fatalf("seed outbound: %v", err)
	}

	config, err := (&XrayService{}).GetXrayConfig()
	if err != nil {
		t.Fatalf("GetXrayConfig: %v", err)
	}
	lastMask := func(raw []byte) any {
		var stream struct {
			Finalmask struct {
				UDP []struct {
					Type string `json:"type"`
				} `json:"udp"`
			} `json:"finalmask"`
		}
		if err := json.Unmarshal(raw, &stream); err != nil {
			t.Fatalf("stream: %v", err)
		}
		return stream.Finalmask.UDP[len(stream.Finalmask.UDP)-1].Type
	}
	checked := 0
	for _, inbound := range config.InboundConfigs {
		if inbound.Tag == "kcp" {
			checked++
			if lastMask(inbound.StreamSettings) != "xicmp" {
				t.Fatalf("inbound masks not sorted: %s", inbound.StreamSettings)
			}
		}
	}
	for _, outbound := range config.OutboundConfigs {
		if outbound.Tag == "hy" {
			checked++
			if lastMask(outbound.StreamSettings) != "udphop" {
				t.Fatalf("outbound masks not sorted: %s", outbound.StreamSettings)
			}
		}
	}
	if checked != 2 {
		t.Fatalf("checked %d of the 2 seeded streams", checked)
	}
}

// An inbound or outbound saved through the API, or imported from an older
// panel, reaches the running core as saved, so it is normalized on save.
func TestSaveNormalizesStreams(t *testing.T) {
	newSettingService(t)
	stale := `{"network":"kcp","finalmask":{"udp":[{"type":"xdns","settings":{}},{"type":"salamander","settings":{"password":"x"}}]}}`
	// disabled, as no Xray runs here to take it through the API
	inbound, _, err := (&InboundService{}).AddInbound(&model.Inbound{UserId: 1, Port: 1001, Tag: "kcp", Protocol: model.VLESS, Enable: false,
		Settings: `{"clients":[],"decryption":"none"}`, StreamSettings: stale})
	if err != nil {
		t.Fatalf("AddInbound: %v", err)
	}
	outbound, _, err := (&OutboundService{}).AddOutbound(&model.Outbound{Tag: "xh", Protocol: "vless",
		Settings:       `{"address":"127.0.0.1","port":443,"id":"11111111-2222-3333-4444-555555555555","encryption":"none"}`,
		StreamSettings: `{"network":"xhttp","xhttpSettings":{"mode":"auto","extra":{"uplinkDataPlacement":"query"}}}`})
	if err != nil {
		t.Fatalf("AddOutbound: %v", err)
	}
	var stream struct {
		Finalmask struct {
			UDP []struct {
				Type string `json:"type"`
			} `json:"udp"`
		} `json:"finalmask"`
	}
	if err := json.Unmarshal([]byte(inbound.StreamSettings), &stream); err != nil || stream.Finalmask.UDP[1].Type != "xdns" {
		t.Fatalf("inbound saved unsorted: %s", inbound.StreamSettings)
	}
	if strings.Contains(outbound.StreamSettings, "query") {
		t.Fatalf("outbound saved with a refused placement: %s", outbound.StreamSettings)
	}
}

// An inbound, outbound, routing rule or settings template the core refuses
// keeps all of Xray from starting, so none of them is saved; the core's
// own message says why.
func TestSaveRefusesWhatTheCoreRefuses(t *testing.T) {
	newSettingService(t)
	db := database.GetDB()

	_, _, err := (&InboundService{}).AddInbound(&model.Inbound{UserId: 1, Port: 1001, Tag: "reality", Protocol: model.VLESS, Enable: false,
		Settings: `{"clients":[{"id":"11111111-2222-3333-4444-555555555555","email":"e"}],"decryption":"none"}`,
		StreamSettings: `{"network":"tcp","security":"reality","realitySettings":{"xver":3,"target":"example.com:443","serverNames":["example.com"],
			"privateKey":"aGVsbG8taGVsbG8taGVsbG8taGVsbG8taGVsbG8xMjM","shortIds":["abcd"]}}`})
	if err == nil || !strings.Contains(err.Error(), "xver") {
		t.Errorf("AddInbound = %v, want the core's xver error", err)
	}
	_, _, err = (&OutboundService{}).AddOutbound(&model.Outbound{Tag: "wg", Protocol: "wireguard",
		Settings: `{"secretKey":"aGVsbG8taGVsbG8taGVsbG8taGVsbG8taGVsbG8xMjM=","address":["10.0.0.2/32"],"remoteDNS":["dns.example.com"],
			"peers":[{"publicKey":"aGVsbG8taGVsbG8taGVsbG8taGVsbG8taGVsbG8xMjM=","endpoint":"127.0.0.1:51820"}]}`})
	if err == nil || !strings.Contains(err.Error(), "remoteDNS") {
		t.Errorf("AddOutbound = %v, want the remoteDNS error", err)
	}
	var inbounds, outbounds int64
	db.Model(&model.Inbound{}).Count(&inbounds)
	db.Model(&model.Outbound{}).Where("tag = ?", "wg").Count(&outbounds)
	if inbounds != 0 || outbounds != 0 {
		t.Fatalf("a refused config was saved: %d inbounds, %d outbounds", inbounds, outbounds)
	}

	// with Xray stopped, rules used to be saved without being built
	if _, err := (&RoutingRuleService{}).SaveAllRules([]*model.RoutingRule{{Tag: "r", RawJson: `{"type":"field","outboundTag":"direct","port":"not-a-port"}`}}); err == nil {
		t.Error("SaveAllRules accepted a rule the core refuses")
	}
	var rules int64
	db.Model(&model.RoutingRule{}).Count(&rules)
	if rules != 0 {
		t.Fatalf("a refused rule was saved")
	}

	settings := &XraySettingService{}
	before, _ := settings.GetXrayConfigTemplate()
	if err := settings.SaveXraySetting(`{"metrics":{}}`); err == nil {
		t.Error("SaveXraySetting accepted metrics without tag or listen")
	}
	if after, _ := settings.GetXrayConfigTemplate(); after != before {
		t.Fatal("a refused template was saved")
	}
}

// A client added to the running core, from the form or by automatic renewal
// out of stored settings, gets the flow and reverse the config gives it.
func TestXrayUserPayload(t *testing.T) {
	var stored map[string]interface{}
	json.Unmarshal([]byte(`{"email":"e","id":"11111111-2222-3333-4444-555555555555","flow":"xtls-rprx-vision-udp443",
		"reverse":{"tag":"r-in"},"enable":true,"totalGB":0}`), &stored)
	payload := xrayUserPayload(map[string]interface{}{"decryption": "none"}, clientOf(stored))
	if payload["flow"] != "xtls-rprx-vision" {
		t.Errorf("flow = %v", payload["flow"])
	}
	if reverse, _ := payload["reverse"].(map[string]interface{}); reverse["tag"] != "r-in" {
		t.Errorf("reverse = %v", payload["reverse"])
	}
	ss := xrayUserPayload(map[string]interface{}{"method": "aes-256-gcm"}, clientOf(map[string]interface{}{"email": "s", "password": "p"}))
	if ss["cipher"] != "aes-256-gcm" || ss["password"] != "p" {
		t.Errorf("shadowsocks payload = %v", ss)
	}
}

// The core reads "env" and "version" too, and the settings template lost
// them on every save.
func TestTemplateKeepsEnvAndVersion(t *testing.T) {
	newSettingService(t)
	settings := &XraySettingService{}
	template, _ := settings.GetXrayConfigTemplate()
	var parsed map[string]json.RawMessage
	json.Unmarshal([]byte(template), &parsed)
	parsed["env"] = json.RawMessage(`{"XRAY_BUF_SPLICE":"enable"}`)
	parsed["version"] = json.RawMessage(`{"min":"26.0.0"}`)
	raw, _ := json.Marshal(parsed)
	if err := settings.SaveXraySetting(string(raw)); err != nil {
		t.Fatalf("SaveXraySetting: %v", err)
	}
	config, err := (&XrayService{}).GetXrayConfig()
	if err != nil {
		t.Fatalf("GetXrayConfig: %v", err)
	}
	out, _ := json.Marshal(config)
	for _, want := range []string{`"env":{"XRAY_BUF_SPLICE":"enable"}`, `"version":{"min":"26.0.0"}`} {
		if !strings.Contains(string(out), want) {
			t.Errorf("config lost %s:\n%s", want, out)
		}
	}
}

// An inbound can listen on more ports than the one its links give, Hysteria
// port hopping's range for one; no two inbounds may share any of them.
func TestInboundExtraPorts(t *testing.T) {
	newSettingService(t)
	service := &InboundService{}
	hy, _, err := service.AddInbound(&model.Inbound{UserId: 1, Port: 20000, ExtraPorts: "20001-20010, 20100", Tag: "hy", Protocol: model.VLESS, Enable: false,
		Settings: `{"clients":[{"id":"11111111-2222-3333-4444-555555555555","email":"a"}],"decryption":"none"}`})
	if err != nil {
		t.Fatalf("AddInbound: %v", err)
	}
	config := hy.GenXrayInboundConfig()
	if string(config.Port) != `"20000,20001-20010, 20100"` {
		t.Errorf("port = %s", config.Port)
	}
	for _, clash := range []struct {
		port  int
		extra string
	}{{20005, ""}, {30000, "20100"}, {30000, "19990-20000"}} {
		_, _, err := service.AddInbound(&model.Inbound{UserId: 1, Port: clash.port, ExtraPorts: clash.extra, Tag: fmt.Sprintf("c%d", clash.port), Protocol: model.VLESS, Enable: false,
			Settings: `{"clients":[{"id":"11111111-2222-3333-4444-555555555556","email":"b"}],"decryption":"none"}`})
		if err == nil || !strings.Contains(err.Error(), "Port already exists") {
			t.Errorf("port %d, extra %q: err = %v", clash.port, clash.extra, err)
		}
	}
	if _, _, err := service.AddInbound(&model.Inbound{UserId: 1, Port: 30000, ExtraPorts: "20011-20099", Tag: "free", Protocol: model.VLESS, Enable: false,
		Settings: `{"clients":[{"id":"11111111-2222-3333-4444-555555555557","email":"c"}],"decryption":"none"}`}); err != nil {
		t.Errorf("a free range was refused: %v", err)
	}
	if _, _, err := service.AddInbound(&model.Inbound{UserId: 1, Port: 31000, ExtraPorts: "40000-30000", Tag: "bad", Protocol: model.VLESS, Enable: false,
		Settings: `{"clients":[],"decryption":"none"}`}); err == nil {
		t.Error("a reversed range was accepted")
	}
}

// v26.12.22 fails every lookup of a DNS section without servers.
func TestDNSWithServer(t *testing.T) {
	for raw, want := range map[string]string{
		``:                          ``,
		`null`:                      `null`,
		`{}`:                        `{"servers":[{"address":"localhost","id":"localhost"}]}`,
		`{"servers":[]}`:            `{"servers":[{"address":"localhost","id":"localhost"}]}`,
		`{"servers":null}`:          `{"servers":[{"address":"localhost","id":"localhost"}]}`,
		`{"servers":["1.1.1.1"]}`:   `{"servers":["1.1.1.1"]}`,
		`{"hosts":{"a":"1.1.1.1"}}`: `{"hosts":{"a":"1.1.1.1"},"servers":[{"address":"localhost","id":"localhost"}]}`,
	} {
		if got := string(dnsWithServer([]byte(raw))); got != want {
			t.Errorf("dnsWithServer(%s) = %s", raw, got)
		}
	}
}

func TestXrayConfigNamesADNSServer(t *testing.T) {
	settings := newSettingService(t)
	template, err := settings.GetXrayConfigTemplate()
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(template), &parsed); err != nil {
		t.Fatal(err)
	}
	parsed["dns"] = map[string]any{"servers": []any{}}
	raw, err := json.Marshal(parsed)
	if err != nil {
		t.Fatal(err)
	}
	if err := settings.saveSetting("xrayTemplateConfig", string(raw)); err != nil {
		t.Fatal(err)
	}
	config, err := (&XrayService{}).GetXrayConfig()
	if err != nil {
		t.Fatalf("GetXrayConfig: %v", err)
	}
	if want := `{"servers":[{"address":"localhost","id":"localhost"}]}`; string(config.DNSConfig) != want {
		t.Errorf("dns = %s", config.DNSConfig)
	}
}
