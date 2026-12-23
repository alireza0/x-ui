package migrations

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/alireza0/x-ui/database/model"

	"github.com/xtls/xray-core/infra/conf"
)

func TestV021OutboundCore(t *testing.T) {
	db := newTestDB(t)
	if err := db.AutoMigrate(&model.Inbound{}, &model.Outbound{}); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	const id = "11111111-2222-3333-4444-555555555555"
	const mux = `{"enabled":true,"concurrency":8,"xudpConcurrency":16,"xudpProxyUDP443":"reject"}`
	const brutal = `{"network":"xhttp","finalmask":{"quicParams":{"congestion":"brutal"}},"xhttpSettings":{"scMaxEachPostBytes":"0-1000"}}`
	const fixed = `{"network":"xhttp","finalmask":{"quicParams":{"congestion":"bbr"}},"xhttpSettings":{"scMaxEachPostBytes":"1-1000"}}`
	inbound := model.Inbound{Port: 1001, Tag: "xhttp", Protocol: model.VLESS, StreamSettings: brutal}
	if err := db.Create(&inbound).Error; err != nil {
		t.Fatalf("seed inbound: %v", err)
	}
	seed := []model.Outbound{
		{Tag: "vless", Protocol: "vless", Settings: `{"address":"127.0.0.1","port":443,"id":"` + id + `","encryption":"none"}`, Mux: mux},
		{Tag: "vnext", Protocol: "vmess", Settings: `{"vnext":[{"address":"127.0.0.1","port":443,"users":[{"id":"` + id + `","security":"auto"}]}]}`, StreamSettings: brutal},
		{Tag: "trojan", Protocol: "trojan", Settings: `{"address":"127.0.0.1","port":443,"password":"p"}`, Mux: mux},
		{Tag: "direct", Protocol: "freedom", Settings: `{"finalRules":[{"action":"block","ip":["10.0.0.0/8"]}],"proxyProtocol":2}`},
		{Tag: "block", Protocol: "blackhole", Settings: `{}`},
	}
	for _, o := range seed {
		if err := db.Create(&o).Error; err != nil {
			t.Fatalf("seed %s: %v", o.Tag, err)
		}
	}
	password := func(length int) string {
		return `{"network":"tcp","finalmask":{"tcp":[{"type":"xmc","settings":{"password":"` + strings.Repeat("p", length) + `"}}]}}`
	}
	xmc := model.Inbound{Port: 1002, Tag: "xmc", Protocol: model.VLESS, StreamSettings: password(120)}
	if err := db.Create(&xmc).Error; err != nil {
		t.Fatalf("seed inbound: %v", err)
	}
	named := func(name string) string {
		return `{"network":"kcp","finalmask":{"udp":[{"type":"xdns","settings":{"domains":[{"names":["` + name + `"]}]}}]}}`
	}
	xdns := model.Inbound{Port: 1003, Tag: "xdns", Protocol: model.VLESS, StreamSettings: named(strings.Repeat("a", 64) + ".example.com")}
	if err := db.Create(&xdns).Error; err != nil {
		t.Fatalf("seed inbound: %v", err)
	}
	for run := range 2 {
		if err := migrateV021OutboundCore(db); err != nil {
			t.Fatalf("migrate, run %d: %v", run, err)
		}
	}

	if err := db.First(&inbound, inbound.Id).Error; err != nil {
		t.Fatalf("reload inbound: %v", err)
	}
	assertSameJSON(t, inbound.StreamSettings, fixed)
	if err := db.First(&xmc, xmc.Id).Error; err != nil {
		t.Fatalf("reload inbound: %v", err)
	}
	assertSameJSON(t, xmc.StreamSettings, password(113))
	if err := db.First(&xdns, xdns.Id).Error; err != nil {
		t.Fatalf("reload inbound: %v", err)
	}
	assertSameJSON(t, xdns.StreamSettings, named(strings.Repeat("a", 63)+".example.com"))

	want := map[string][2]string{
		"vless": {`{"address":"127.0.0.1","port":443,"id":"` + id + `","encryption":"none",
			"multiplex":{"maxInnerConns":8,"xudpMaxInnerConns":16,"xudpProxyUDP443":"reject"}}`, ``},
		"vnext":  {`{"address":"127.0.0.1","port":443,"id":"` + id + `","security":"auto"}`, fixed},
		"trojan": {`{"address":"127.0.0.1","port":443,"password":"p"}`, ``},
		"direct": {`{"firewall":[{"action":"block","ip":["10.0.0.0/8"]}]}`, `{"finalmask":{"tcp":[{"type":"proxy-protocol","settings":{"version":2}}]}}`},
		"block":  {`{}`, ``},
	}
	for tag, expected := range want {
		var o model.Outbound
		if err := db.Where("tag = ?", tag).First(&o).Error; err != nil {
			t.Fatalf("reload %s: %v", tag, err)
		}
		assertSameJSON(t, o.Settings, expected[0])
		if expected[1] == "" {
			if o.StreamSettings != "" {
				t.Errorf("%s got a stream: %s", tag, o.StreamSettings)
			}
		} else {
			assertSameJSON(t, o.StreamSettings, expected[1])
		}
		if o.Mux != "" {
			t.Errorf("%s kept mux %s", tag, o.Mux)
		}
		raw, _ := json.Marshal(o.GenXrayOutboundConfig())
		detour := conf.OutboundDetourConfig{}
		if err := json.Unmarshal(raw, &detour); err != nil {
			t.Fatalf("%s: %v", tag, err)
		}
		if _, err := detour.Build(); err != nil {
			t.Errorf("the core refuses %s: %v\n%s", tag, err, raw)
		}
	}
}
