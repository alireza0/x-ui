package migrations

import (
	"encoding/json"
	"testing"

	"github.com/alireza0/x-ui/database/model"
	"github.com/xtls/xray-core/infra/conf"
)

func TestV017FlattensOutboundServers(t *testing.T) {
	db := newTestDB(t)
	if err := db.AutoMigrate(&model.Outbound{}); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	const vless = `{"address":"v.example","port":443,"id":"11111111-2222-3333-4444-555555555555","encryption":"none"}`
	seed := []*model.Outbound{
		{Tag: "trojan", Protocol: "trojan", Settings: `{"servers":[{"address":"t.example","port":443,"password":"p"}]}`},
		{Tag: "ss", Protocol: "shadowsocks", Settings: `{"servers":[{"address":"s.example","port":8388,"password":"p","method":"aes-256-gcm","uot":true,"UoTVersion":2}]}`},
		{Tag: "socks", Protocol: "socks", Settings: `{"servers":[{"address":"k.example","port":1080,"users":[{"user":"u","pass":"w"}]}]}`},
		{Tag: "http", Protocol: "http", Settings: `{"servers":[{"address":"h.example","port":8080,"users":[]}],"headers":{"X":"1"}}`},
		{Tag: "vless", Protocol: "vless", Settings: vless},
	}
	for _, outbound := range seed {
		if err := db.Create(outbound).Error; err != nil {
			t.Fatalf("seed %s: %v", outbound.Tag, err)
		}
	}

	if err := migrateV017FlatOutbounds(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	var outbounds []model.Outbound
	if err := db.Order("id").Find(&outbounds).Error; err != nil {
		t.Fatalf("reload outbounds: %v", err)
	}
	want := []string{
		`{"address":"t.example","port":443,"password":"p"}`,
		`{"address":"s.example","port":8388,"password":"p","method":"aes-256-gcm","uot":true,"UoTVersion":2}`,
		`{"address":"k.example","port":1080,"user":"u","pass":"w"}`,
		`{"address":"h.example","port":8080,"headers":{"X":"1"}}`,
	}
	for i, w := range want {
		assertSameJSON(t, outbounds[i].Settings, w)
		// the flat form has to be one the shipped core builds
		raw := `{"protocol":"` + outbounds[i].Protocol + `","settings":` + outbounds[i].Settings + `,"streamSettings":{"security":"tls"}}`
		var detour conf.OutboundDetourConfig
		if err := json.Unmarshal([]byte(raw), &detour); err != nil {
			t.Fatalf("%s: %v", outbounds[i].Tag, err)
		}
		if _, err := detour.Build(); err != nil {
			t.Fatalf("%s: core refuses the flat settings: %v", outbounds[i].Tag, err)
		}
	}
	if outbounds[4].Settings != vless {
		t.Fatalf("a VLESS outbound was rewritten: %s", outbounds[4].Settings)
	}
}
