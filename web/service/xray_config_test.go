package service

import (
	"encoding/json"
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
