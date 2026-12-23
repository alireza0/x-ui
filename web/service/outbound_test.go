package service

import (
	"encoding/json"
	"testing"

	"github.com/alireza0/x-ui/database/model"
)

// The API can still send an outbound the way v1.16.0 did.
func TestAddOutboundUpgradesLegacySettings(t *testing.T) {
	newSettingService(t)
	const id = "11111111-2222-3333-4444-555555555555"
	saved, _, err := (&OutboundService{}).AddOutbound(&model.Outbound{Tag: "legacy", Protocol: "vless",
		Settings: `{"vnext":[{"address":"127.0.0.1","port":443,"users":[{"id":"` + id + `","encryption":"none"}]}]}`,
		Mux:      `{"enabled":true,"concurrency":8,"xudpConcurrency":-1}`})
	if err != nil {
		t.Fatalf("AddOutbound: %v", err)
	}
	if saved.Mux != "" {
		t.Errorf("mux = %s", saved.Mux)
	}
	stored, err := (&OutboundService{}).GetOutbound(saved.Id)
	if err != nil {
		t.Fatal(err)
	}
	var settings struct {
		Address   string         `json:"address"`
		Vnext     any            `json:"vnext"`
		Multiplex map[string]any `json:"multiplex"`
	}
	if err := json.Unmarshal([]byte(stored.Settings), &settings); err != nil {
		t.Fatal(err)
	}
	if settings.Address != "127.0.0.1" || settings.Vnext != nil || settings.Multiplex["maxInnerConns"] != float64(8) {
		t.Errorf("settings = %s", stored.Settings)
	}
}
