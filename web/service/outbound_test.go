package service

import (
	"encoding/json"
	"testing"

	"github.com/alireza0/x-ui/database/model"
)

// The API can still send an outbound the way v1.16.0 did.
func TestSaveOutboundUpgradesLegacySettings(t *testing.T) {
	newSettingService(t)
	service := &OutboundService{}
	legacy := func(id int) *model.Outbound {
		return &model.Outbound{Id: id, Tag: "legacy", Protocol: "vless",
			Settings: `{"vnext":[{"address":"127.0.0.1","port":443,"users":[{"id":"11111111-2222-3333-4444-555555555555","encryption":"none"}]}]}`,
			Mux:      `{"enabled":true,"concurrency":8,"xudpConcurrency":-1}`}
	}
	saved, _, err := service.AddOutbound(legacy(0))
	if err != nil {
		t.Fatalf("AddOutbound: %v", err)
	}
	checkUpgraded(t, saved.Id)
	if _, _, err = service.UpdateOutbound(legacy(saved.Id)); err != nil {
		t.Fatalf("UpdateOutbound: %v", err)
	}
	checkUpgraded(t, saved.Id)
}

func checkUpgraded(t *testing.T, id int) {
	t.Helper()
	stored, err := (&OutboundService{}).GetOutbound(id)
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
	if stored.Mux != "" {
		t.Errorf("mux = %s", stored.Mux)
	}
}
