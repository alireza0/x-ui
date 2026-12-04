package migrations

import (
	"encoding/json"
	"testing"

	"github.com/alireza0/x-ui/database/model"

	"github.com/xtls/xray-core/infra/conf"
)

// The rules have to be the ones the core builds out of the old keys, and
// ones it takes.
func TestV019DNSRules(t *testing.T) {
	db := newTestDB(t)
	if err := db.AutoMigrate(&model.Outbound{}); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	seed := map[string]string{
		"skip":   `{"network":"udp","port":53,"nonIPQuery":"skip","blockTypes":[65,1]}`,
		"drop":   `{"network":"tcp","nonIPQuery":"drop"}`,
		"reject": `{"blockTypes":[28]}`,
		"rules":  `{"rules":[{"action":"direct"}]}`,
	}
	for tag, settings := range seed {
		if err := db.Create(&model.Outbound{Tag: tag, Protocol: "dns", Settings: settings}).Error; err != nil {
			t.Fatalf("seed %s: %v", tag, err)
		}
	}
	if err := migrateV019DNSRules(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	want := map[string]string{
		"skip":   `{"network":"udp","port":53,"rules":[{"action":"drop","qType":"65,1"},{"action":"hijack","qType":"1,28"},{"action":"direct"}]}`,
		"drop":   `{"network":"tcp","rules":[{"action":"hijack","qType":"1,28"},{"action":"drop"}]}`,
		"reject": `{"rules":[{"action":"return","qType":"28","rCode":5},{"action":"hijack","qType":"1,28"},{"action":"return","rCode":5}]}`,
		"rules":  `{"rules":[{"action":"direct"}]}`,
	}
	for tag, expected := range want {
		var outbound model.Outbound
		if err := db.Where("tag = ?", tag).First(&outbound).Error; err != nil {
			t.Fatalf("reload %s: %v", tag, err)
		}
		assertSameJSON(t, outbound.Settings, expected)
		detour := conf.OutboundDetourConfig{}
		raw, _ := json.Marshal(map[string]any{"protocol": "dns", "tag": tag, "settings": json.RawMessage(outbound.Settings)})
		if err := json.Unmarshal(raw, &detour); err != nil {
			t.Fatalf("%s: %v", tag, err)
		}
		if _, err := detour.Build(); err != nil {
			t.Errorf("the core refuses %s: %v", tag, err)
		}
	}
}
