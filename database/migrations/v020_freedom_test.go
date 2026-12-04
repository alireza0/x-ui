package migrations

import (
	"encoding/json"
	"testing"

	"github.com/alireza0/x-ui/database/model"

	"github.com/xtls/xray-core/infra/conf"
)

func TestV020Freedom(t *testing.T) {
	db := newTestDB(t)
	if err := db.AutoMigrate(&model.Outbound{}); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	seed := []model.Outbound{
		// what the panel's own "direct" outbound held
		{Tag: "direct", Protocol: "freedom", Settings: `{"domainStrategy":"UseIP","noises":[],"redirect":""}`},
		{Tag: "full", Protocol: "freedom", TargetStrategy: "UseIPv4",
			Settings: `{"domainStrategy":"UseIP","fragment":{"packets":"tlshello","length":"100-200","interval":"10-20"},
				"noises":[{"type":"rand","packet":"10-20","delay":"10-16"},{"type":"str","packet":"hi","delay":"5"}],
				"finalRules":[{"action":"block","ip":["geoip:private"],"blockDelay":"30-90"}]}`,
			StreamSettings: `{"sockopt":{"mark":5}}`},
		{Tag: "family", Protocol: "freedom", Settings: `{"noises":[{"type":"rand","packet":"10-20","applyTo":"ipv4"}]}`},
		{Tag: "plain", Protocol: "freedom", Settings: `{"redirect":"1.1.1.1:53"}`},
	}
	for _, o := range seed {
		if err := db.Create(&o).Error; err != nil {
			t.Fatalf("seed %s: %v", o.Tag, err)
		}
	}
	if err := migrateV020Freedom(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	want := map[string][2]string{
		"direct": {`{"redirect":""}`, `{"sockopt":{"domainStrategy":"UseIP"}}`},
		"full": {`{"finalRules":[{"action":"block","ip":["geoip:private"],"delay":"30-90"}]}`,
			`{"sockopt":{"mark":5,"domainStrategy":"UseIPv4"},"finalmask":{
				"tcp":[{"type":"fragment","settings":{"packets":"tlshello","length":"100-200","delay":"10-20"}}],
				"udp":[{"type":"noise","settings":{"noise":[{"rand":"10-20","delay":"10-16"},{"type":"str","packet":"hi","delay":"5"}]}}]}}`},
		"family": {`{"noises":[{"type":"rand","packet":"10-20","applyTo":"ipv4"}]}`, ``},
		"plain":  {`{"redirect":"1.1.1.1:53"}`, ``},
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
		if o.TargetStrategy != "" {
			t.Errorf("%s kept targetStrategy %q", tag, o.TargetStrategy)
		}
		raw, _ := json.Marshal(o.GenXrayOutboundConfig())
		detour := conf.OutboundDetourConfig{}
		if err := json.Unmarshal(raw, &detour); err != nil {
			t.Fatalf("%s: %v", tag, err)
		}
		if _, err := detour.Build(); err != nil && tag != "full" {
			t.Errorf("the core refuses %s: %v\n%s", tag, err, raw)
		}
	}
}
