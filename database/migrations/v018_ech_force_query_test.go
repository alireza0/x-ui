package migrations

import (
	"testing"

	"github.com/alireza0/x-ui/database/model"
)

func TestV018DropsECHForceQuery(t *testing.T) {
	db := newTestDB(t)
	if err := db.AutoMigrate(&model.Outbound{}); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	if err := db.Create(&model.Inbound{
		Id: 1, UserId: 1, Tag: "inbound-tls", Protocol: model.Trojan, Port: 443, Enable: true, Settings: `{}`,
		StreamSettings: `{"network":"tcp","security":"tls","tlsSettings":{"serverName":"a.example","echForceQuery":"none","settings":{"echConfigList":"AAA"}}}`,
	}).Error; err != nil {
		t.Fatalf("seed inbound: %v", err)
	}
	if err := db.Create(&model.Outbound{Tag: "ech", Protocol: "trojan", Settings: `{}`,
		StreamSettings: `{"network":"tcp","security":"tls","tlsSettings":{"serverName":"b.example","echConfigList":"AAA","echForceQuery":"full"}}`}).Error; err != nil {
		t.Fatalf("seed outbound: %v", err)
	}
	const plain = `{"network":"tcp","security":"tls","tlsSettings":{"serverName":"c.example"}}`
	if err := db.Create(&model.Outbound{Tag: "plain", Protocol: "trojan", Settings: `{}`, StreamSettings: plain}).Error; err != nil {
		t.Fatalf("seed outbound: %v", err)
	}

	if err := migrateV018ECHForceQuery(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	var inbound model.Inbound
	if err := db.First(&inbound, 1).Error; err != nil {
		t.Fatalf("reload inbound: %v", err)
	}
	assertSameJSON(t, inbound.StreamSettings, `{"network":"tcp","security":"tls","tlsSettings":{"serverName":"a.example","settings":{"echConfigList":"AAA"}}}`)
	var outbounds []model.Outbound
	if err := db.Order("id").Find(&outbounds).Error; err != nil {
		t.Fatalf("reload outbounds: %v", err)
	}
	assertSameJSON(t, outbounds[0].StreamSettings, `{"network":"tcp","security":"tls","tlsSettings":{"serverName":"b.example","echConfigList":"AAA"}}`)
	if outbounds[1].StreamSettings != plain {
		t.Fatalf("an outbound without echForceQuery was rewritten: %q", outbounds[1].StreamSettings)
	}
}
