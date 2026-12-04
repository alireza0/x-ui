package migrations

import (
	"testing"

	"github.com/alireza0/x-ui/database/model"
)

func TestV013DropsAllowInsecure(t *testing.T) {
	db := newTestDB(t)
	if err := db.AutoMigrate(&model.Outbound{}); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	if err := db.Create(&model.Outbound{Tag: "self-signed", Protocol: "trojan", Settings: `{}`,
		StreamSettings: `{"network":"tcp","security":"tls","tlsSettings":{"serverName":"a.example","allowInsecure":true}}`}).Error; err != nil {
		t.Fatalf("seed outbound: %v", err)
	}
	const plain = `{"network":"tcp","security":"tls","tlsSettings":{"serverName":"b.example"}}`
	if err := db.Create(&model.Outbound{Tag: "plain", Protocol: "trojan", Settings: `{}`, StreamSettings: plain}).Error; err != nil {
		t.Fatalf("seed outbound: %v", err)
	}

	if err := migrateV013AllowInsecure(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	var outbounds []model.Outbound
	if err := db.Order("id").Find(&outbounds).Error; err != nil {
		t.Fatalf("reload outbounds: %v", err)
	}
	assertSameJSON(t, outbounds[0].StreamSettings, `{"network":"tcp","security":"tls","tlsSettings":{"serverName":"a.example"}}`)
	if outbounds[1].StreamSettings != plain {
		t.Fatalf("an outbound without allowInsecure was rewritten: %q", outbounds[1].StreamSettings)
	}
}
