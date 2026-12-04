package migrations

import (
	"testing"

	"github.com/alireza0/x-ui/database/model"
)

func TestV014DropsLegacyXHTTPSessionKeys(t *testing.T) {
	db := newTestDB(t)
	if err := db.AutoMigrate(&model.Outbound{}); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	const legacy = `{"network":"xhttp","xhttpSettings":{"path":"/x","extra":{"sessionPlacement":"header","sessionKey":"X-S","seqPlacement":"query"}}}`
	const clean = `{"network":"xhttp","xhttpSettings":{"path":"/x","extra":{"seqPlacement":"query"}}}`
	if err := db.Create(&model.Inbound{
		Id: 1, UserId: 1, Tag: "inbound-xhttp", Protocol: model.VLESS, Port: 4443, Enable: true,
		Settings: `{}`, StreamSettings: legacy,
	}).Error; err != nil {
		t.Fatalf("seed inbound: %v", err)
	}
	if err := db.Create(&model.Outbound{Tag: "xhttp", Protocol: "vless", Settings: `{}`, StreamSettings: legacy}).Error; err != nil {
		t.Fatalf("seed outbound: %v", err)
	}
	if err := db.Create(&model.Outbound{Tag: "clean", Protocol: "vless", Settings: `{}`, StreamSettings: clean}).Error; err != nil {
		t.Fatalf("seed outbound: %v", err)
	}

	if err := migrateV014XHTTPSession(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	var inbound model.Inbound
	if err := db.First(&inbound, 1).Error; err != nil {
		t.Fatalf("reload inbound: %v", err)
	}
	assertSameJSON(t, inbound.StreamSettings, clean)
	var outbounds []model.Outbound
	if err := db.Order("id").Find(&outbounds).Error; err != nil {
		t.Fatalf("reload outbounds: %v", err)
	}
	assertSameJSON(t, outbounds[0].StreamSettings, clean)
	if outbounds[1].StreamSettings != clean {
		t.Fatalf("a clean outbound was rewritten: %q", outbounds[1].StreamSettings)
	}
}
