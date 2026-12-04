package migrations

import (
	"testing"

	"github.com/alireza0/x-ui/database/model"
)

func TestV015DropsRefusedUplinkDataPlacement(t *testing.T) {
	db := newTestDB(t)
	if err := db.AutoMigrate(&model.Outbound{}); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	if err := db.Create(&model.Inbound{
		Id: 1, UserId: 1, Tag: "inbound-xhttp", Protocol: model.VLESS, Port: 4443, Enable: true,
		Settings: `{}`, StreamSettings: `{"network":"xhttp","xhttpSettings":{"mode":"packet-up","extra":{"uplinkDataPlacement":"query"}}}`,
	}).Error; err != nil {
		t.Fatalf("seed inbound: %v", err)
	}

	if err := migrateV015XHTTPUplink(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	var inbound model.Inbound
	if err := db.First(&inbound, 1).Error; err != nil {
		t.Fatalf("reload inbound: %v", err)
	}
	assertSameJSON(t, inbound.StreamSettings, `{"network":"xhttp","xhttpSettings":{"mode":"packet-up","extra":{}}}`)
}
