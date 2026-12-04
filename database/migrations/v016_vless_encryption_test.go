package migrations

import (
	"testing"

	"github.com/alireza0/x-ui/database/model"
)

func TestV016SetsVLESSEncryptionNone(t *testing.T) {
	db := newTestDB(t)
	if err := db.AutoMigrate(&model.Outbound{}); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	const encrypted = `{"address":"b.example","port":443,"id":"11111111-2222-3333-4444-555555555555","encryption":"mlkem768x25519plus.native.0rtt.x"}`
	const vnext = `{"vnext":[{"address":"c.example","port":443,"users":[{"id":"11111111-2222-3333-4444-555555555555"}]}]}`
	for _, outbound := range []*model.Outbound{
		{Tag: "empty", Protocol: "vless", Settings: `{"address":"a.example","port":443,"id":"11111111-2222-3333-4444-555555555555","flow":""}`},
		{Tag: "encrypted", Protocol: "vless", Settings: encrypted},
		{Tag: "vnext", Protocol: "vless", Settings: vnext},
		{Tag: "trojan", Protocol: "trojan", Settings: `{"address":"d.example","port":443,"password":"p"}`},
	} {
		if err := db.Create(outbound).Error; err != nil {
			t.Fatalf("seed %s: %v", outbound.Tag, err)
		}
	}

	if err := migrateV016VLESSEncryption(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	var outbounds []model.Outbound
	if err := db.Order("id").Find(&outbounds).Error; err != nil {
		t.Fatalf("reload outbounds: %v", err)
	}
	assertSameJSON(t, outbounds[0].Settings, `{"address":"a.example","port":443,"id":"11111111-2222-3333-4444-555555555555","flow":"","encryption":"none"}`)
	for i, want := range []string{encrypted, vnext, `{"address":"d.example","port":443,"password":"p"}`} {
		if outbounds[i+1].Settings != want {
			t.Errorf("%s was rewritten: %s", outbounds[i+1].Tag, outbounds[i+1].Settings)
		}
	}
}
