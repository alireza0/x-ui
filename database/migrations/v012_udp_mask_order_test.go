package migrations

import (
	"testing"

	"github.com/alireza0/x-ui/database/model"
)

func TestV012ReordersUDPMasks(t *testing.T) {
	db := newTestDB(t)
	if err := db.AutoMigrate(&model.Outbound{}); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	if err := db.Create(&model.Inbound{
		Id: 1, UserId: 1, Tag: "inbound-kcp", Protocol: model.VLESS, Port: 4443, Enable: true,
		Settings: `{}`, StreamSettings: `{"network":"kcp","finalmask":{"udp":[
			{"type":"xicmp","settings":{"listenIp":"0.0.0.0"}},
			{"type":"realm","settings":{"stunServers":["stun.example.com:3478"]}},
			{"type":"salamander","settings":{"password":"a"}},
			{"type":"noise","settings":{"reset":5}}]}}`,
	}).Error; err != nil {
		t.Fatalf("seed inbound: %v", err)
	}
	const sorted = `{"network":"hysteria","finalmask":{"udp":[{"type":"salamander","settings":{"password":"a"}},{"type":"udphop","settings":{"remotePorts":"20000-30000"}}]}}`
	if err := db.Create(&model.Outbound{Tag: "hy", Protocol: "hysteria", Settings: `{}`, StreamSettings: `{"network":"hysteria","finalmask":{"udp":[
		{"type":"udphop","settings":{"remotePorts":"20000-30000"}},
		{"type":"salamander","settings":{"password":"a"}}]}}`}).Error; err != nil {
		t.Fatalf("seed outbound: %v", err)
	}
	if err := db.Create(&model.Outbound{Tag: "ok", Protocol: "hysteria", Settings: `{}`, StreamSettings: sorted}).Error; err != nil {
		t.Fatalf("seed outbound: %v", err)
	}

	if err := migrateV012UDPMaskOrder(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	var inbound model.Inbound
	if err := db.First(&inbound, 1).Error; err != nil {
		t.Fatalf("reload inbound: %v", err)
	}
	assertSameJSON(t, inbound.StreamSettings, `{"network":"kcp","finalmask":{"udp":[
		{"type":"salamander","settings":{"password":"a"}},
		{"type":"noise","settings":{"reset":5}},
		{"type":"realm","settings":{"stunServers":["stun.example.com:3478"]}},
		{"type":"xicmp","settings":{"listenIp":"0.0.0.0"}}]}}`)

	var outbounds []model.Outbound
	if err := db.Order("id").Find(&outbounds).Error; err != nil {
		t.Fatalf("reload outbounds: %v", err)
	}
	assertSameJSON(t, outbounds[0].StreamSettings, sorted)
	if outbounds[1].StreamSettings != sorted {
		t.Fatalf("an outbound already in order was rewritten: %q", outbounds[1].StreamSettings)
	}
}
