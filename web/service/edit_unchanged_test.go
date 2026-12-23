package service

import (
	"testing"

	"github.com/alireza0/x-ui/database"
	"github.com/alireza0/x-ui/database/model"
	"github.com/alireza0/x-ui/xray"
)

const editTestID = "11111111-2222-3333-4444-555555555555"

func seedEditInbound(t *testing.T) *model.Inbound {
	t.Helper()
	newSettingService(t)
	db := database.GetDB()
	inbound := &model.Inbound{UserId: 1, Port: 1001, Tag: "inbound-1001", Protocol: model.VLESS, Enable: true,
		Settings:       `{"clients":[{"id":"` + editTestID + `","email":"alice","enable":true,"totalGB":0,"expiryTime":0}],"decryption":"none"}`,
		StreamSettings: `{"network":"tcp","security":"none"}`,
		Sniffing:       `{"enabled":false}`}
	if err := db.Create(inbound).Error; err != nil {
		t.Fatalf("seed inbound: %v", err)
	}
	if err := db.Create(&xray.ClientTraffic{InboundId: inbound.Id, Email: "alice", Enable: true}).Error; err != nil {
		t.Fatalf("seed traffic: %v", err)
	}
	return inbound
}

// Since v26.12.22 the core closes the connections of a user or inbound that is
// removed, so an edit it does not see must not remove either. There is no core
// in this test: touching it would panic.
func TestEditsTheCoreDoesNotSeeLeaveItAlone(t *testing.T) {
	inbound := seedEditInbound(t)
	service := &InboundService{}

	needRestart, err := service.UpdateInboundClient(&model.Inbound{Id: inbound.Id,
		Settings: `{"clients":[{"id":"` + editTestID + `","email":"alice","enable":true,"totalGB":1000,"expiryTime":4102444800000,"limitIp":2}]}`}, editTestID)
	if err != nil || needRestart {
		t.Fatalf("UpdateInboundClient: needRestart = %v, err = %v", needRestart, err)
	}
	traffic, err := service.GetClientTrafficByEmail("alice")
	if err != nil || traffic.Total != 1000 {
		t.Fatalf("the quota was not saved: %+v, %v", traffic, err)
	}

	edited, err := service.GetInbound(inbound.Id)
	if err != nil {
		t.Fatal(err)
	}
	edited.Remark = "renamed"
	edited.Total = 5000
	edited.StreamSettings = `{ "security": "none", "network": "tcp" }`
	if _, needRestart, err = service.UpdateInbound(edited); err != nil || needRestart {
		t.Fatalf("UpdateInbound: needRestart = %v, err = %v", needRestart, err)
	}
	if edited, err = service.GetInbound(inbound.Id); err != nil || edited.Remark != "renamed" || edited.Total != 5000 {
		t.Fatalf("the edit was not saved: %+v, %v", edited, err)
	}
}

func TestSameCoreClient(t *testing.T) {
	settings := map[string]interface{}{}
	base := model.Client{ID: editTestID, Email: "alice", Enable: true}
	for name, test := range map[string]struct {
		edit func(c *model.Client)
		want bool
	}{
		"quota":    {func(c *model.Client) { c.TotalGB = 5; c.ExpiryTime = 7; c.LimitIP = 1; c.SubID = "s" }, true},
		"id":       {func(c *model.Client) { c.ID = "11111111-2222-3333-4444-555555555556" }, false},
		"email":    {func(c *model.Client) { c.Email = "bob" }, false},
		"flow":     {func(c *model.Client) { c.Flow = "xtls-rprx-vision" }, false},
		"disabled": {func(c *model.Client) { c.Enable = false }, false},
	} {
		edited := base
		test.edit(&edited)
		if got := sameCoreClient(settings, &base, &edited); got != test.want {
			t.Errorf("%s: %v", name, got)
		}
	}
	off := base
	off.Enable = false
	if sameCoreClient(settings, &off, &base) {
		t.Error("a client being enabled counted as unchanged")
	}
}

// An expired client is no longer in the core, so renewing it has to add it.
func TestClientTrafficEnabled(t *testing.T) {
	seedEditInbound(t)
	db := database.GetDB()
	if !clientTrafficEnabled(db, "alice") || clientTrafficEnabled(db, "nobody") {
		t.Fatal("wrong answer for a running or a missing client")
	}
	if err := db.Model(xray.ClientTraffic{}).Where("email = ?", "alice").Update("enable", false).Error; err != nil {
		t.Fatal(err)
	}
	if clientTrafficEnabled(db, "alice") {
		t.Fatal("an expired client counted as running")
	}
}

func TestSameCoreInbound(t *testing.T) {
	inbound := seedEditInbound(t)
	for name, edit := range map[string]func(i *model.Inbound){
		"port":     func(i *model.Inbound) { i.Port = 1002 },
		"tag":      func(i *model.Inbound) { i.Tag = "other" },
		"stream":   func(i *model.Inbound) { i.StreamSettings = `{"network":"ws"}` },
		"sniffing": func(i *model.Inbound) { i.Sniffing = `{"enabled":true}` },
		"clients":  func(i *model.Inbound) { i.Settings = `{"clients":[],"decryption":"none"}` },
	} {
		edited := *inbound
		edit(&edited)
		if sameCoreInbound(inbound, &edited) {
			t.Errorf("a new %s counted as unchanged", name)
		}
	}
	if stored := inbound.Settings; !sameCoreInbound(inbound, inbound) || inbound.Settings != stored {
		t.Error("comparing changed the inbound")
	}
}
