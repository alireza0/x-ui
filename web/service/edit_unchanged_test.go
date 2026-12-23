package service

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alireza0/x-ui/database"
	"github.com/alireza0/x-ui/database/model"
	"github.com/alireza0/x-ui/xray"

	"gorm.io/gorm"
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
// removed, so an edit it does not see must not remove either.
func TestEditsTheCoreDoesNotSeeLeaveItAlone(t *testing.T) {
	inbound := seedEditInbound(t)
	fake := startFakeCore(t, map[string][]string{inbound.Tag: {"alice"}})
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
	if changes := fake.took(); len(changes) > 0 {
		t.Fatalf("changes in the core: %v", changes)
	}
}

// A call to the core can fail and leave it without a client or an inbound that
// the database has. Saving again has to mend that.
func TestSavingAgainBringsBackWhatTheCoreLost(t *testing.T) {
	inbound := seedEditInbound(t)
	fake := startFakeCore(t, map[string][]string{inbound.Tag: {}})
	service := &InboundService{}
	if needRestart, err := service.UpdateInboundClient(&model.Inbound{Id: inbound.Id,
		Settings: `{"clients":[{"id":"` + editTestID + `","email":"alice","enable":true,"totalGB":1000}]}`}, editTestID); err != nil || needRestart {
		t.Fatalf("UpdateInboundClient: needRestart = %v, err = %v", needRestart, err)
	}
	if !fake.has(inbound.Tag, "alice") {
		t.Fatalf("the client is still missing: %v", fake.took())
	}

	fake = startFakeCore(t, map[string][]string{})
	edited, err := service.GetInbound(inbound.Id)
	if err != nil {
		t.Fatal(err)
	}
	if _, needRestart, err := service.UpdateInbound(edited); err != nil || needRestart {
		t.Fatalf("UpdateInbound: needRestart = %v, err = %v", needRestart, err)
	}
	if changes := fake.took(); !slices.Equal(changes, []string{"remove " + inbound.Tag, "add " + inbound.Tag}) {
		t.Fatalf("changes in the core: %v", changes)
	}
}

// The traffic job writes every 10 seconds and holds its transaction across calls
// to the core. An edit has to wait for it, and must not take what the job just
// disabled for still running.
func TestEditsNextToTheTrafficJob(t *testing.T) {
	quota := `{"clients":[{"id":"` + editTestID + `","email":"alice","enable":true,"totalGB":1000,"expiryTime":4102444800000}]}`
	for name, test := range map[string]struct {
		job         any // the table the job disables a row of, if any
		editInbound bool
		reachesCore bool
	}{
		"client, job disables nothing":        {nil, false, false},
		"client, job disables the client":     {xray.ClientTraffic{}, false, true},
		"client, job disables the inbound":    {model.Inbound{}, false, true},
		"inbound, job disables nothing":       {nil, true, false},
		"inbound, job disables the inbound":   {model.Inbound{}, true, true},
		"inbound, job disables only a client": {xray.ClientTraffic{}, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			inbound := seedEditInbound(t)
			fake := startFakeCore(t, map[string][]string{inbound.Tag: {"alice"}})
			service := &InboundService{}
			edited, err := service.GetInbound(inbound.Id)
			if err != nil {
				t.Fatal(err)
			}
			edited.Total = 5000

			job := database.GetDB().Begin()
			if err := job.Model(model.Inbound{}).Where("id = ?", inbound.Id).Update("up", 5).Error; err != nil {
				t.Fatal(err)
			}
			if test.job != nil {
				if err := job.Model(test.job).Where("enable = ?", true).Update("enable", false).Error; err != nil {
					t.Fatal(err)
				}
			}
			committed := make(chan error, 1)
			go func() {
				time.Sleep(300 * time.Millisecond)
				committed <- job.Commit().Error
			}()

			if test.editInbound {
				_, _, err = service.UpdateInbound(edited)
			} else {
				_, err = service.UpdateInboundClient(&model.Inbound{Id: inbound.Id, Settings: quota}, editTestID)
			}
			if commitErr := <-committed; commitErr != nil {
				t.Fatal(commitErr)
			}
			if err != nil {
				t.Fatalf("the edit was lost: %v", err)
			}
			if changes := fake.took(); (len(changes) > 0) != test.reachesCore {
				t.Fatalf("changes in the core: %v", changes)
			}
		})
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
func TestStillEnabled(t *testing.T) {
	seedEditInbound(t)
	db := database.GetDB()
	enabled := func(email string) bool {
		t.Helper()
		on, err := stillEnabled(db, xray.ClientTraffic{}, "email = ?", email)
		if err != nil {
			t.Fatal(err)
		}
		return on
	}
	if !enabled("alice") || enabled("nobody") {
		t.Fatal("wrong answer for a running or a missing client")
	}
	if err := db.Model(xray.ClientTraffic{}).Where("email = ?", "alice").Update("enable", false).Error; err != nil {
		t.Fatal(err)
	}
	if enabled("alice") {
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

// A renewed certificate has the same path, and saving the inbound is how the
// panel's user gets the core to read it at once.
func TestSameCoreInboundWithRenewedCertificate(t *testing.T) {
	inbound := seedEditInbound(t)
	dir := t.TempDir()
	file := func(name string, age time.Duration) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, time.Now(), time.Now().Add(-age)); err != nil {
			t.Fatal(err)
		}
		return path
	}
	old, recent := file("old", 2*time.Hour), file("recent", 10*time.Minute)
	inbound.StreamSettings = `{"network":"kcp","finalmask":{"udp":[{"type":"noise","settings":{"script":"/a.lua"}}]}}`
	if sameCoreInbound(inbound, inbound) {
		t.Error("a noise script is read only when the inbound is added")
	}
	for name, test := range map[string]struct {
		cert, key, options string
		want               bool
	}{
		"read since":      {old, old, ``, true},
		"new certificate": {recent, old, ``, false},
		"new key":         {old, recent, ``, false},
		"read more often": {recent, recent, `,"ocspStapling":60`, true},
		"read less often": {old, old, `,"ocspStapling":86400`, false},
		"read only once":  {old, old, `,"oneTimeLoading":true`, false},
		"inline":          {"", "", `,"certificate":["a"],"key":["b"],"oneTimeLoading":true`, true},
	} {
		inbound.StreamSettings = `{"network":"tcp","security":"tls","tlsSettings":{"certificates":[{"certificateFile":` +
			strconv.Quote(test.cert) + `,"keyFile":` + strconv.Quote(test.key) + test.options + `}]}}`
		if sameCoreInbound(inbound, inbound) != test.want {
			t.Errorf("%s: want %v", name, test.want)
		}
	}
}

// Disabling an inbound changes nothing in its config, but has to reach the core.
func TestDisablingAnInboundReachesTheCore(t *testing.T) {
	inbound := seedEditInbound(t)
	fake := startFakeCore(t, map[string][]string{inbound.Tag: {"alice"}})
	service := &InboundService{}
	edited, err := service.GetInbound(inbound.Id)
	if err != nil {
		t.Fatal(err)
	}
	edited.Enable = false
	if _, needRestart, err := service.UpdateInbound(edited); err != nil || needRestart {
		t.Fatalf("UpdateInbound: needRestart = %v, err = %v", needRestart, err)
	}
	if changes := fake.took(); !slices.Equal(changes, []string{"remove " + inbound.Tag}) {
		t.Fatalf("changes in the core: %v", changes)
	}
}

// The core drops a client that runs out, and a restart after a bulk reset is
// skipped when the core was started with the same config, so the reset itself
// has to give such clients back.
func TestResetAllClientTraffics(t *testing.T) {
	first := seedEditInbound(t)
	db := database.GetDB()
	client := func(email, enable string) string {
		return `{"id":"` + editTestID + `","email":"` + email + `"` + enable + `}`
	}
	seed := func(port int, enable bool, email, state string) *model.Inbound {
		inbound := &model.Inbound{UserId: 1, Port: port, Tag: "inbound-" + strconv.Itoa(port), Protocol: model.VLESS, Enable: enable,
			Settings: `{"clients":[` + client(email, state) + `],"decryption":"none"}`}
		if err := db.Create(inbound).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&xray.ClientTraffic{InboundId: inbound.Id, Email: email, Enable: false, Up: 7, Down: 8, Total: 10}).Error; err != nil {
			t.Fatal(err)
		}
		return inbound
	}
	ranOut := seed(1002, true, "bob", `,"enable":true`)
	seed(1003, true, "old", ``)
	seed(1004, true, "off", `,"enable":false`)
	seed(1005, false, "stopped", `,"enable":true`)

	fake := startFakeCore(t, map[string][]string{"inbound-1001": {"alice"}, "inbound-1002": {}, "inbound-1003": {}, "inbound-1004": {}})
	service := &InboundService{}
	enabled := func(where string, args ...any) []string {
		t.Helper()
		var rows []xray.ClientTraffic
		if err := db.Where(where, args...).Find(&rows).Error; err != nil {
			t.Fatal(err)
		}
		users, err := service.usersToEnable(db, rows)
		if err != nil {
			t.Fatal(err)
		}
		emails := []string{}
		for _, user := range users {
			if user.protocol != "vless" || user.payload["id"] != editTestID {
				t.Errorf("user = %+v", user)
			}
			emails = append(emails, user.tag+" "+user.payload["email"].(string))
		}
		return emails
	}
	if got := enabled("enable = ?", false); !slices.Equal(got, []string{"inbound-1002 bob", "inbound-1003 old"}) {
		t.Errorf("clients for the core = %v", got)
	}

	left := func() (count int64) {
		t.Helper()
		if err := db.Model(xray.ClientTraffic{}).Where("enable = ? OR up > 0 OR down > 0", false).Count(&count).Error; err != nil {
			t.Fatal(err)
		}
		return count
	}
	if needRestart, err := service.ResetAllClientTraffics(first.Id); err != nil || needRestart || left() != 4 {
		t.Fatalf("another inbound was reset: %d left, %v", left(), err)
	}
	if needRestart, err := service.ResetAllClientTraffics(ranOut.Id); err != nil || needRestart || left() != 3 {
		t.Fatalf("one inbound: %d left, %v", left(), err)
	}
	if needRestart, err := service.ResetAllClientTraffics(-1); err != nil || needRestart || left() != 0 {
		t.Fatalf("all inbounds: %d left, %v", left(), err)
	}
	if changes := fake.took(); !slices.Equal(changes, []string{"add bob", "add old"}) {
		t.Errorf("changes in the core: %v", changes)
	}
}

// A reset that is not saved must not leave the client in the core, where nothing
// would stop it any more.
func TestResetAllClientTrafficsTakenBack(t *testing.T) {
	inbound := seedEditInbound(t)
	db := database.GetDB()
	if err := db.Model(xray.ClientTraffic{}).Where("email = ?", "alice").Updates(map[string]any{"enable": false, "up": 5, "total": 1}).Error; err != nil {
		t.Fatal(err)
	}
	fake := startFakeCore(t, map[string][]string{inbound.Tag: {}})

	// a reader keeps the commit waiting until it gives up
	reader, err := db.Session(&gorm.Session{PrepareStmt: false}).DB()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := reader.Query("SELECT id FROM client_traffics UNION ALL SELECT id FROM inbounds")
	if err != nil {
		t.Fatal(err)
	}
	rows.Next()
	_, err = (&InboundService{}).ResetAllClientTraffics(-1)
	rows.Close()
	if err == nil {
		t.Skip("the commit went through next to a reader")
	}
	if fake.has(inbound.Tag, "alice") {
		t.Errorf("the client stayed in the core: %v", fake.took())
	}
	if changes := fake.took(); !slices.Equal(changes, []string{"add alice", "remove alice"}) {
		t.Errorf("changes in the core: %v", changes)
	}
}

// Every request shares the service, and with it the connection to the core that
// the others open and close.
func TestResetAllClientTrafficsNextToOtherRequests(t *testing.T) {
	inbound := seedEditInbound(t)
	db := database.GetDB()
	clients := make([]string, 200)
	for i := range clients {
		email := "c" + strconv.Itoa(i)
		clients[i] = `{"id":"` + editTestID + `","email":"` + email + `","enable":true}`
		if err := db.Create(&xray.ClientTraffic{InboundId: inbound.Id, Email: email}).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Model(inbound).Update("settings", `{"clients":[`+strings.Join(clients, ",")+`],"decryption":"none"}`).Error; err != nil {
		t.Fatal(err)
	}
	fake := startFakeCore(t, map[string][]string{inbound.Tag: {}})
	service := &InboundService{}
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-done:
				return
			default:
				service.xrayApi.Init(p.GetAPIAddr())
				service.xrayApi.Close()
			}
		}
	}()
	needRestart, err := service.ResetAllClientTraffics(-1)
	close(done)
	<-stopped
	if err != nil || needRestart {
		t.Fatalf("needRestart = %v, err = %v", needRestart, err)
	}
	if changes := fake.took(); len(changes) != len(clients) {
		t.Fatalf("%d of %d clients reached the core", len(changes), len(clients))
	}
}
