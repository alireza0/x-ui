package service

import (
	"errors"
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

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
	if changes := fake.took(); !slices.Equal(changes, []string{"add " + inbound.Tag}) {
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

// failCommits keeps a reader on the database, next to which a commit gives up,
// here after a moment instead of five seconds, until release is called.
func failCommits(t *testing.T) (release func()) {
	t.Helper()
	var file string
	if err := database.GetDB().Raw("SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&file).Error; err != nil {
		t.Fatal(err)
	}
	if err := database.InitDB(file + "?_busy_timeout=300"); err != nil {
		t.Fatal(err)
	}
	reader, err := database.GetDB().DB()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := reader.Query("SELECT id FROM client_traffics UNION ALL SELECT id FROM inbounds")
	if err != nil {
		t.Fatal(err)
	}
	rows.Next()
	return func() { rows.Close() }
}

// An edit that reached the core and then was not saved is an error, and the core
// has to be restarted even though its config is the one it was started with.
func TestEditThatIsNotSaved(t *testing.T) {
	for name, edit := range map[string]func(service *InboundService, inbound *model.Inbound) error{
		"client": func(service *InboundService, inbound *model.Inbound) error {
			_, err := service.UpdateInboundClient(&model.Inbound{Id: inbound.Id,
				Settings: `{"clients":[{"id":"11111111-2222-3333-4444-555555555556","email":"alice","enable":true}]}`}, editTestID)
			return err
		},
		"inbound": func(service *InboundService, inbound *model.Inbound) error {
			edited := *inbound
			edited.Port = 1002
			_, _, err := service.UpdateInbound(&edited)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			inbound := seedEditInbound(t)
			fake := startFakeCore(t, map[string][]string{inbound.Tag: {"alice"}})
			t.Cleanup(func() {
				isCoreOutOfStep.Store(false)
				isNeedXrayRestart.Store(false)
			})
			isCoreOutOfStep.Store(false)
			isNeedXrayRestart.Store(false)
			release := failCommits(t)
			err := edit(&InboundService{}, inbound)
			release()
			if err == nil {
				t.Fatal("reported as saved")
			}
			if len(fake.took()) == 0 {
				t.Fatal("the edit did not reach the core, so this tests nothing")
			}
			if same := (&xray.Config{}); !isNeedXrayRestart.Load() || !coreDiffers(same, same) {
				t.Error("no restart was asked for, or it would be skipped")
			}
		})
	}
}

// A reset gives nothing to a client whose time is over.
func TestResetAllClientTrafficsLeavesOutExpired(t *testing.T) {
	inbound := seedEditInbound(t)
	db := database.GetDB()
	now := time.Now().UnixMilli()
	clients := []string{}
	for email, expiry := range map[string]int64{"never": 0, "afterfirstuse": -86400000, "later": now + 3600000, "over": now - 1000} {
		clients = append(clients, `{"id":"`+editTestID+`","email":"`+email+`","enable":true}`)
		if err := db.Create(&xray.ClientTraffic{InboundId: inbound.Id, Email: email, Up: 5, Total: 1, ExpiryTime: expiry}).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Model(inbound).Update("settings", `{"clients":[`+strings.Join(clients, ",")+`],"decryption":"none"}`).Error; err != nil {
		t.Fatal(err)
	}
	fake := startFakeCore(t, map[string][]string{inbound.Tag: {}})
	if needRestart, err := (&InboundService{}).ResetAllClientTraffics(-1); err != nil || needRestart {
		t.Fatalf("needRestart = %v, err = %v", needRestart, err)
	}
	got := fake.users(inbound.Tag)
	slices.Sort(got)
	if !slices.Equal(got, []string{"afterfirstuse", "later", "never"}) {
		t.Errorf("clients in the core = %v", got)
	}
	var over xray.ClientTraffic
	if err := db.Where("email = ?", "over").First(&over).Error; err != nil || over.Enable || over.Up != 0 {
		t.Errorf("the expired client: %+v, %v", over, err)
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
	release := failCommits(t)
	_, err := (&InboundService{}).ResetAllClientTraffics(-1)
	release()
	if err == nil {
		t.Fatal("the commit went through next to a reader")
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

// A changed inbound is added to the running core anew. Clients that are switched
// off or have run out must not come back with it.
func TestChangedInboundLeavesOutDisabledClients(t *testing.T) {
	inbound := seedEditInbound(t)
	db := database.GetDB()
	client := func(email, enable string) string {
		return `{"id":"` + editTestID[:35] + strconv.Itoa(len(email)) + `","email":"` + email + `","enable":` + enable + `}`
	}
	settings := `{"clients":[` + strings.Join([]string{client("alice", "true"), client("off", "false"), client("ranout", "true"), client("expires", "true")}, ",") + `],"decryption":"none"}`
	if err := db.Model(inbound).Update("settings", settings).Error; err != nil {
		t.Fatal(err)
	}
	for email, enable := range map[string]bool{"off": false, "ranout": false, "expires": true} {
		if err := db.Create(&xray.ClientTraffic{InboundId: inbound.Id, Email: email, Enable: enable}).Error; err != nil {
			t.Fatal(err)
		}
	}
	fake := startFakeCore(t, map[string][]string{inbound.Tag: {"alice", "expires"}})
	service := &InboundService{}
	edited, err := service.GetInbound(inbound.Id)
	if err != nil {
		t.Fatal(err)
	}
	edited.Port = 1002

	// the traffic job is just disabling one more
	job := db.Begin()
	if err := job.Model(xray.ClientTraffic{}).Where("email = ?", "expires").Update("enable", false).Error; err != nil {
		t.Fatal(err)
	}
	committed := make(chan error, 1)
	go func() {
		time.Sleep(300 * time.Millisecond)
		committed <- job.Commit().Error
	}()
	_, needRestart, err := service.UpdateInbound(edited)
	if commitErr := <-committed; commitErr != nil {
		t.Fatal(commitErr)
	}
	if err != nil || needRestart {
		t.Fatalf("UpdateInbound: needRestart = %v, err = %v", needRestart, err)
	}
	if got := fake.users("inbound-1002"); !slices.Equal(got, []string{"alice"}) {
		t.Errorf("clients in the core = %v", got)
	}
	if edited, err = service.GetInbound(inbound.Id); err != nil || edited.Port != 1002 || !strings.Contains(edited.Settings, "ranout") {
		t.Errorf("stored: %+v, %v", edited, err)
	}

	added, needRestart, err := service.AddInbound(&model.Inbound{UserId: 1, Port: 1003, Tag: "inbound-1003", Protocol: model.VLESS, Enable: true,
		Settings: `{"clients":[` + client("new", "true") + `,` + client("newoff", "false") + `],"decryption":"none"}`})
	if err != nil || needRestart {
		t.Fatalf("AddInbound: needRestart = %v, err = %v", needRestart, err)
	}
	if got := fake.users("inbound-1003"); !slices.Equal(got, []string{"new"}) || !strings.Contains(added.Settings, "newoff") {
		t.Errorf("clients in the core = %v, stored %s", got, added.Settings)
	}
}

// Without an enabled user such a server would serve anyone with its own key.
func TestChangedShadowsocks2022WithoutUsersStaysOut(t *testing.T) {
	inbound := seedEditInbound(t)
	if err := database.GetDB().Model(inbound).Updates(map[string]any{"protocol": "shadowsocks",
		"settings": `{"method":"2022-blake3-aes-128-gcm","password":"c2VydmVyLWtleS0xNmJ5dA==","network":"tcp,udp",
			"clients":[{"email":"alice","password":"dXNlci1rZXktMTZieXRlcw==","enable":false}]}`}).Error; err != nil {
		t.Fatal(err)
	}
	fake := startFakeCore(t, map[string][]string{inbound.Tag: {}})
	t.Cleanup(func() { isCoreOutOfStep.Store(false) })
	isCoreOutOfStep.Store(false)
	service := &InboundService{}
	edited, err := service.GetInbound(inbound.Id)
	if err != nil {
		t.Fatal(err)
	}
	edited.Port = 1002
	if _, needRestart, err := service.UpdateInbound(edited); err != nil || needRestart {
		t.Fatalf("UpdateInbound: needRestart = %v, err = %v", needRestart, err)
	}
	if changes := fake.took(); !slices.Equal(changes, []string{"remove inbound-1001"}) {
		t.Errorf("changes in the core: %v", changes)
	}
	// leaving it out is no reason to restart, now or with the next request
	if same := (&xray.Config{}); coreDiffers(same, same) {
		t.Error("the core counts as out of step")
	}
}

// The core may have been started with the config that enabling the client of a
// left out inbound leads back to, and still has to be restarted for it.
func TestLeftOutInboundComesBack(t *testing.T) {
	inbound := seedEditInbound(t)
	settings := func(enable string) string {
		return `{"method":"2022-blake3-aes-128-gcm","password":"c2VydmVyLWtleS0xNmJ5dA==","network":"tcp,udp",
			"clients":[{"email":"alice","password":"dXNlci1rZXktMTZieXRlcw==","enable":` + enable + `}]}`
	}
	if err := database.GetDB().Model(inbound).Updates(map[string]any{"protocol": "shadowsocks", "enable": false, "settings": settings("false")}).Error; err != nil {
		t.Fatal(err)
	}
	fake := startFakeCore(t, map[string][]string{})
	t.Cleanup(func() {
		isCoreOutOfStep.Store(false)
		isNeedXrayRestart.Store(false)
	})
	isCoreOutOfStep.Store(false)
	service := &InboundService{}
	edited, err := service.GetInbound(inbound.Id)
	if err != nil {
		t.Fatal(err)
	}
	edited.Enable = true
	if _, needRestart, err := service.UpdateInbound(edited); err != nil || needRestart {
		t.Fatalf("UpdateInbound: needRestart = %v, err = %v", needRestart, err)
	}
	needRestart, err := service.UpdateInboundClient(&model.Inbound{Id: inbound.Id, Settings: settings("true")}, "alice")
	if same := (&xray.Config{}); err != nil || !needRestart || !coreDiffers(same, same) {
		t.Errorf("enabling the client: needRestart = %v, differs = %v, err = %v", needRestart, coreDiffers(same, same), err)
	}
	if changes := fake.took(); len(changes) != 0 {
		t.Errorf("changes in the core: %v", changes)
	}
}

// A client sent through the API without "enable" is stored as switched off.
func TestAddedInboundLeavesOutDisabledClients(t *testing.T) {
	seedEditInbound(t)
	fake := startFakeCore(t, map[string][]string{})
	added := &model.Inbound{UserId: 1, Port: 1003, Tag: "inbound-1003", Protocol: model.VLESS, Enable: true,
		Settings: `{"decryption":"none","clients":[{"id":"11111111-2222-3333-4444-555555555501","email":"on","enable":true},
			{"id":"11111111-2222-3333-4444-555555555502","email":"off","enable":false},
			{"id":"11111111-2222-3333-4444-555555555503","email":"nokey"}]}`,
		StreamSettings: `{"network":"tcp","security":"none"}`, Sniffing: `{"enabled":false}`}
	if _, needRestart, err := (&InboundService{}).AddInbound(added); err != nil || needRestart {
		t.Fatalf("AddInbound: needRestart = %v, err = %v", needRestart, err)
	}
	if got := fake.users(added.Tag); !slices.Equal(got, []string{"on"}) {
		t.Errorf("clients in the core = %v", got)
	}
}

// A core that did not answer in time may or may not have done what it was asked,
// so the restart has to come even if the config is the one it was started with.
func TestInboundTheCoreDidNotAnswerFor(t *testing.T) {
	for name, tags := range map[string]map[string][]string{
		"and has":         {"inbound-1001": {"alice"}},
		"and has no more": {},
		"when adding":     nil,
	} {
		t.Run(name, func(t *testing.T) {
			inbound := seedEditInbound(t)
			if tags == nil { // disabled so far, and so not in the core
				tags = map[string][]string{}
				if err := database.GetDB().Model(inbound).Update("enable", false).Error; err != nil {
					t.Fatal(err)
				}
			}
			late := status.Error(codes.DeadlineExceeded, "too late")
			fake := startFakeCore(t, tags)
			if name == "when adding" {
				fake.noAdd = late
			} else {
				fake.refuse = late
			}
			t.Cleanup(func() {
				isCoreOutOfStep.Store(false)
				isNeedXrayRestart.Store(false)
			})
			isCoreOutOfStep.Store(false)
			edited := *inbound
			edited.Enable = true
			edited.Sniffing = `{"enabled":true}`
			_, needRestart, err := (&InboundService{}).UpdateInbound(&edited)
			if same := (&xray.Config{}); err != nil || !needRestart || !coreDiffers(same, same) {
				t.Errorf("needRestart = %v, differs = %v, err = %v", needRestart, coreDiffers(same, same), err)
			}
			if changes := fake.took(); len(changes) != 0 {
				t.Errorf("changes in the core: %v", changes)
			}
		})
	}
}

// An inbound that the core should have and did not answer for when it was to
// go may still be there. One that is disabled and stays so has no place in the
// core, and a late answer about it is no reason to close everyone's connections.
func TestRemovalTheCoreDidNotAnswerFor(t *testing.T) {
	for name, test := range map[string]struct {
		outOfStep bool
		remove    func(service *InboundService, inbound *model.Inbound) (bool, error)
	}{
		"deleted": {true, func(service *InboundService, inbound *model.Inbound) (bool, error) {
			return service.DelInbound(inbound.Id)
		}},
		"expired": {true, func(service *InboundService, inbound *model.Inbound) (bool, error) {
			if err := database.GetDB().Model(inbound).Update("expiry_time", 1).Error; err != nil {
				return false, err
			}
			err, needRestart := service.AddTraffic(nil, nil)
			return needRestart, err
		}},
		"disabled": {true, func(service *InboundService, inbound *model.Inbound) (bool, error) {
			edited := *inbound
			edited.Enable = false
			_, needRestart, err := service.UpdateInbound(&edited)
			return needRestart, err
		}},
		"enabled": {true, func(service *InboundService, inbound *model.Inbound) (bool, error) {
			if err := database.GetDB().Model(inbound).Update("enable", false).Error; err != nil {
				return false, err
			}
			edited := *inbound
			edited.Enable = true
			_, needRestart, err := service.UpdateInbound(&edited)
			return needRestart, err
		}},
		"edited while disabled": {false, func(service *InboundService, inbound *model.Inbound) (bool, error) {
			if err := database.GetDB().Model(inbound).Update("enable", false).Error; err != nil {
				return false, err
			}
			edited := *inbound
			edited.Enable = false
			edited.Remark = "new"
			_, needRestart, err := service.UpdateInbound(&edited)
			return needRestart, err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			inbound := seedEditInbound(t)
			fake := startFakeCore(t, map[string][]string{})
			fake.refuse = status.Error(codes.DeadlineExceeded, "too late")
			t.Cleanup(func() {
				isCoreOutOfStep.Store(false)
				isNeedXrayRestart.Store(false)
			})
			isCoreOutOfStep.Store(false)
			isNeedXrayRestart.Store(false)
			needRestart, err := test.remove(&InboundService{}, inbound)
			same := &xray.Config{}
			if err != nil || needRestart != test.outOfStep || coreDiffers(same, same) != test.outOfStep || isNeedXrayRestart.Load() != test.outOfStep {
				t.Errorf("needRestart = %v, differs = %v, asked = %v, err = %v", needRestart, coreDiffers(same, same), isNeedXrayRestart.Load(), err)
			}
		})
	}
}

// A late answer about a disabled inbound that stays so is no reason to restart
// the core either when the edit then is not saved.
func TestEditOfDisabledInboundThatIsNotSaved(t *testing.T) {
	inbound := seedEditInbound(t)
	if err := database.GetDB().Model(inbound).Update("enable", false).Error; err != nil {
		t.Fatal(err)
	}
	startFakeCore(t, map[string][]string{}).refuse = status.Error(codes.DeadlineExceeded, "too late")
	t.Cleanup(func() {
		isCoreOutOfStep.Store(false)
		isNeedXrayRestart.Store(false)
	})
	isCoreOutOfStep.Store(false)
	isNeedXrayRestart.Store(false)
	edited := *inbound
	edited.Enable = false
	edited.Remark = "new"
	release := failCommits(t)
	_, _, err := (&InboundService{}).UpdateInbound(&edited)
	release()
	if err == nil {
		t.Fatal("reported as saved")
	}
	if same := (&xray.Config{}); isNeedXrayRestart.Load() || coreDiffers(same, same) {
		t.Error("a restart was asked for")
	}
}

// A renewal gives a client new time, and does not switch on one that the admin
// switched off. A client that does not say counts as switched on, as in the
// config.
func TestRenewalLeavesSwitchedOffClientOut(t *testing.T) {
	for name, test := range map[string]struct {
		field  string
		enable bool
	}{
		"switched off": {`"enable":false,`, false},
		"run out":      {`"enable":true,`, true},
		"not saying":   {``, true},
	} {
		t.Run(name, func(t *testing.T) {
			enable := test.enable
			inbound := seedEditInbound(t)
			db := database.GetDB()
			settings := `{"clients":[{"id":"` + editTestID + `","email":"alice",` + test.field + `"reset":1,"expiryTime":1}],"decryption":"none"}`
			if err := db.Model(inbound).Update("settings", settings).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Model(xray.ClientTraffic{}).Where("email = ?", "alice").
				Updates(map[string]any{"enable": false, "reset": 1, "expiry_time": 1}).Error; err != nil {
				t.Fatal(err)
			}
			fake := startFakeCore(t, map[string][]string{"inbound-1001": {}})
			if err, needRestart := (&InboundService{}).AddTraffic(nil, nil); err != nil || needRestart {
				t.Fatalf("needRestart = %v, err = %v", needRestart, err)
			}
			var row xray.ClientTraffic
			if err := db.Where("email = ?", "alice").First(&row).Error; err != nil {
				t.Fatal(err)
			}
			if row.ExpiryTime <= time.Now().UnixMilli() {
				t.Errorf("expiry = %v", row.ExpiryTime)
			}
			if row.Enable != enable || fake.has("inbound-1001", "alice") != enable {
				t.Errorf("row enabled = %v, in the core = %v", row.Enable, fake.has("inbound-1001", "alice"))
			}
		})
	}
}

// A client that cannot be added because the core is without its inbound is a
// reason for a restart that is not skipped, and so is one for an inbound of
// which the core does not say. One that the core refuses for an inbound it has
// is not.
func TestClientTheCoreDoesNotTake(t *testing.T) {
	paths := map[string]func(service *InboundService, inbound *model.Inbound) (bool, error){
		"added": func(service *InboundService, inbound *model.Inbound) (bool, error) {
			return service.AddInboundClient(&model.Inbound{Id: inbound.Id,
				Settings: `{"clients":[{"id":"11111111-2222-3333-4444-555555555557","email":"bob","enable":true}]}`})
		},
		"renewed": func(service *InboundService, inbound *model.Inbound) (bool, error) {
			db := database.GetDB()
			settings := `{"clients":[{"id":"` + editTestID + `","email":"alice","enable":true,"reset":1,"expiryTime":1}],"decryption":"none"}`
			if err := db.Model(inbound).Update("settings", settings).Error; err != nil {
				return false, err
			}
			if err := db.Model(xray.ClientTraffic{}).Where("email = ?", "alice").
				Updates(map[string]any{"enable": false, "reset": 1, "expiry_time": 1}).Error; err != nil {
				return false, err
			}
			err, needRestart := service.AddTraffic(nil, nil)
			return needRestart, err
		},
		"reset": func(service *InboundService, inbound *model.Inbound) (bool, error) {
			if err := database.GetDB().Model(xray.ClientTraffic{}).Where("email = ?", "alice").Update("enable", false).Error; err != nil {
				return false, err
			}
			return service.ResetClientTraffic(inbound.Id, "alice")
		},
		"all reset": func(service *InboundService, inbound *model.Inbound) (bool, error) {
			if err := database.GetDB().Model(xray.ClientTraffic{}).Where("email = ?", "alice").Update("enable", false).Error; err != nil {
				return false, err
			}
			return service.ResetAllClientTraffics(inbound.Id)
		},
	}
	cores := map[string]struct {
		outOfStep bool
		start     func(t *testing.T)
	}{
		"without the inbound": {true, func(t *testing.T) { startFakeCore(t, map[string][]string{}) }},
		"that refuses the client": {false, func(t *testing.T) {
			startFakeCore(t, map[string][]string{"inbound-1001": {}}).noUser = errors.New("User already exists.")
		}},
		"that does not say": {true, func(t *testing.T) {
			startFakeCore(t, map[string][]string{}).noList = status.Error(codes.DeadlineExceeded, "too late")
		}},
	}
	for pathName, path := range paths {
		for coreName, core := range cores {
			t.Run(pathName+" to a core "+coreName, func(t *testing.T) {
				inbound := seedEditInbound(t)
				core.start(t)
				t.Cleanup(func() {
					isCoreOutOfStep.Store(false)
					isNeedXrayRestart.Store(false)
				})
				isCoreOutOfStep.Store(false)
				needRestart, err := path(&InboundService{}, inbound)
				if same := (&xray.Config{}); err != nil || !needRestart || coreDiffers(same, same) != core.outOfStep {
					t.Errorf("needRestart = %v, differs = %v, err = %v", needRestart, coreDiffers(same, same), err)
				}
			})
		}
	}
}

// With many clients that the core does not take for one inbound, it is asked
// about that inbound once, whatever it answers.
func TestCoreIsAskedOnceForItsInbounds(t *testing.T) {
	for name, test := range map[string]struct {
		outOfStep bool
		start     func(t *testing.T) *fakeCore
	}{
		"without the inbound": {true, func(t *testing.T) *fakeCore { return startFakeCore(t, map[string][]string{}) }},
		"that refuses the clients": {false, func(t *testing.T) *fakeCore {
			fake := startFakeCore(t, map[string][]string{"inbound-1001": {}})
			fake.noUser = errors.New("User already exists.")
			return fake
		}},
		"that does not say": {true, func(t *testing.T) *fakeCore {
			fake := startFakeCore(t, map[string][]string{})
			fake.noList = status.Error(codes.DeadlineExceeded, "too late")
			return fake
		}},
	} {
		for pathName, path := range map[string]func(service *InboundService, inbound *model.Inbound) (bool, error){
			"reset": func(service *InboundService, inbound *model.Inbound) (bool, error) {
				return service.ResetAllClientTraffics(-1)
			},
			"renewed": func(service *InboundService, inbound *model.Inbound) (bool, error) {
				if err := database.GetDB().Model(xray.ClientTraffic{}).Where("inbound_id = ?", inbound.Id).
					Updates(map[string]any{"reset": 1, "expiry_time": 1}).Error; err != nil {
					return false, err
				}
				err, needRestart := service.AddTraffic(nil, nil)
				return needRestart, err
			},
			"added": func(service *InboundService, inbound *model.Inbound) (bool, error) {
				return service.AddInboundClient(&model.Inbound{Id: inbound.Id,
					Settings: `{"clients":[{"id":"11111111-2222-3333-4444-555555555561","email":"dave","enable":true},
						{"id":"11111111-2222-3333-4444-555555555562","email":"erin","enable":true},
						{"id":"11111111-2222-3333-4444-555555555563","email":"frank","enable":true}]}`})
			},
		} {
			t.Run(pathName+" with a core "+name, func(t *testing.T) {
				askedOnce(t, test.start, path, test.outOfStep)
			})
		}
	}
}

func askedOnce(t *testing.T, start func(t *testing.T) *fakeCore, path func(service *InboundService, inbound *model.Inbound) (bool, error), outOfStep bool) {
	inbound := seedEditInbound(t)
	db := database.GetDB()
	settings := `{"clients":[{"id":"` + editTestID + `","email":"alice","enable":true,"reset":1,"expiryTime":1},
		{"id":"11111111-2222-3333-4444-555555555557","email":"bob","enable":true,"reset":1,"expiryTime":1},
		{"id":"11111111-2222-3333-4444-555555555558","email":"carol","enable":true,"reset":1,"expiryTime":1}],"decryption":"none"}`
	if err := db.Model(inbound).Update("settings", settings).Error; err != nil {
		t.Fatal(err)
	}
	for _, email := range []string{"bob", "carol"} {
		if err := db.Create(&xray.ClientTraffic{InboundId: inbound.Id, Email: email}).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Model(xray.ClientTraffic{}).Where("inbound_id = ?", inbound.Id).Update("enable", false).Error; err != nil {
		t.Fatal(err)
	}
	fake := start(t)
	t.Cleanup(func() {
		isCoreOutOfStep.Store(false)
		isNeedXrayRestart.Store(false)
	})
	isCoreOutOfStep.Store(false)
	if needRestart, err := path(&InboundService{}, inbound); err != nil || !needRestart {
		t.Fatalf("needRestart = %v, err = %v", needRestart, err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if same := (&xray.Config{}); fake.lists != 1 || coreDiffers(same, same) != outOfStep {
		t.Errorf("asked %v times, differs = %v", fake.lists, coreDiffers(same, same))
	}
}

// What the core answers about one inbound says nothing about another.
func TestCoreIsAskedAboutEachInbound(t *testing.T) {
	inbound := seedEditInbound(t)
	db := database.GetDB()
	other := &model.Inbound{UserId: 1, Port: 1002, Tag: "inbound-1002", Protocol: model.VLESS, Enable: true,
		Settings:       `{"clients":[{"id":"11111111-2222-3333-4444-555555555559","email":"zed","enable":true}],"decryption":"none"}`,
		StreamSettings: `{"network":"tcp","security":"none"}`, Sniffing: `{"enabled":false}`}
	if err := db.Create(other).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&xray.ClientTraffic{InboundId: other.Id, Email: "zed"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(xray.ClientTraffic{}).Where("inbound_id IN ?", []int{inbound.Id, other.Id}).Update("enable", false).Error; err != nil {
		t.Fatal(err)
	}
	// the core has the first inbound and refuses its client, and is without the second
	fake := startFakeCore(t, map[string][]string{inbound.Tag: {}})
	fake.noUser = errors.New("User already exists.")
	t.Cleanup(func() {
		isCoreOutOfStep.Store(false)
		isNeedXrayRestart.Store(false)
	})
	isCoreOutOfStep.Store(false)
	if needRestart, err := (&InboundService{}).ResetAllClientTraffics(-1); err != nil || !needRestart {
		t.Fatalf("needRestart = %v, err = %v", needRestart, err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if same := (&xray.Config{}); fake.lists != 2 || !coreDiffers(same, same) {
		t.Errorf("asked %v times, differs = %v", fake.lists, coreDiffers(same, same))
	}
}

// The core is rightly without a disabled inbound, so a client edit there asks
// for no more than a restart that is skipped for an equal config.
func TestClientOfDisabledInboundIsNoReasonToRestart(t *testing.T) {
	inbound := seedEditInbound(t)
	if err := database.GetDB().Model(inbound).Update("enable", false).Error; err != nil {
		t.Fatal(err)
	}
	startFakeCore(t, map[string][]string{})
	t.Cleanup(func() {
		isCoreOutOfStep.Store(false)
		isNeedXrayRestart.Store(false)
	})
	isCoreOutOfStep.Store(false)
	if _, err := (&InboundService{}).UpdateInboundClient(&model.Inbound{Id: inbound.Id,
		Settings: `{"clients":[{"id":"11111111-2222-3333-4444-555555555556","email":"alice","enable":true}]}`}, editTestID); err != nil {
		t.Fatal(err)
	}
	if same := (&xray.Config{}); coreDiffers(same, same) {
		t.Error("the core counts as out of step")
	}
}

// Taking away an inbound that the core does not have is no reason to restart
// it, which would close the connections of all others.
func TestInboundTheCoreDoesNotHaveGoesQuietly(t *testing.T) {
	for name, remove := range map[string]func(service *InboundService, inbound *model.Inbound) (bool, error){
		"deleted": func(service *InboundService, inbound *model.Inbound) (bool, error) {
			return service.DelInbound(inbound.Id)
		},
		"expired": func(service *InboundService, inbound *model.Inbound) (bool, error) {
			if err := database.GetDB().Model(inbound).Update("expiry_time", 1).Error; err != nil {
				return false, err
			}
			err, needRestart := service.AddTraffic(nil, nil)
			return needRestart, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			inbound := seedEditInbound(t)
			startFakeCore(t, map[string][]string{})
			if needRestart, err := remove(&InboundService{}, inbound); err != nil || needRestart {
				t.Errorf("needRestart = %v, err = %v", needRestart, err)
			}
		})
	}
}

// An edit that is not saved and never reached the core needs no restart.
func TestEditThatIsNotSavedNorSeen(t *testing.T) {
	for name, edit := range map[string]func(service *InboundService, inbound *model.Inbound) error{
		"client": func(service *InboundService, inbound *model.Inbound) error {
			_, err := service.UpdateInboundClient(&model.Inbound{Id: inbound.Id,
				Settings: `{"clients":[{"id":"` + editTestID + `","email":"alice","enable":false,"totalGB":5}]}`}, editTestID)
			return err
		},
		"inbound": func(service *InboundService, inbound *model.Inbound) error {
			edited := *inbound
			edited.Remark = "new"
			_, _, err := service.UpdateInbound(&edited)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			inbound := seedEditInbound(t)
			inbound.Enable = false
			inbound.Settings = strings.Replace(inbound.Settings, `"enable":true`, `"enable":false`, 1)
			if err := database.GetDB().Save(inbound).Error; err != nil {
				t.Fatal(err)
			}
			startFakeCore(t, map[string][]string{})
			t.Cleanup(func() { isCoreOutOfStep.Store(false) })
			isCoreOutOfStep.Store(false)
			release := failCommits(t)
			err := edit(&InboundService{}, inbound)
			release()
			if err == nil {
				t.Fatal("reported as saved")
			}
			if isCoreOutOfStep.Load() {
				t.Error("a restart was asked for")
			}
		})
	}
}
