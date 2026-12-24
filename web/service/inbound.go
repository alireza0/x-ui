package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/alireza0/x-ui/database"
	"github.com/alireza0/x-ui/database/model"
	"github.com/alireza0/x-ui/logger"
	"github.com/alireza0/x-ui/util/common"
	"github.com/alireza0/x-ui/xray"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type InboundService struct {
	xrayApi xray.XrayAPI
}

const (
	safeBatchSize = 500
)

func (s *InboundService) GetInbounds(userId int) ([]*model.Inbound, error) {
	db := database.GetDB()
	var inbounds []*model.Inbound
	err := db.Model(model.Inbound{}).Preload("ClientStats").Where("user_id = ?", userId).Find(&inbounds).Error
	if err != nil && err != gorm.ErrRecordNotFound {
		return nil, err
	}
	return inbounds, nil
}

func (s *InboundService) GetAllInbounds() ([]*model.Inbound, error) {
	db := database.GetDB()
	var inbounds []*model.Inbound
	err := db.Model(model.Inbound{}).Preload("ClientStats").Find(&inbounds).Error
	if err != nil && err != gorm.ErrRecordNotFound {
		return nil, err
	}
	return inbounds, nil
}

// checkPortExist reports whether another inbound listening on the same
// address takes any of this inbound's ports, its extra ports and ranges
// included.
func (s *InboundService) checkPortExist(inbound *model.Inbound, ignoreId int) (bool, error) {
	ports, err := inboundPorts(inbound)
	if err != nil {
		return false, err
	}
	db := database.GetDB().Model(model.Inbound{})
	if listen := inbound.Listen; !(listen == "" || listen == "0.0.0.0" || listen == "::" || listen == "::0") {
		db = db.Where("listen IN ?", []string{listen, "", "0.0.0.0", "::", "::0"})
	}
	if ignoreId > 0 {
		db = db.Where("id != ?", ignoreId)
	}
	var others []*model.Inbound
	if err := db.Find(&others).Error; err != nil {
		return false, err
	}
	for _, other := range others {
		taken, err := inboundPorts(other)
		if err != nil {
			continue
		}
		for _, r := range ports {
			for _, o := range taken {
				if r[0] <= o[1] && o[0] <= r[1] {
					return true, nil
				}
			}
		}
	}
	return false, nil
}

// inboundPorts reads an inbound's port and extra ports as ranges.
func inboundPorts(inbound *model.Inbound) ([][2]int, error) {
	ranges := [][2]int{{inbound.Port, inbound.Port}}
	for _, part := range strings.Split(inbound.ExtraPorts, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		from, to, found := strings.Cut(part, "-")
		start, err1 := strconv.Atoi(strings.TrimSpace(from))
		end := start
		var err2 error
		if found {
			end, err2 = strconv.Atoi(strings.TrimSpace(to))
		}
		if err1 != nil || err2 != nil || start < 1 || end > 65535 || start > end {
			return nil, common.NewErrorf("invalid extra ports %q", part)
		}
		ranges = append(ranges, [2]int{start, end})
	}
	return ranges, nil
}

func (s *InboundService) GetClients(inbound *model.Inbound) ([]model.Client, error) {
	settings := map[string][]model.Client{}
	json.Unmarshal([]byte(inbound.Settings), &settings)
	if settings == nil {
		return nil, fmt.Errorf("setting is null")
	}

	clients := settings["clients"]
	if clients == nil {
		return nil, nil
	}
	return clients, nil
}

func (s *InboundService) getAllEmails() ([]string, error) {
	db := database.GetDB()
	var emails []string
	err := db.Raw(`
		SELECT JSON_EXTRACT(client.value, '$.email')
		FROM inbounds,
			JSON_EACH(JSON_EXTRACT(inbounds.settings, '$.clients')) AS client
		`).Scan(&emails).Error
	if err != nil {
		return nil, err
	}
	return emails, nil
}

func (s *InboundService) contains(slice []string, str string) bool {
	lowerStr := strings.ToLower(str)
	for _, s := range slice {
		if strings.ToLower(s) == lowerStr {
			return true
		}
	}
	return false
}

func (s *InboundService) checkEmailsExistForClients(clients []model.Client) (string, error) {
	allEmails, err := s.getAllEmails()
	if err != nil {
		return "", err
	}
	var emails []string
	for _, client := range clients {
		if client.Email != "" {
			if s.contains(emails, client.Email) {
				return client.Email, nil
			}
			if s.contains(allEmails, client.Email) {
				return client.Email, nil
			}
			emails = append(emails, client.Email)
		}
	}
	return "", nil
}

func (s *InboundService) checkEmailExistForInbound(inbound *model.Inbound) (string, error) {
	clients, err := s.GetClients(inbound)
	if err != nil {
		return "", err
	}
	allEmails, err := s.getAllEmails()
	if err != nil {
		return "", err
	}
	var emails []string
	for _, client := range clients {
		if client.Email != "" {
			if s.contains(emails, client.Email) {
				return client.Email, nil
			}
			if s.contains(allEmails, client.Email) {
				return client.Email, nil
			}
			emails = append(emails, client.Email)
		}
	}
	return "", nil
}

func (s *InboundService) AddInbound(inbound *model.Inbound) (*model.Inbound, bool, error) {
	exist, err := s.checkPortExist(inbound, 0)
	if err != nil {
		return inbound, false, err
	}
	if exist {
		return inbound, false, common.NewError("Port already exists:", inbound.Port)
	}

	existEmail, err := s.checkEmailExistForInbound(inbound)
	if err != nil {
		return inbound, false, err
	}
	if existEmail != "" {
		return inbound, false, common.NewError("Duplicate email:", existEmail)
	}
	if err = xray.CheckShadowsocks2022Keys(string(inbound.Protocol), inbound.Settings); err != nil {
		return inbound, false, err
	}
	if err = xray.CheckXDriveInbound(string(inbound.Protocol), inbound.Settings, inbound.StreamSettings); err != nil {
		return inbound, false, err
	}
	// an import or the API can bring masks or placements the core refuses,
	// and the running core gets this stream as it is saved
	inbound.StreamSettings = xray.NormalizeStreamJSON(inbound.StreamSettings)
	if err = checkInboundForCore(inbound); err != nil {
		return inbound, false, err
	}

	clients, err := s.GetClients(inbound)
	if err != nil {
		return inbound, false, err
	}

	// Secure client ID
	for _, client := range clients {
		switch inbound.Protocol {
		case "trojan":
			if client.Password == "" {
				return inbound, false, common.NewError("empty client ID")
			}
		case "shadowsocks":
			if client.Email == "" {
				return inbound, false, common.NewError("empty client ID")
			}
		case "hysteria":
			if client.Auth == "" {
				return inbound, false, common.NewError("empty client ID")
			}
		case "wireguard":
			if client.PublicKey == "" || client.Email == "" {
				return inbound, false, common.NewError("empty client ID")
			}
		case "masque":
			if client.Pass == "" || client.Email == "" {
				return inbound, false, common.NewError("empty client ID")
			}
		default:
			if client.ID == "" {
				return inbound, false, common.NewError("empty client ID")
			}
		}
	}

	db := database.GetDB()
	tx := db.Begin()
	defer func() {
		if err == nil {
			tx.Commit()
		} else {
			tx.Rollback()
		}
	}()

	err = tx.Save(inbound).Error
	if err == nil {
		if len(inbound.ClientStats) == 0 {
			for _, client := range clients {
				s.AddClientStat(tx, inbound.Id, &client)
			}
		}
	} else {
		return inbound, false, err
	}

	needRestart := false
	if inbound.Enable {
		s.xrayApi.Init(p.GetAPIAddr())
		if err1 := s.addToCore(tx, *inbound); err1 != nil {
			logger.Debug("Unable to add inbound by api:", err1)
			needRestart = true
		}
		s.xrayApi.Close()
	}

	s.syncIpLimitStore(ipLimitUpdatesFromClients(inbound, clients), nil)
	return inbound, needRestart, err
}

func (s *InboundService) DelInbound(id int) (bool, error) {
	db := database.GetDB()

	inbound, err := s.GetInbound(id)
	if err != nil {
		return false, err
	}
	clients, err := s.GetClients(inbound)
	if err != nil {
		return false, err
	}
	removeEmails := make([]string, 0, len(clients))
	for _, client := range clients {
		if client.Email != "" {
			removeEmails = append(removeEmails, client.Email)
		}
	}

	var tag string
	needRestart := false
	result := db.Model(model.Inbound{}).Select("tag").Where("id = ? and enable = ?", id, true).First(&tag)
	if result.Error == nil {
		s.xrayApi.Init(p.GetAPIAddr())
		_, err1 := s.takeFromCore(tag)
		if err1 == nil {
			logger.Debug("Inbound deleted by api:", tag)
		} else {
			logger.Debug("Unable to delete inbound by api:", err1)
			needRestart = true
			restartOutOfStep()
		}
		s.xrayApi.Close()
	} else {
		logger.Debug("No enabled inbound founded to removing by api", tag)
	}

	// Delete client traffics of inbounds
	err = db.Where("inbound_id = ?", id).Delete(xray.ClientTraffic{}).Error
	if err != nil {
		return false, err
	}

	s.syncIpLimitStore(nil, removeEmails)
	return needRestart, db.Delete(model.Inbound{}, id).Error
}

func (s *InboundService) GetInbound(id int) (*model.Inbound, error) {
	db := database.GetDB()
	inbound := &model.Inbound{}
	err := db.Model(model.Inbound{}).First(inbound, id).Error
	if err != nil {
		return nil, err
	}
	return inbound, nil
}

func (s *InboundService) UpdateInbound(inbound *model.Inbound) (_ *model.Inbound, needRestart bool, err error) {
	exist, err := s.checkPortExist(inbound, inbound.Id)
	if err != nil {
		return inbound, false, err
	}
	if exist {
		return inbound, false, common.NewError("Port already exists:", inbound.Port)
	}
	if err = xray.CheckShadowsocks2022Keys(string(inbound.Protocol), inbound.Settings); err != nil {
		return inbound, false, err
	}
	if err = xray.CheckXDriveInbound(string(inbound.Protocol), inbound.Settings, inbound.StreamSettings); err != nil {
		return inbound, false, err
	}
	// an import or the API can bring masks or placements the core refuses,
	// and the running core gets this stream as it is saved
	inbound.StreamSettings = xray.NormalizeStreamJSON(inbound.StreamSettings)
	if err = checkInboundForCore(inbound); err != nil {
		return inbound, false, err
	}

	oldInbound, err := s.GetInbound(inbound.Id)
	if err != nil {
		return inbound, false, err
	}

	oldClients, err := s.GetClients(oldInbound)
	if err != nil {
		return inbound, false, err
	}

	tag := oldInbound.Tag
	before := *oldInbound

	db := database.GetDB()
	tx := db.Begin()

	coreChanged := false
	defer func() {
		if err != nil {
			tx.Rollback()
		} else {
			err = tx.Commit().Error
		}
		if err != nil && coreChanged {
			restartOutOfStep()
		}
	}()

	// first, so that everything read below is what a running traffic job left
	enabled, err := stillEnabled(tx, model.Inbound{}, "id = ?", oldInbound.Id)
	if err != nil {
		return inbound, false, err
	}
	err = s.updateClientTraffics(tx, oldInbound, inbound)
	if err != nil {
		return inbound, false, err
	}

	oldInbound.Up = inbound.Up
	oldInbound.Down = inbound.Down
	oldInbound.Total = inbound.Total
	oldInbound.Remark = inbound.Remark
	oldInbound.Enable = inbound.Enable
	oldInbound.ExpiryTime = inbound.ExpiryTime
	oldInbound.Listen = inbound.Listen
	oldInbound.Port = inbound.Port
	oldInbound.ExtraPorts = inbound.ExtraPorts
	oldInbound.Protocol = inbound.Protocol
	oldInbound.Settings = inbound.Settings
	oldInbound.StreamSettings = inbound.StreamSettings
	oldInbound.Sniffing = inbound.Sniffing
	if inbound.Listen == "" || inbound.Listen == "0.0.0.0" || inbound.Listen == "::" || inbound.Listen == "::0" {
		oldInbound.Tag = fmt.Sprintf("inbound-%v", inbound.Port)
	} else {
		oldInbound.Tag = fmt.Sprintf("inbound-%v:%v", inbound.Listen, inbound.Port)
	}

	// removing an inbound closes its connections, so an edit the core does not
	// see, such as a new remark or quota, leaves it running
	unchanged := enabled && before.Enable && inbound.Enable && sameCoreInbound(&before, oldInbound)
	if unchanged && coreHas(func(api *xray.XrayAPI) (bool, error) { return api.HasInbound(tag) }) {
		logger.Debug("Inbound unchanged for the core:", tag)
	} else {
		s.xrayApi.Init(p.GetAPIAddr())
		removed, err2 := s.takeFromCore(tag)
		coreChanged = removed
		if err2 != nil {
			logger.Debug("Unable to delete old inbound by api:", err2)
			// a disabled inbound that stays so has no place in the core
			if needRestart = before.Enable || inbound.Enable; needRestart {
				restartOutOfStep()
			}
		} else if inbound.Enable {
			coreChanged = true
			if err2 = s.addToCore(tx, *oldInbound); err2 != nil {
				logger.Debug("Unable to update inbound by api:", err2)
				needRestart = true
			}
		}
		s.xrayApi.Close()
	}

	syncInbound := *oldInbound
	syncInbound.Enable = inbound.Enable
	newClients, err := s.GetClients(&syncInbound)
	if err != nil {
		return inbound, needRestart, err
	}
	s.syncIpLimitStore(
		ipLimitUpdatesFromClients(&syncInbound, newClients),
		ipLimitRemovedEmails(oldClients, newClients),
	)
	return inbound, needRestart, tx.Save(oldInbound).Error
}

// addToCore gives the running core an inbound as a restart would: without the
// clients that are switched off or, by their stored traffic, have run out. The
// API has to be connected.
func (s *InboundService) addToCore(tx *gorm.DB, inbound model.Inbound) error {
	inbound.ClientStats = nil
	if err := tx.Where("inbound_id = ?", inbound.Id).Find(&inbound.ClientStats).Error; err != nil {
		return err
	}
	config, include, err := coreInbound(&inbound)
	if err != nil {
		return err
	}
	if !include {
		return nil
	}
	raw, err := json.Marshal(config)
	if err != nil {
		return err
	}
	if err = s.xrayApi.AddInbound(raw); err == nil {
		logger.Debug("Inbound added by api:", inbound.Tag)
	} else {
		// the core may be slow and take it yet, or be without an inbound that
		// the config it was started with has
		restartOutOfStep()
	}
	return err
}

// addUserToCore adds a user to an inbound of the running core. Where that fails
// because the core is without an enabled inbound, as with one that addToCore
// left out, it asks for a restart that is not skipped: the core may have been
// started with the very config that this user leads back to. A core that does
// not say whether it has the inbound is taken to be without it. The core is
// asked about an inbound once for all the users that share asked, which holds
// the tags asked about and may be nil for a single user.
func addUserToCore(api *xray.XrayAPI, inbound *model.Inbound, user map[string]interface{}, asked map[string]bool) error {
	err := api.AddUser(string(inbound.Protocol), inbound.Tag, user)
	if err != nil && inbound.Enable && !asked[inbound.Tag] {
		if asked != nil {
			asked[inbound.Tag] = true
		}
		if has, askErr := api.HasInbound(inbound.Tag); askErr != nil || !has {
			restartOutOfStep()
		}
	}
	return err
}

// takeFromCore removes an inbound from the running core and reports whether it
// was there: one that addToCore left out is not, which is no error. After an
// error nobody knows what the core has: where it should have had the inbound,
// the caller asks for a restart that is not skipped. The API has to be connected.
func (s *InboundService) takeFromCore(tag string) (removed bool, err error) {
	if err = s.xrayApi.DelInbound(tag); err == nil {
		return true, nil
	}
	if status.Code(err) != codes.DeadlineExceeded {
		if has, askErr := s.xrayApi.HasInbound(tag); askErr == nil && !has {
			return false, nil
		}
	}
	return false, err
}

func (s *InboundService) updateClientTraffics(tx *gorm.DB, oldInbound *model.Inbound, newInbound *model.Inbound) error {
	oldClients, err := s.GetClients(oldInbound)
	if err != nil {
		return err
	}
	newClients, err := s.GetClients(newInbound)
	if err != nil {
		return err
	}

	var emailExists bool

	for _, oldClient := range oldClients {
		emailExists = false
		for _, newClient := range newClients {
			if oldClient.Email == newClient.Email {
				emailExists = true
				break
			}
		}
		if !emailExists {
			err = s.DelClientStat(tx, oldClient.Email)
			if err != nil {
				return err
			}
		}
	}
	for _, newClient := range newClients {
		emailExists = false
		for _, oldClient := range oldClients {
			if newClient.Email == oldClient.Email {
				emailExists = true
				break
			}
		}
		if !emailExists {
			err = s.AddClientStat(tx, oldInbound.Id, &newClient)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// xrayUserPayload builds the account fields the Xray API needs to add one client
// over gRPC. Only the fields belonging to the inbound's protocol are read on the
// other side, so it is safe to always fill in all of them. settings is the
// inbound's decoded settings, needed for the Shadowsocks cipher.
func xrayUserPayload(settings map[string]interface{}, client *model.Client) map[string]interface{} {
	cipher, _ := settings["method"].(string)
	flow := client.Flow
	// as in the config: the core knows only vision, udp443 is the panel's
	if flow == "xtls-rprx-vision-udp443" {
		flow = "xtls-rprx-vision"
	}
	payload := map[string]interface{}{
		"email":        client.Email,
		"id":           client.ID,
		"auth":         client.Auth,
		"pass":         client.Pass,
		"flow":         flow,
		"password":     client.Password,
		"cipher":       cipher,
		"publicKey":    client.PublicKey,
		"preSharedKey": client.PreSharedKey,
		"allowedIPs":   client.AllowedIPs,
		"keepAlive":    client.KeepAlive,
	}
	if client.Reverse != nil && client.Reverse.Tag != "" {
		reverse := map[string]interface{}{"tag": client.Reverse.Tag}
		if len(client.Reverse.Sniffing) > 0 {
			reverse["sniffing"] = client.Reverse.Sniffing
		}
		payload["reverse"] = reverse
	}
	return payload
}

func (s *InboundService) AddInboundClient(data *model.Inbound) (bool, error) {
	clients, err := s.GetClients(data)
	if err != nil {
		return false, err
	}

	var settings map[string]interface{}
	err = json.Unmarshal([]byte(data.Settings), &settings)
	if err != nil {
		return false, err
	}

	interfaceClients := settings["clients"].([]interface{})
	existEmail, err := s.checkEmailsExistForClients(clients)
	if err != nil {
		return false, err
	}
	if existEmail != "" {
		return false, common.NewError("Duplicate email:", existEmail)
	}

	oldInbound, err := s.GetInbound(data.Id)
	if err != nil {
		return false, err
	}

	// Secure client ID
	for _, client := range clients {
		switch oldInbound.Protocol {
		case "trojan":
			if client.Password == "" {
				return false, common.NewError("empty client ID")
			}
		case "shadowsocks":
			if client.Email == "" {
				return false, common.NewError("empty client ID")
			}
		case "hysteria":
			if client.Auth == "" {
				return false, common.NewError("empty client ID")
			}
		case "wireguard":
			if client.PublicKey == "" || client.Email == "" {
				return false, common.NewError("empty client ID")
			}
		case "masque":
			if client.Pass == "" || client.Email == "" {
				return false, common.NewError("empty client ID")
			}
		default:
			if client.ID == "" {
				return false, common.NewError("empty client ID")
			}
		}
	}

	var oldSettings map[string]interface{}
	err = json.Unmarshal([]byte(oldInbound.Settings), &oldSettings)
	if err != nil {
		return false, err
	}

	oldClients := oldSettings["clients"].([]interface{})
	oldClients = append(oldClients, interfaceClients...)

	oldSettings["clients"] = oldClients

	newSettings, err := json.MarshalIndent(oldSettings, "", "  ")
	if err != nil {
		return false, err
	}

	oldInbound.Settings = string(newSettings)
	if err = xray.CheckShadowsocks2022Keys(string(oldInbound.Protocol), oldInbound.Settings); err != nil {
		return false, err
	}
	if err = xray.CheckXDriveInbound(string(oldInbound.Protocol), oldInbound.Settings, oldInbound.StreamSettings); err != nil {
		return false, err
	}

	db := database.GetDB()
	tx := db.Begin()

	defer func() {
		if err != nil {
			tx.Rollback()
		} else {
			tx.Commit()
		}
	}()

	needRestart := false
	s.xrayApi.Init(p.GetAPIAddr())
	asked := map[string]bool{}
	for _, client := range clients {
		if len(client.Email) > 0 {
			s.AddClientStat(tx, data.Id, &client)
			if client.Enable {
				err1 := addUserToCore(&s.xrayApi, oldInbound, xrayUserPayload(oldSettings, &client), asked)
				if err1 == nil {
					logger.Debug("Client added by api:", client.Email)
				} else {
					logger.Debug("Error in adding client by api:", err1)
					needRestart = true
				}
			}
		} else {
			needRestart = true
		}
	}
	s.xrayApi.Close()

	err = tx.Save(oldInbound).Error
	if err == nil {
		s.syncIpLimitStore(ipLimitUpdatesFromClients(oldInbound, clients), nil)
	}
	return needRestart, err
}

func (s *InboundService) DelInboundClient(inboundId int, clientId string) (bool, error) {
	oldInbound, err := s.GetInbound(inboundId)
	if err != nil {
		logger.Error("Load Old Data Error")
		return false, err
	}
	var settings map[string]interface{}
	err = json.Unmarshal([]byte(oldInbound.Settings), &settings)
	if err != nil {
		return false, err
	}

	email := ""
	client_key := "id"
	switch oldInbound.Protocol {
	case "trojan":
		client_key = "password"
	case "shadowsocks":
		client_key = "email"
	case "hysteria":
		client_key = "auth"
	case "wireguard", "masque":
		client_key = "email"
	}

	interfaceClients := settings["clients"].([]interface{})
	var newClients []interface{}
	needApiDel := false
	for _, client := range interfaceClients {
		c := client.(map[string]interface{})
		c_id := c[client_key].(string)
		if c_id == clientId {
			email, _ = c["email"].(string)
			needApiDel, _ = c["enable"].(bool)
		} else {
			newClients = append(newClients, client)
		}
	}

	if len(newClients) == 0 {
		return false, common.NewError("no client remained in Inbound")
	}

	settings["clients"] = newClients
	newSettings, err := json.MarshalIndent(settings, "", "  ")
	if err != nil {
		return false, err
	}

	oldInbound.Settings = string(newSettings)

	db := database.GetDB()
	needRestart := false

	if len(email) > 0 {
		notDepleted := true
		err = db.Model(xray.ClientTraffic{}).Select("enable").Where("email = ?", email).First(&notDepleted).Error
		if err != nil {
			logger.Error("Get stats error")
			return false, err
		}
		err = s.DelClientStat(db, email)
		if err != nil {
			logger.Error("Delete stats Data Error")
			return false, err
		}
		if needApiDel && notDepleted {
			s.xrayApi.Init(p.GetAPIAddr())
			onlineIPs := s.collectClientOnlineIPs(email)
			err1 := s.xrayApi.RemoveUser(oldInbound.Tag, email)
			if err1 == nil {
				logger.Debug("Client deleted by api:", email)
				blockIPsForPort(onlineIPs, uint16(oldInbound.Port))
				needRestart = false
			} else {
				if strings.Contains(err1.Error(), fmt.Sprintf("User %s not found.", email)) {
					logger.Debug("User is already deleted. Nothing to do more...")
				} else {
					logger.Debug("Error in deleting client by api:", err1)
					needRestart = true
				}
			}
			s.xrayApi.Close()
		}
	}
	err = db.Save(oldInbound).Error
	if err == nil && email != "" {
		s.syncIpLimitStore(nil, []string{email})
	}
	return needRestart, err
}

func (s *InboundService) UpdateInboundClient(data *model.Inbound, clientId string) (needRestart bool, err error) {
	clients, err := s.GetClients(data)
	if err != nil {
		return false, err
	}

	var settings map[string]interface{}
	err = json.Unmarshal([]byte(data.Settings), &settings)
	if err != nil {
		return false, err
	}

	interfaceClients := settings["clients"].([]interface{})

	oldInbound, err := s.GetInbound(data.Id)
	if err != nil {
		return false, err
	}

	oldClients, err := s.GetClients(oldInbound)
	if err != nil {
		return false, err
	}

	oldEmail := ""
	newClientId := ""
	clientIndex := -1
	for index, oldClient := range oldClients {
		oldClientId := ""
		switch oldInbound.Protocol {
		case "trojan":
			oldClientId = oldClient.Password
			newClientId = clients[0].Password
		case "shadowsocks":
			oldClientId = oldClient.Email
			newClientId = clients[0].Email
		case "hysteria":
			oldClientId = oldClient.Auth
			newClientId = clients[0].Auth
		case "wireguard", "masque":
			oldClientId = oldClient.Email
			newClientId = clients[0].Email
		default:
			oldClientId = oldClient.ID
			newClientId = clients[0].ID
		}
		if clientId == oldClientId {
			oldEmail = oldClient.Email
			clientIndex = index
			break
		}
	}

	// Validate new client ID
	if newClientId == "" || clientIndex == -1 {
		return false, common.NewError("empty client ID")
	}

	if len(clients[0].Email) > 0 && clients[0].Email != oldEmail {
		existEmail, err := s.checkEmailsExistForClients(clients)
		if err != nil {
			return false, err
		}
		if existEmail != "" {
			return false, common.NewError("Duplicate email:", existEmail)
		}
	}

	var oldSettings map[string]interface{}
	err = json.Unmarshal([]byte(oldInbound.Settings), &oldSettings)
	if err != nil {
		return false, err
	}
	settingsClients := oldSettings["clients"].([]interface{})
	settingsClients[clientIndex] = interfaceClients[0]
	oldSettings["clients"] = settingsClients

	newSettings, err := json.MarshalIndent(oldSettings, "", "  ")
	if err != nil {
		return false, err
	}

	oldInbound.Settings = string(newSettings)
	if err = xray.CheckShadowsocks2022Keys(string(oldInbound.Protocol), oldInbound.Settings); err != nil {
		return false, err
	}
	if err = xray.CheckXDriveInbound(string(oldInbound.Protocol), oldInbound.Settings, oldInbound.StreamSettings); err != nil {
		return false, err
	}
	db := database.GetDB()
	tx := db.Begin()

	coreChanged := false
	defer func() {
		if err != nil {
			tx.Rollback()
		} else {
			err = tx.Commit().Error
		}
		if err != nil && coreChanged {
			restartOutOfStep()
		}
	}()

	// asked before the update below enables the traffic row of an expired
	// client, which the core does not have
	unchanged := oldInbound.Enable && sameCoreClient(oldSettings, &oldClients[clientIndex], &clients[0])
	if unchanged {
		unchanged, err = stillEnabled(tx, xray.ClientTraffic{}, "email = ?", oldEmail)
	}
	if err == nil && unchanged {
		unchanged, err = stillEnabled(tx, model.Inbound{}, "id = ?", oldInbound.Id)
	}
	if err != nil {
		return false, err
	}
	unchanged = unchanged && coreHas(func(api *xray.XrayAPI) (bool, error) { return api.HasUser(oldInbound.Tag, oldEmail) })

	if len(clients[0].Email) > 0 {
		if len(oldEmail) > 0 {
			err = s.UpdateClientStat(tx, oldEmail, &clients[0])
			if err != nil {
				return false, err
			}
		} else {
			s.AddClientStat(tx, data.Id, &clients[0])
		}
	} else {
		err = s.DelClientStat(tx, oldEmail)
		if err != nil {
			return false, err
		}
	}
	if unchanged {
		// removing a user closes its connections, so an edit the core does not
		// see, such as a new quota or expiry, leaves it alone
		logger.Debug("Client unchanged for the core:", oldEmail)
	} else if len(oldEmail) > 0 {
		s.xrayApi.Init(p.GetAPIAddr())
		if oldClients[clientIndex].Enable {
			var onlineIPs []string
			if !clients[0].Enable {
				onlineIPs = s.collectClientOnlineIPs(oldEmail)
			}
			err1 := s.xrayApi.RemoveUser(oldInbound.Tag, oldEmail)
			if err1 == nil {
				coreChanged = true
				logger.Debug("Old client deleted by api:", oldEmail)
				blockIPsForPort(onlineIPs, uint16(oldInbound.Port))
			} else {
				if strings.Contains(err1.Error(), fmt.Sprintf("User %s not found.", oldEmail)) {
					logger.Debug("User is already deleted. Nothing to do more...")
				} else {
					coreChanged = true
					logger.Debug("Error in deleting client by api:", err1)
					needRestart = true
				}
			}
		}
		if clients[0].Enable {
			coreChanged = true
			err1 := addUserToCore(&s.xrayApi, oldInbound, xrayUserPayload(oldSettings, &clients[0]), nil)
			if err1 == nil {
				logger.Debug("Client edited by api:", clients[0].Email)
			} else {
				logger.Debug("Error in adding client by api:", err1)
				needRestart = true
			}
		}
		s.xrayApi.Close()
	} else {
		logger.Debug("Client old email not found")
		needRestart = true
	}
	err = tx.Save(oldInbound).Error
	if err == nil {
		removeEmails := []string{}
		if oldEmail != "" && oldEmail != clients[0].Email {
			removeEmails = append(removeEmails, oldEmail)
		}
		update := ipLimitUpdatesFromClients(oldInbound, []model.Client{clients[0]})
		update[0].ResetIPs = true
		s.syncIpLimitStore(update, removeEmails)
	}
	return needRestart, err
}

func (s *InboundService) AddTraffic(inboundTraffics []*xray.Traffic, clientTraffics []*xray.ClientTraffic) (error, bool) {
	var err error
	db := database.GetDB()
	tx := db.Begin()

	defer func() {
		if err != nil {
			tx.Rollback()
		} else {
			tx.Commit()
		}
	}()
	err = s.addInboundTraffic(tx, inboundTraffics)
	if err != nil {
		return err, false
	}
	err = s.addClientTraffic(tx, clientTraffics)
	if err != nil {
		return err, false
	}

	needRestart0, count, err := s.autoRenewClients(tx)
	if err != nil {
		logger.Warning("Error in renew clients:", err)
	} else if count > 0 {
		logger.Debugf("%v clients renewed", count)
	}

	needRestart1, count, err := s.disableInvalidClients(tx)
	if err != nil {
		logger.Warning("Error in disabling invalid clients:", err)
	} else if count > 0 {
		logger.Debugf("%v clients disabled", count)
	}

	needRestart2, count, err := s.disableInvalidInbounds(tx)
	if err != nil {
		logger.Warning("Error in disabling invalid inbounds:", err)
	} else if count > 0 {
		logger.Debugf("%v inbounds disabled", count)
	}
	return nil, (needRestart0 || needRestart1 || needRestart2)
}

func (s *InboundService) addInboundTraffic(tx *gorm.DB, traffics []*xray.Traffic) error {
	if len(traffics) == 0 {
		return nil
	}

	var err error

	for _, traffic := range traffics {
		if traffic.IsInbound {
			err = tx.Model(&model.Inbound{}).Where("tag = ?", traffic.Tag).
				Updates(map[string]interface{}{
					"up":   gorm.Expr("up + ?", traffic.Up),
					"down": gorm.Expr("down + ?", traffic.Down),
				}).Error
			if err != nil {
				return err
			}
		}
	}
	return nil
}

type newExpiryTime struct {
	Email         string
	NewExpiryTime int64
}

func (s *InboundService) addClientTraffic(tx *gorm.DB, traffics []*xray.ClientTraffic) (err error) {
	if len(traffics) == 0 {
		return nil
	}

	emails := make([]string, 0, len(traffics))
	for _, traffic := range traffics {
		emails = append(emails, traffic.Email)
	}
	dbClientTraffics := make([]*xray.ClientTraffic, 0, len(traffics))
	for i := 0; i < len(emails); i += safeBatchSize {
		end := i + safeBatchSize
		if end > len(emails) {
			end = len(emails)
		}

		batchClientTraffics := make([]*xray.ClientTraffic, 0, end-i)
		err = tx.Model(xray.ClientTraffic{}).Where("email IN ?", emails[i:end]).Find(&batchClientTraffics).Error
		if err != nil {
			return err
		}
		dbClientTraffics = append(dbClientTraffics, batchClientTraffics...)
	}

	// Avoid empty slice error
	if len(dbClientTraffics) == 0 {
		return nil
	}

	inboundExpiryTimeMap := make(map[int][]newExpiryTime, 0)
	for index, t := range dbClientTraffics {
		if t.ExpiryTime < 0 {
			newClientExpiryTime := (time.Now().Unix() * 1000) - int64(t.ExpiryTime)
			newExpiryTime := newExpiryTime{
				Email:         t.Email,
				NewExpiryTime: newClientExpiryTime,
			}
			inboundExpiryTimeMap[t.InboundId] = append(inboundExpiryTimeMap[t.InboundId], newExpiryTime)
			dbClientTraffics[index].ExpiryTime = newClientExpiryTime
		}
	}

	err = s.adjustTraffics(tx, inboundExpiryTimeMap)
	if err != nil {
		return err
	}

	for dbTraffic_index := range dbClientTraffics {
		for traffic_index := range traffics {
			if dbClientTraffics[dbTraffic_index].Email == traffics[traffic_index].Email {
				dbClientTraffics[dbTraffic_index].Up += traffics[traffic_index].Up
				dbClientTraffics[dbTraffic_index].Down += traffics[traffic_index].Down
				break
			}
		}
	}

	for i := 0; i < len(dbClientTraffics); i += safeBatchSize {
		end := i + safeBatchSize
		if end > len(dbClientTraffics) {
			end = len(dbClientTraffics)
		}

		err = tx.Save(dbClientTraffics[i:end]).Error
		if err != nil {
			logger.Warning("AddClientTraffic update data ", err)
			return nil
		}
	}

	return nil
}

func (s *InboundService) adjustTraffics(tx *gorm.DB, inboundExpiryTimeMap map[int][]newExpiryTime) error {
	if len(inboundExpiryTimeMap) == 0 {
		return nil
	}

	inboundIds := make([]int, 0)
	for inId := range inboundExpiryTimeMap {
		inboundIds = append(inboundIds, inId)
	}
	inbounds := make([]*model.Inbound, 0, len(inboundIds))
	for i := 0; i < len(inboundIds); i += safeBatchSize {
		end := i + safeBatchSize
		if end > len(inboundIds) {
			end = len(inboundIds)
		}

		batchInbounds := make([]*model.Inbound, 0, end-i)
		err := tx.Model(model.Inbound{}).Where("id IN ?", inboundIds[i:end]).Find(&batchInbounds).Error
		if err != nil {
			return err
		}
		inbounds = append(inbounds, batchInbounds...)
	}
	for inbound_index := range inbounds {
		settings := map[string]interface{}{}
		json.Unmarshal([]byte(inbounds[inbound_index].Settings), &settings)
		clients, ok := settings["clients"].([]interface{})
		inbEmails := inboundExpiryTimeMap[inbounds[inbound_index].Id]
		if ok {
			var newClients []interface{}
			for client_index := range clients {
				c := clients[client_index].(map[string]interface{})
				for index := range inbEmails {
					if c["email"] == inbEmails[index].Email {
						c["expiryTime"] = inbEmails[index].NewExpiryTime
						break
					}
				}
				newClients = append(newClients, interface{}(c))
			}
			settings["clients"] = newClients
			modifiedSettings, err := json.MarshalIndent(settings, "", "  ")
			if err != nil {
				return err
			}

			inbounds[inbound_index].Settings = string(modifiedSettings)
		}
	}

	for i := 0; i < len(inbounds); i += safeBatchSize {
		end := i + safeBatchSize
		if end > len(inbounds) {
			end = len(inbounds)
		}

		err := tx.Save(inbounds[i:end]).Error
		if err != nil {
			logger.Warning("AddClientTraffic update inbounds ", err)
			break
		}
	}

	return nil
}

func (s *InboundService) autoRenewClients(tx *gorm.DB) (bool, int64, error) {
	// check for time expired
	var traffics []*xray.ClientTraffic
	now := time.Now().Unix() * 1000
	var err, err1 error

	err = tx.Model(xray.ClientTraffic{}).Where("reset > 0 and expiry_time > 0 and expiry_time <= ?", now).Find(&traffics).Error
	if err != nil {
		return false, 0, err
	}
	// return if there is no client to renew
	if len(traffics) == 0 {
		return false, 0, nil
	}

	var inbound_ids []int
	var inbounds []*model.Inbound
	needRestart := false
	var clientsToAdd []struct {
		inbound *model.Inbound
		client  map[string]interface{}
	}

	for _, traffic := range traffics {
		inbound_ids = append(inbound_ids, traffic.InboundId)
	}
	err = tx.Model(model.Inbound{}).Where("id IN ?", inbound_ids).Find(&inbounds).Error
	if err != nil {
		return false, 0, err
	}
	for inbound_index := range inbounds {
		settings := map[string]interface{}{}
		json.Unmarshal([]byte(inbounds[inbound_index].Settings), &settings)
		clients := settings["clients"].([]interface{})
		for client_index := range clients {
			c := clients[client_index].(map[string]interface{})
			for traffic_index, traffic := range traffics {
				if traffic.Email == c["email"].(string) {
					newExpiryTime := traffic.ExpiryTime
					for newExpiryTime < now {
						newExpiryTime += (int64(traffic.Reset) * 86400000)
					}
					c["expiryTime"] = newExpiryTime
					traffics[traffic_index].ExpiryTime = newExpiryTime
					traffics[traffic_index].Down = 0
					traffics[traffic_index].Up = 0
					// the row of a client that is switched off says so, and stays
					if enable, ok := c["enable"].(bool); !traffic.Enable && (!ok || enable) {
						traffics[traffic_index].Enable = true
						clientsToAdd = append(clientsToAdd,
							struct {
								inbound *model.Inbound
								client  map[string]interface{}
							}{
								inbound: inbounds[inbound_index],
								client:  xrayUserPayload(settings, clientOf(c)),
							})
					}
					clients[client_index] = interface{}(c)
					break
				}
			}
		}
		settings["clients"] = clients
		newSettings, err := json.MarshalIndent(settings, "", "  ")
		if err != nil {
			return false, 0, err
		}
		inbounds[inbound_index].Settings = string(newSettings)
	}
	if len(inbounds) > 0 {
		err = tx.Save(inbounds).Error
		if err != nil {
			return false, 0, err
		}
	}
	err = tx.Save(traffics).Error
	if err != nil {
		return false, 0, err
	}
	if p != nil {
		err1 = s.xrayApi.Init(p.GetAPIAddr())
		if err1 != nil {
			return true, int64(len(traffics)), nil
		}
		asked := map[string]bool{}
		for _, clientToAdd := range clientsToAdd {
			err1 = addUserToCore(&s.xrayApi, clientToAdd.inbound, clientToAdd.client, asked)
			if err1 != nil {
				needRestart = true
			}
		}
		s.xrayApi.Close()
	}
	return needRestart, int64(len(traffics)), nil
}

func (s *InboundService) disableInvalidInbounds(tx *gorm.DB) (bool, int64, error) {
	now := time.Now().Unix() * 1000
	needRestart := false

	if p != nil {
		var tags []string
		err := tx.Table("inbounds").
			Select("inbounds.tag").
			Where("((total > 0 and up + down >= total) or (expiry_time > 0 and expiry_time <= ?)) and enable = ?", now, true).
			Scan(&tags).Error
		if err != nil {
			return false, 0, err
		}
		s.xrayApi.Init(p.GetAPIAddr())
		for _, tag := range tags {
			_, err1 := s.takeFromCore(tag)
			if err1 == nil {
				logger.Debug("Inbound disabled by api:", tag)
			} else {
				logger.Debug("Error in disabling inbound by api:", err1)
				needRestart = true
				restartOutOfStep()
			}
		}
		s.xrayApi.Close()
	}

	result := tx.Model(model.Inbound{}).
		Where("((total > 0 and up + down >= total) or (expiry_time > 0 and expiry_time <= ?)) and enable = ?", now, true).
		Update("enable", false)
	err := result.Error
	count := result.RowsAffected
	return needRestart, count, err
}

func (s *InboundService) collectClientOnlineIPs(email string) []string {
	if ipLimitFw == nil || !ipLimitFw.Supported() {
		return nil
	}
	ipMap, err := s.xrayApi.GetUserOnlineIpList(email)
	if err != nil {
		logger.Debug("get online ip list failed for ", email, ": ", err)
		return nil
	}
	ips := make([]string, 0, len(ipMap))
	for ip := range ipMap {
		ips = append(ips, ip)
	}
	return ips
}

func (s *InboundService) disableInvalidClients(tx *gorm.DB) (bool, int64, error) {
	now := time.Now().Unix() * 1000
	needRestart := false

	if p != nil {
		var results []struct {
			Tag   string
			Port  int
			Email string
		}

		err := tx.Table("inbounds").
			Select("inbounds.tag, inbounds.port, client_traffics.email").
			Joins("JOIN client_traffics ON inbounds.id = client_traffics.inbound_id").
			Where("((client_traffics.total > 0 AND client_traffics.up + client_traffics.down >= client_traffics.total) OR (client_traffics.expiry_time > 0 AND client_traffics.expiry_time <= ?)) AND client_traffics.enable = ?", now, true).
			Scan(&results).Error
		if err != nil {
			return false, 0, err
		}
		s.xrayApi.Init(p.GetAPIAddr())
		for _, result := range results {
			onlineIPs := s.collectClientOnlineIPs(result.Email)
			err1 := s.xrayApi.RemoveUser(result.Tag, result.Email)
			if err1 == nil {
				logger.Debug("Client disabled by api:", result.Email)
				blockIPsForPort(onlineIPs, uint16(result.Port))
			} else {
				if strings.Contains(err1.Error(), fmt.Sprintf("User %s not found.", result.Email)) {
					logger.Debug("User is already disabled. Nothing to do more...")
				} else {
					logger.Debug("Error in disabling client by api:", err1)
					needRestart = true
				}
			}
		}
		s.xrayApi.Close()
	}
	result := tx.Model(xray.ClientTraffic{}).
		Where("((total > 0 and up + down >= total) or (expiry_time > 0 and expiry_time <= ?)) and enable = ?", now, true).
		Update("enable", false)
	err := result.Error
	count := result.RowsAffected
	return needRestart, count, err
}

func (s *InboundService) AddClientStat(tx *gorm.DB, inboundId int, client *model.Client) error {
	clientTraffic := xray.ClientTraffic{}
	clientTraffic.InboundId = inboundId
	clientTraffic.Email = client.Email
	clientTraffic.Total = client.TotalGB
	clientTraffic.ExpiryTime = client.ExpiryTime
	clientTraffic.Enable = client.Enable
	clientTraffic.Up = 0
	clientTraffic.Down = 0
	clientTraffic.Reset = client.Reset
	result := tx.Create(&clientTraffic)
	err := result.Error
	return err
}

func (s *InboundService) UpdateClientStat(tx *gorm.DB, email string, client *model.Client) error {
	result := tx.Model(xray.ClientTraffic{}).
		Where("email = ?", email).
		Updates(map[string]interface{}{
			"enable":      client.Enable,
			"email":       client.Email,
			"total":       client.TotalGB,
			"expiry_time": client.ExpiryTime,
			"reset":       client.Reset,
		})
	err := result.Error
	return err
}

func (s *InboundService) DelClientStat(tx *gorm.DB, email string) error {
	return tx.Where("email = ?", email).Delete(xray.ClientTraffic{}).Error
}

func (s *InboundService) ResetClientTraffic(id int, clientEmail string) (bool, error) {
	needRestart := false

	traffic, err := s.GetClientTrafficByEmail(clientEmail)
	if err != nil {
		return false, err
	}

	if !traffic.Enable {
		inbound, err := s.GetInbound(id)
		if err != nil {
			return false, err
		}
		clients, err := s.GetClients(inbound)
		if err != nil {
			return false, err
		}
		for _, client := range clients {
			if client.Email == clientEmail && client.Enable {
				var oldSettings map[string]interface{}
				if err = json.Unmarshal([]byte(inbound.Settings), &oldSettings); err != nil {
					return false, err
				}
				s.xrayApi.Init(p.GetAPIAddr())
				err1 := addUserToCore(&s.xrayApi, inbound, xrayUserPayload(oldSettings, &client), nil)
				if err1 == nil {
					logger.Debug("Client enabled due to reset traffic:", clientEmail)
				} else {
					logger.Debug("Error in enabling client by api:", err1)
					needRestart = true
				}
				s.xrayApi.Close()
				break
			}
		}
	}

	traffic.Up = 0
	traffic.Down = 0
	traffic.Enable = true

	db := database.GetDB()
	err = db.Save(traffic).Error
	if err != nil {
		return false, err
	}

	return needRestart, nil
}

// ResetAllClientTraffics zeroes the traffic of an inbound's clients, or of all
// clients for -1, and gives those that had run out back to the core. It reports
// whether that takes a restart.
func (s *InboundService) ResetAllClientTraffics(id int) (needRestart bool, err error) {
	tx := database.GetDB().Begin()
	var added []coreUser
	// its own connection: other requests close the one of the service
	var api xray.XrayAPI
	defer api.Close()
	defer func() {
		if err != nil {
			tx.Rollback()
			return
		}
		if err = tx.Commit().Error; err != nil && len(added) > 0 {
			// still disabled in the database, where the traffic job no longer
			// looks at them
			for _, user := range added {
				api.RemoveUser(user.tag, user.payload["email"].(string))
			}
		}
	}()

	rows := func() *gorm.DB {
		if id == -1 {
			return tx.Model(xray.ClientTraffic{}).Where("inbound_id > ?", id)
		}
		return tx.Model(xray.ClientTraffic{}).Where("inbound_id = ?", id)
	}
	now := time.Now().UnixMilli()
	// the write comes first, so that this waits for a running traffic job
	if err = rows().Updates(map[string]interface{}{"up": 0, "down": 0}).Error; err != nil {
		return false, err
	}
	// an expired client gets nothing from a reset
	ranOut := func() *gorm.DB {
		return rows().Where("enable = ? AND (expiry_time <= 0 OR expiry_time > ?)", false, now)
	}
	var disabled []xray.ClientTraffic
	if err = ranOut().Find(&disabled).Error; err != nil {
		return false, err
	}
	if len(disabled) == 0 {
		return false, nil
	}
	if err = ranOut().Update("enable", true).Error; err != nil {
		return false, err
	}
	users, err := s.usersToEnable(tx, disabled)
	if err != nil || len(users) == 0 {
		return false, err
	}
	if p == nil {
		return true, nil
	}

	// A restart that is not forced would not do: it is skipped when the config
	// is the one the core was started with, before these clients ran out.
	if err1 := api.Init(p.GetAPIAddr()); err1 != nil {
		logger.Debug("Unable to enable clients by api:", err1)
		return true, nil
	}
	asked := map[string]bool{}
	for _, user := range users {
		if err1 := addUserToCore(&api, &model.Inbound{Protocol: model.Protocol(user.protocol), Tag: user.tag, Enable: true}, user.payload, asked); err1 != nil {
			logger.Debug("Error in enabling client by api:", err1)
			needRestart = true
		} else {
			added = append(added, user)
		}
	}
	return needRestart, nil
}

// coreUser is a client as the core's API takes it.
type coreUser struct {
	protocol string
	tag      string
	payload  map[string]interface{}
}

// usersToEnable lists the clients of the given traffic rows that belong in the
// core once their rows are enabled.
func (s *InboundService) usersToEnable(tx *gorm.DB, traffics []xray.ClientTraffic) ([]coreUser, error) {
	emails := map[string]bool{}
	for _, traffic := range traffics {
		emails[traffic.Email] = true
	}
	var inbounds []*model.Inbound
	if err := tx.Where("enable = ?", true).Find(&inbounds).Error; err != nil {
		return nil, err
	}
	var users []coreUser
	for _, inbound := range inbounds {
		settings := map[string]interface{}{}
		json.Unmarshal([]byte(inbound.Settings), &settings)
		clients, _ := settings["clients"].([]interface{})
		for _, raw := range clients {
			fields, _ := raw.(map[string]interface{})
			client := clientOf(fields)
			// as in the config, only a client switched off stays out
			if enable, ok := fields["enable"].(bool); ok && !enable {
				continue
			}
			if client.Email != "" && emails[client.Email] {
				users = append(users, coreUser{string(inbound.Protocol), inbound.Tag, xrayUserPayload(settings, client)})
			}
		}
	}
	return users, nil
}

func (s *InboundService) ResetAllTraffics() error {
	db := database.GetDB()

	result := db.Model(model.Inbound{}).
		Where("user_id > ?", 0).
		Updates(map[string]interface{}{"up": 0, "down": 0})

	err := result.Error
	return err
}

func (s *InboundService) DelDepletedClients(id int) (err error) {
	db := database.GetDB()
	tx := db.Begin()
	defer func() {
		if err == nil {
			tx.Commit()
		} else {
			tx.Rollback()
		}
	}()

	whereText := "reset = 0 and inbound_id "
	if id < 0 {
		whereText += "> ?"
	} else {
		whereText += "= ?"
	}

	depletedClients := []xray.ClientTraffic{}
	err = db.Model(xray.ClientTraffic{}).Where(whereText+" and enable = ?", id, false).Select("inbound_id, GROUP_CONCAT(email) as email").Group("inbound_id").Find(&depletedClients).Error
	if err != nil {
		return err
	}

	for _, depletedClient := range depletedClients {
		emails := strings.Split(depletedClient.Email, ",")
		oldInbound, err := s.GetInbound(depletedClient.InboundId)
		if err != nil {
			return err
		}
		var oldSettings map[string]interface{}
		err = json.Unmarshal([]byte(oldInbound.Settings), &oldSettings)
		if err != nil {
			return err
		}

		oldClients := oldSettings["clients"].([]interface{})
		var newClients []interface{}
		for _, client := range oldClients {
			deplete := false
			c := client.(map[string]interface{})
			for _, email := range emails {
				if email == c["email"].(string) {
					deplete = true
					break
				}
			}
			if !deplete {
				newClients = append(newClients, client)
			}
		}
		if len(newClients) > 0 {
			oldSettings["clients"] = newClients

			newSettings, err := json.MarshalIndent(oldSettings, "", "  ")
			if err != nil {
				return err
			}

			oldInbound.Settings = string(newSettings)
			err = tx.Save(oldInbound).Error
			if err != nil {
				return err
			}
		} else {
			// Delete inbound if no client remains
			s.DelInbound(depletedClient.InboundId)
		}
	}

	err = tx.Where(whereText+" and enable = ?", id, false).Delete(xray.ClientTraffic{}).Error
	if err != nil {
		return err
	}

	return nil
}

func (s *InboundService) GetClientTrafficTgBot(tgid string, tguname string) ([]*xray.ClientTraffic, error) {
	db := database.GetDB()
	var traffics []*xray.ClientTraffic
	err := db.Model(xray.ClientTraffic{}).Where(`email IN(
		SELECT JSON_EXTRACT(client.value, '$.email') as email
		FROM inbounds,
	  	JSON_EACH(JSON_EXTRACT(inbounds.settings, '$.clients')) AS client
		WHERE
	  	JSON_EXTRACT(client.value, '$.tgId') in (?,?)
		)`, tgid, tguname).Find(&traffics).Error
	if err != nil {
		if err == gorm.ErrRecordNotFound {
			logger.Warning(err)
			return nil, err
		}
	}
	return traffics, err
}

func (s *InboundService) GetClientTrafficByEmail(email string) (traffic *xray.ClientTraffic, err error) {
	db := database.GetDB()
	var traffics []*xray.ClientTraffic

	err = db.Model(xray.ClientTraffic{}).Where("email = ?", email).Find(&traffics).Error
	if err != nil {
		logger.Warning(err)
		return nil, err
	}
	if len(traffics) > 0 {
		return traffics[0], nil
	}

	return nil, nil
}

func (s *InboundService) GetClientTrafficByID(id string) ([]xray.ClientTraffic, error) {
	db := database.GetDB()
	var traffics []xray.ClientTraffic

	err := db.Model(xray.ClientTraffic{}).Where(`email IN(
		SELECT JSON_EXTRACT(client.value, '$.email') as email
		FROM inbounds,
	  	JSON_EACH(JSON_EXTRACT(inbounds.settings, '$.clients')) AS client
		WHERE
	  	JSON_EXTRACT(client.value, '$.id') in (?)
		)`, id).Find(&traffics).Error

	if err != nil {
		logger.Debug(err)
		return nil, err
	}
	return traffics, err
}

func (s *InboundService) SearchClientTraffic(query string) (traffic *xray.ClientTraffic, err error) {
	db := database.GetDB()
	inbound := &model.Inbound{}
	traffic = &xray.ClientTraffic{}

	err = db.Model(model.Inbound{}).Where("settings like ?", "%\""+query+"\"%").First(inbound).Error
	if err != nil {
		if err == gorm.ErrRecordNotFound {
			logger.Warning(err)
			return nil, err
		}
	}
	traffic.InboundId = inbound.Id

	// get settings clients
	settings := map[string][]model.Client{}
	json.Unmarshal([]byte(inbound.Settings), &settings)
	clients := settings["clients"]
	for _, client := range clients {
		if client.ID == query && client.Email != "" {
			traffic.Email = client.Email
			break
		}
		if client.Password == query && client.Email != "" {
			traffic.Email = client.Email
			break
		}
	}
	if traffic.Email == "" {
		return nil, err
	}
	err = db.Model(xray.ClientTraffic{}).Where("email = ?", traffic.Email).First(traffic).Error
	if err != nil {
		logger.Warning(err)
		return nil, err
	}
	return traffic, err
}

func (s *InboundService) SearchInbounds(query string) ([]*model.Inbound, error) {
	db := database.GetDB()
	var inbounds []*model.Inbound
	err := db.Model(model.Inbound{}).Preload("ClientStats").Where("remark like ?", "%"+query+"%").Find(&inbounds).Error
	if err != nil && err != gorm.ErrRecordNotFound {
		return nil, err
	}
	return inbounds, nil
}

func (s *InboundService) GetInboundTags() (string, error) {
	db := database.GetDB()
	var inboundTags []string
	err := db.Model(model.Inbound{}).Select("tag").Find(&inboundTags).Error
	if err != nil && err != gorm.ErrRecordNotFound {
		return "", err
	}
	tags, _ := json.Marshal(inboundTags)
	return string(tags), nil
}

func (s *InboundService) GetClientReverseTags() (string, error) {
	db := database.GetDB()
	var rawTags []string
	err := db.Raw(`
		SELECT DISTINCT JSON_EXTRACT(client.value, '$.reverse.tag')
		FROM inbounds,
			JSON_EACH(JSON_EXTRACT(inbounds.settings, '$.clients')) AS client
		WHERE inbounds.protocol = 'vless'
		  AND JSON_EXTRACT(client.value, '$.reverse.tag') IS NOT NULL
		  AND JSON_EXTRACT(client.value, '$.reverse.tag') != ''
	`).Scan(&rawTags).Error
	if err != nil && err != gorm.ErrRecordNotFound {
		return "[]", err
	}
	result, _ := json.Marshal(rawTags)
	return string(result), nil
}

// checkInboundForCore builds the inbound with Xray-core's own config code, as
// GetXrayConfig sends it, so that one the core refuses is not saved: it
// would keep all of Xray from starting.
func checkInboundForCore(inbound *model.Inbound) error {
	probe := *inbound
	config, _, err := coreInbound(&probe)
	if err != nil {
		return err
	}
	return xray.CheckInboundForCore(config)
}

// sameCoreInbound reports whether the core gets the same config from both
// inbounds. Files named in it can have new contents under the same paths, which
// the core may not have read yet.
func sameCoreInbound(a, b *model.Inbound) bool {
	if coreMayHaveOlderFiles(b.StreamSettings) {
		return false
	}
	configs := [2]any{}
	for i, inbound := range []*model.Inbound{a, b} {
		probe := *inbound
		config, _, err := coreInbound(&probe)
		if err != nil {
			return false
		}
		// decoded, since the same settings can be stored in another layout
		raw, err := json.Marshal(config)
		if err != nil || json.Unmarshal(raw, &configs[i]) != nil {
			return false
		}
	}
	return reflect.DeepEqual(configs[0], configs[1])
}

// sameCoreClient reports whether the core has the same user from both clients
// and has it at all. settings is the inbound's decoded settings.
func sameCoreClient(settings map[string]interface{}, a, b *model.Client) bool {
	if !a.Enable || !b.Enable || a.Email == "" {
		return false
	}
	old, err1 := json.Marshal(xrayUserPayload(settings, a))
	updated, err2 := json.Marshal(xrayUserPayload(settings, b))
	return err1 == nil && err2 == nil && bytes.Equal(old, updated)
}

// coreMayHaveOlderFiles reports whether the core may still run on older contents
// of the files an inbound names. It reads a certificate again every hour, or as
// often as ocspStapling says, but never with oneTimeLoading, and the script of a
// noise mask only once.
func coreMayHaveOlderFiles(streamSettings string) bool {
	var stream struct {
		Finalmask struct {
			UDP []struct {
				Settings struct {
					Script string `json:"script"`
				} `json:"settings"`
			} `json:"udp"`
		} `json:"finalmask"`
		TLSSettings struct {
			Certificates []struct {
				CertificateFile string `json:"certificateFile"`
				KeyFile         string `json:"keyFile"`
				OneTimeLoading  bool   `json:"oneTimeLoading"`
				OcspStapling    int64  `json:"ocspStapling"`
			} `json:"certificates"`
		} `json:"tlsSettings"`
	}
	json.Unmarshal([]byte(streamSettings), &stream)
	for _, mask := range stream.Finalmask.UDP {
		if mask.Settings.Script != "" {
			return true
		}
	}
	for _, certificate := range stream.TLSSettings.Certificates {
		if certificate.CertificateFile == "" {
			continue
		}
		if certificate.OneTimeLoading {
			return true
		}
		interval := time.Hour
		if certificate.OcspStapling > 0 {
			interval = time.Duration(certificate.OcspStapling) * time.Second
		}
		for _, file := range []string{certificate.CertificateFile, certificate.KeyFile} {
			if info, err := os.Stat(file); err == nil && time.Since(info.ModTime()) < interval {
				return true
			}
		}
	}
	return false
}

// stillEnabled reports whether the traffic job has left an inbound or a client's
// traffic row enabled; what it disables for its quota or expiry is no longer in
// the core. It asks with an update that changes nothing, which waits for a
// running traffic job: SQLite fails a transaction that begins with a read as
// soon as it has to write next to another writer.
func stillEnabled(tx *gorm.DB, table any, query string, value any) (bool, error) {
	result := tx.Model(table).Where(query, value).Where("enable = ?", true).Update("enable", true)
	return result.RowsAffected > 0, result.Error
}

// coreHas asks the running core whether it has what the database says it has. An
// earlier call to it may have failed, and saving again is how that is mended, so
// no answer counts as a no.
func coreHas(ask func(api *xray.XrayAPI) (bool, error)) bool {
	if p == nil {
		return false
	}
	var api xray.XrayAPI
	if err := api.Init(p.GetAPIAddr()); err != nil {
		return false
	}
	defer api.Close()
	has, err := ask(&api)
	if err != nil {
		logger.Debug("Unable to ask the core:", err)
	}
	return err == nil && has
}

// clientOf reads a client as stored in an inbound's settings.
func clientOf(raw map[string]interface{}) *model.Client {
	client := &model.Client{}
	if data, err := json.Marshal(raw); err == nil {
		json.Unmarshal(data, client)
	}
	return client
}
