package migrations

import (
	"encoding/json"

	"github.com/alireza0/x-ui/database/model"

	"gorm.io/gorm"
)

// migrateV017FlatOutbounds rewrites stored Trojan, Shadowsocks, SOCKS and HTTP
// outbounds from the "servers" form to the flat one. Xray-core v26.10.21 reads
// both, but newer cores drop "servers" and would then find no address. Only
// the first server and its first user were ever used.
func migrateV017FlatOutbounds(db *gorm.DB) error {
	tx := db.Begin()
	var err error
	defer func() {
		if err == nil {
			tx.Commit()
		} else {
			tx.Rollback()
		}
	}()

	var outbounds []*model.Outbound
	err = tx.Model(model.Outbound{}).Where("protocol IN ?", []string{"trojan", "shadowsocks", "socks", "http"}).Find(&outbounds).Error
	if err != nil {
		return err
	}
	for _, outbound := range outbounds {
		settings := map[string]any{}
		if json.Unmarshal([]byte(outbound.Settings), &settings) != nil || !flattenOutboundServers(settings) {
			continue
		}
		var modified []byte
		modified, err = json.MarshalIndent(settings, "", "  ")
		if err != nil {
			return err
		}
		err = tx.Model(model.Outbound{}).Where("id = ?", outbound.Id).Update("settings", string(modified)).Error
		if err != nil {
			return err
		}
	}

	return nil
}

// flattenOutboundServers moves the first server of "servers", and the first
// of its users, to the top level of the settings, and reports whether it did.
func flattenOutboundServers(settings map[string]any) bool {
	servers, ok := settings["servers"].([]any)
	if !ok {
		return false
	}
	delete(settings, "servers")
	if len(servers) == 0 {
		return true
	}
	server, _ := servers[0].(map[string]any)
	users, _ := server["users"].([]any)
	if len(users) > 0 {
		if user, ok := users[0].(map[string]any); ok {
			for key, value := range user {
				settings[key] = value
			}
		}
	}
	for key, value := range server {
		if key != "users" {
			settings[key] = value
		}
	}
	return true
}
