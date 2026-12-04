package migrations

import (
	"encoding/json"

	"github.com/alireza0/x-ui/database/model"

	"gorm.io/gorm"
)

// migrateV016VLESSEncryption sets "encryption": "none" on stored VLESS
// outbounds that have none. Up to v1.15.0 the form left the field empty for a
// new outbound, and Xray-core refuses a VLESS outbound without it, which kept
// all of Xray from starting.
func migrateV016VLESSEncryption(db *gorm.DB) error {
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
	err = tx.Model(model.Outbound{}).Where("protocol = ?", "vless").Find(&outbounds).Error
	if err != nil {
		return err
	}
	for _, outbound := range outbounds {
		settings := map[string]any{}
		if json.Unmarshal([]byte(outbound.Settings), &settings) != nil {
			continue
		}
		// only the flat settings the panel writes; a vnext entry carries the
		// encryption of its users
		if _, ok := settings["address"]; !ok {
			continue
		}
		if encryption, _ := settings["encryption"].(string); encryption != "" {
			continue
		}
		settings["encryption"] = "none"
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
