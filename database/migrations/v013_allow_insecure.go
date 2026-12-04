package migrations

import (
	"encoding/json"

	"github.com/alireza0/x-ui/database/model"
	"github.com/alireza0/x-ui/xray"

	"gorm.io/gorm"
)

// migrateV013AllowInsecure removes TLS "allowInsecure" from stored outbounds.
// The outbound form offered it up to v1.15.0, but Xray-core refuses it, so
// one such outbound kept all of Xray from starting. Inbounds keep it under
// tlsSettings.settings, which only feeds share links and never reaches the
// core.
func migrateV013AllowInsecure(db *gorm.DB) error {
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
	err = tx.Model(model.Outbound{}).Find(&outbounds).Error
	if err != nil {
		return err
	}
	for _, outbound := range outbounds {
		stream := map[string]any{}
		if outbound.StreamSettings == "" || json.Unmarshal([]byte(outbound.StreamSettings), &stream) != nil || !xray.DropAllowInsecure(stream) {
			continue
		}
		var modified []byte
		modified, err = json.MarshalIndent(stream, "", "  ")
		if err != nil {
			return err
		}
		err = tx.Model(model.Outbound{}).Where("id = ?", outbound.Id).Update("stream_settings", string(modified)).Error
		if err != nil {
			return err
		}
	}

	return nil
}
