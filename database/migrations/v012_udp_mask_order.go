package migrations

import (
	"encoding/json"

	"github.com/alireza0/x-ui/database/model"
	"github.com/alireza0/x-ui/xray"

	"gorm.io/gorm"
)

// migrateV012UDPMaskOrder reorders the stored UDP finalmasks of inbounds and
// outbounds. Up to v1.15.0 the panel saved masks that open their own sockets
// (udphop, xicmp) first and Realm second, but Xray-core reverses the list and
// only accepts such a mask last, so any of them next to another UDP mask kept
// Xray from starting (xicmp) or every dial from working (udphop).
func migrateV012UDPMaskOrder(db *gorm.DB) error {
	tx := db.Begin()
	var err error
	defer func() {
		if err == nil {
			tx.Commit()
		} else {
			tx.Rollback()
		}
	}()

	// reorder returns the rewritten stream settings, or "" when there is
	// nothing to change.
	reorder := func(raw string) (string, error) {
		stream := map[string]any{}
		if raw == "" || json.Unmarshal([]byte(raw), &stream) != nil || !xray.SortUDPMasks(stream) {
			return "", nil
		}
		modified, err := json.MarshalIndent(stream, "", "  ")
		return string(modified), err
	}

	var inbounds []*model.Inbound
	err = tx.Model(model.Inbound{}).Find(&inbounds).Error
	if err != nil {
		return err
	}
	for _, inbound := range inbounds {
		var stream string
		stream, err = reorder(inbound.StreamSettings)
		if err != nil {
			return err
		}
		if stream == "" {
			continue
		}
		err = tx.Model(model.Inbound{}).Where("id = ?", inbound.Id).Update("stream_settings", stream).Error
		if err != nil {
			return err
		}
	}

	var outbounds []*model.Outbound
	err = tx.Model(model.Outbound{}).Find(&outbounds).Error
	if err != nil {
		return err
	}
	for _, outbound := range outbounds {
		var stream string
		stream, err = reorder(outbound.StreamSettings)
		if err != nil {
			return err
		}
		if stream == "" {
			continue
		}
		err = tx.Model(model.Outbound{}).Where("id = ?", outbound.Id).Update("stream_settings", stream).Error
		if err != nil {
			return err
		}
	}

	return nil
}
