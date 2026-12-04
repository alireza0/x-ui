package migrations

import (
	"encoding/json"

	"github.com/alireza0/x-ui/database/model"

	"gorm.io/gorm"
)

func removeIndex(s []interface{}, index int) []interface{} {
	return append(s[:index], s[index+1:]...)
}

// rewriteStreamSettings runs upgrade on the stream settings of every stored
// inbound and outbound, in one transaction, and saves those it reports as
// changed. Stream settings that are empty or not a JSON object are left alone.
func rewriteStreamSettings(db *gorm.DB, upgrade func(stream map[string]any) bool) error {
	tx := db.Begin()
	var err error
	defer func() {
		if err == nil {
			tx.Commit()
		} else {
			tx.Rollback()
		}
	}()

	// rewrite returns the upgraded stream settings, or "" when there is
	// nothing to change.
	rewrite := func(raw string) (string, error) {
		stream := map[string]any{}
		if raw == "" || json.Unmarshal([]byte(raw), &stream) != nil || !upgrade(stream) {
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
		stream, err = rewrite(inbound.StreamSettings)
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
		stream, err = rewrite(outbound.StreamSettings)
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
