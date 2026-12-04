package migrations

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/alireza0/x-ui/database/model"

	"gorm.io/gorm"
)

// migrateV019DNSRules turns the "nonIPQuery" and "blockTypes" of stored DNS
// outbounds into the "rules" Xray-core builds from them. The outbound form
// saved both up to v1.15.0; the core deprecates them, warns about them on
// every start, and refuses them next to rules.
func migrateV019DNSRules(db *gorm.DB) error {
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
	err = tx.Model(model.Outbound{}).Where("protocol = ?", "dns").Find(&outbounds).Error
	if err != nil {
		return err
	}
	for _, outbound := range outbounds {
		settings := map[string]any{}
		if json.Unmarshal([]byte(outbound.Settings), &settings) != nil || !dnsLegacyToRules(settings) {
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

// dnsLegacyToRules mirrors the core's buildLegacyDNSPolicy.
func dnsLegacyToRules(settings map[string]any) bool {
	nonIPQuery, hasMode := settings["nonIPQuery"]
	blockTypes, hasTypes := settings["blockTypes"]
	if !hasMode && !hasTypes {
		return false
	}
	delete(settings, "nonIPQuery")
	delete(settings, "blockTypes")
	if _, ok := settings["rules"]; ok {
		// the core refuses both together; the rules are what is meant
		return true
	}
	mode, _ := nonIPQuery.(string)
	if mode == "" {
		mode = "reject"
	}
	rules := []any{}
	// "qType" takes a number or text such as "1,28", not a list
	if types, _ := blockTypes.([]any); len(types) > 0 {
		names := make([]string, 0, len(types))
		for _, t := range types {
			names = append(names, fmt.Sprint(t))
		}
		qType := strings.Join(names, ",")
		if mode == "reject" {
			rules = append(rules, map[string]any{"action": "return", "qType": qType, "rCode": 5})
		} else {
			rules = append(rules, map[string]any{"action": "drop", "qType": qType})
		}
	}
	rules = append(rules, map[string]any{"action": "hijack", "qType": "1,28"})
	switch mode {
	case "drop":
		rules = append(rules, map[string]any{"action": "drop"})
	case "skip":
		rules = append(rules, map[string]any{"action": "direct"})
	default:
		rules = append(rules, map[string]any{"action": "return", "rCode": 5})
	}
	settings["rules"] = rules
	return true
}
