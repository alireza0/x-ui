package migrations

import (
	"encoding/json"

	"github.com/alireza0/x-ui/database/model"

	"gorm.io/gorm"
)

// migrateV020Freedom moves what Xray-core reads from a freedom outbound's
// own settings only as deprecated stand-ins, warning about them on every
// start, to where it reads them now: "domainStrategy" (or an outbound
// "targetStrategy", which freedom does not take) to the socket options,
// "fragment" and "noises" to finalmask, and a final rule's "blockDelay" to
// "delay". The outbound form saved all of them up to v1.15.0.
func migrateV020Freedom(db *gorm.DB) error {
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
	err = tx.Model(model.Outbound{}).Where("protocol = ?", "freedom").Find(&outbounds).Error
	if err != nil {
		return err
	}
	for _, outbound := range outbounds {
		settings := map[string]any{}
		if json.Unmarshal([]byte(outbound.Settings), &settings) != nil {
			continue
		}
		stream := map[string]any{}
		if outbound.StreamSettings != "" && json.Unmarshal([]byte(outbound.StreamSettings), &stream) != nil {
			continue
		}
		targetStrategy := outbound.TargetStrategy
		if !upgradeFreedom(settings, stream, &targetStrategy) {
			continue
		}
		var settingsRaw, streamRaw []byte
		if settingsRaw, err = json.MarshalIndent(settings, "", "  "); err != nil {
			return err
		}
		streamText := ""
		if len(stream) > 0 {
			if streamRaw, err = json.MarshalIndent(stream, "", "  "); err != nil {
				return err
			}
			streamText = string(streamRaw)
		}
		err = tx.Model(model.Outbound{}).Where("id = ?", outbound.Id).Updates(map[string]any{
			"settings": string(settingsRaw), "stream_settings": streamText, "target_strategy": targetStrategy,
		}).Error
		if err != nil {
			return err
		}
	}
	return nil
}

func upgradeFreedom(settings, stream map[string]any, targetStrategy *string) bool {
	changed := false
	// the core takes an outbound targetStrategy first, then freedom's own
	strategy := ""
	if *targetStrategy != "" && *targetStrategy != "AsIs" {
		strategy = *targetStrategy
	} else if s, _ := settings["domainStrategy"].(string); s != "" && s != "AsIs" {
		strategy = s
	}
	if _, ok := settings["domainStrategy"]; ok || *targetStrategy != "" {
		delete(settings, "domainStrategy")
		*targetStrategy = ""
		changed = true
	}
	if strategy != "" {
		sockopt, _ := stream["sockopt"].(map[string]any)
		if sockopt == nil {
			sockopt = map[string]any{}
			stream["sockopt"] = sockopt
		}
		if s, _ := sockopt["domainStrategy"].(string); s == "" {
			sockopt["domainStrategy"] = strategy
		}
	}

	finalmask, _ := stream["finalmask"].(map[string]any)
	addMask := func(kind string, mask map[string]any) {
		if finalmask == nil {
			finalmask = map[string]any{}
			stream["finalmask"] = finalmask
		}
		list, _ := finalmask[kind].([]any)
		finalmask[kind] = append(list, mask)
	}
	if fragment, ok := settings["fragment"].(map[string]any); ok {
		if len(fragment) > 0 {
			mask := map[string]any{"packets": "tlshello"}
			if p, _ := fragment["packets"].(string); p != "" {
				mask["packets"] = p
			}
			for from, to := range map[string]string{"length": "length", "interval": "delay", "maxSplit": "maxSplit"} {
				if v, ok := fragment[from]; ok && v != "" && v != nil {
					mask[to] = v
				}
			}
			addMask("tcp", map[string]any{"type": "fragment", "settings": mask})
		}
		delete(settings, "fragment")
		changed = true
	}
	if noises, ok := settings["noises"].([]any); ok {
		items := []any{}
		keep := false
		for _, n := range noises {
			noise, _ := n.(map[string]any)
			if applyTo, _ := noise["applyTo"].(string); applyTo != "" {
				// a noise for one IP family has no finalmask counterpart
				keep = true
				break
			}
			item := map[string]any{}
			if d, ok := noise["delay"]; ok {
				item["delay"] = d
			}
			if noise["type"] == "rand" {
				item["rand"] = noise["packet"]
			} else {
				item["type"] = noise["type"]
				item["packet"] = noise["packet"]
			}
			items = append(items, item)
		}
		if !keep {
			if len(items) > 0 {
				addMask("udp", map[string]any{"type": "noise", "settings": map[string]any{"noise": items}})
			}
			delete(settings, "noises")
			changed = true
		}
	}
	if rules, ok := settings["finalRules"].([]any); ok {
		for _, r := range rules {
			rule, _ := r.(map[string]any)
			if d, ok := rule["blockDelay"]; ok {
				if _, has := rule["delay"]; !has {
					rule["delay"] = d
				}
				delete(rule, "blockDelay")
				changed = true
			}
		}
	}
	return changed
}
