package migrations

import (
	"github.com/alireza0/x-ui/database/model"
	"github.com/alireza0/x-ui/xray"

	"gorm.io/gorm"
)

// migrateV021OutboundCore rewrites what Xray-core v26.12.22 no longer reads.
// It refuses, and with that keeps all of Xray from starting: the nested
// "vnext" and "servers" of an outbound, the "brutal" congestion outside
// Hysteria, an XHTTP "scMaxEachPostBytes" range starting at 0, an XMC password
// of more than 113 bytes and an xDNS name that is empty or has a part of more
// than 63 bytes. It ignores
// an outbound's "mux", which becomes "multiplex" in the settings of VLESS and
// VMess, and it deprecates freedom's "finalRules" and "proxyProtocol". Up to
// v1.16.0 the panel's form saved "mux" and "finalRules"; "proxyProtocol" could
// come only through the API.
func migrateV021OutboundCore(db *gorm.DB) error {
	fixStream := func(stream map[string]any) bool {
		fixed := xray.FixRefusedStreamValues(stream)
		fixed = xray.FixXDNSNames(stream) || fixed
		return xray.ShortenXMCPasswords(stream) || fixed
	}
	if err := rewriteStreamSettings(db, fixStream); err != nil {
		return err
	}
	return db.Transaction(func(tx *gorm.DB) error {
		var outbounds []*model.Outbound
		if err := tx.Model(model.Outbound{}).Find(&outbounds).Error; err != nil {
			return err
		}
		for _, outbound := range outbounds {
			settings, stream, mux := xray.UpgradeOutboundJSON(outbound.Protocol, outbound.Settings, outbound.StreamSettings, outbound.Mux)
			if settings == outbound.Settings && stream == outbound.StreamSettings && mux == outbound.Mux {
				continue
			}
			err := tx.Model(model.Outbound{}).Where("id = ?", outbound.Id).Updates(map[string]any{
				"settings": settings, "stream_settings": stream, "mux": mux,
			}).Error
			if err != nil {
				return err
			}
		}
		return nil
	})
}
