package migrations

import (
	"github.com/alireza0/x-ui/xray"

	"gorm.io/gorm"
)

// migrateV012UDPMaskOrder reorders the stored UDP finalmasks of inbounds and
// outbounds. Up to v1.15.0 the panel saved masks that open their own sockets
// (udphop, xicmp) first and Realm second, but Xray-core reverses the list and
// only accepts such a mask last, so any of them next to another UDP mask kept
// Xray from starting (xicmp) or every dial from working (udphop).
func migrateV012UDPMaskOrder(db *gorm.DB) error {
	return rewriteStreamSettings(db, xray.SortUDPMasks)
}
