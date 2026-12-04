package migrations

import (
	"github.com/alireza0/x-ui/xray"

	"gorm.io/gorm"
)

// migrateV015XHTTPUplink removes an XHTTP "uplinkDataPlacement" the core
// refuses: "query", which the inbound form offered up to v1.15.0, and a header
// or cookie placement left over from packet-up mode. Either kept all of Xray
// from starting.
func migrateV015XHTTPUplink(db *gorm.DB) error {
	return rewriteStreamSettings(db, xray.FixUplinkDataPlacement)
}
