package migrations

import (
	"github.com/alireza0/x-ui/xray"

	"gorm.io/gorm"
)

// migrateV014XHTTPSession drops the XHTTP "sessionPlacement" and "sessionKey"
// the forms wrote up to v1.15.0. Xray-core reads "sessionIDPlacement" and
// "sessionIDKey", so the session ID always stayed in the path; renaming the
// keys would move it on the server and cut off clients still on old links.
func migrateV014XHTTPSession(db *gorm.DB) error {
	return rewriteStreamSettings(db, xray.DropLegacyXHTTPSessionKeys)
}
