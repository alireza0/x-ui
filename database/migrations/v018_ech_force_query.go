package migrations

import "gorm.io/gorm"

// migrateV018ECHForceQuery removes "echForceQuery" from the stored TLS
// settings of inbounds and outbounds. Xray-core has dropped it, and the
// inbound form, which saved it as "none" on every TLS inbound from v1.8.11
// on, no longer offers it.
func migrateV018ECHForceQuery(db *gorm.DB) error {
	return rewriteStreamSettings(db, dropECHForceQuery)
}

func dropECHForceQuery(stream map[string]any) bool {
	tlsSettings, _ := stream["tlsSettings"].(map[string]any)
	if _, ok := tlsSettings["echForceQuery"]; !ok {
		return false
	}
	delete(tlsSettings, "echForceQuery")
	return true
}
