package xray

import (
	"encoding/json"

	"github.com/alireza0/x-ui/util/common"
)

// Xray-core refuses "allowInsecure" in tlsSettings: any client config with it
// set keeps all of Xray from starting. A self-signed server is checked with
// "pinnedPeerCertSha256" or "verifyPeerCertByName" instead.

// CheckOutboundTLS rejects an outbound stream the core would refuse for its
// TLS settings.
func CheckOutboundTLS(stream string) error {
	var parsed struct {
		TLSSettings map[string]any `json:"tlsSettings"`
	}
	if stream == "" || json.Unmarshal([]byte(stream), &parsed) != nil {
		return nil
	}
	// the core reads only a bool, and refuses true; a string such as the
	// "1" share links use does not even load
	if value, ok := parsed.TLSSettings["allowInsecure"]; ok && value != false && value != nil {
		return common.NewError(`Xray-core removed TLS "allowInsecure", use "pinnedPeerCertSha256" or "verifyPeerCertByName"`)
	}
	return nil
}

// DropAllowInsecure removes "allowInsecure" from the tlsSettings of a stream
// settings map, and reports whether it was there.
func DropAllowInsecure(stream map[string]any) bool {
	tlsSettings, _ := stream["tlsSettings"].(map[string]any)
	if _, ok := tlsSettings["allowInsecure"]; !ok {
		return false
	}
	delete(tlsSettings, "allowInsecure")
	return true
}
