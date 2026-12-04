package xray

// Up to v1.15.0 the panel wrote XHTTP's session ID placement as
// "sessionPlacement" and "sessionKey", which Xray-core does not read: its keys
// are "sessionIDPlacement" and "sessionIDKey". The session ID always stayed in
// the path, on both ends, so the stray keys are dropped rather than renamed;
// taking them over would move it on the server and cut off every client still
// on an old link.

var legacyXHTTPSessionKeys = []string{"sessionPlacement", "sessionKey"}

// DropLegacyXHTTPSessionKeys removes those keys from a stream settings map,
// in xhttpSettings, its "extra" and the stream of its "downloadSettings", and
// reports whether there were any.
func DropLegacyXHTTPSessionKeys(stream map[string]any) bool {
	xhttp, _ := stream["xhttpSettings"].(map[string]any)
	if xhttp == nil {
		return false
	}
	changed := false
	for _, settings := range []map[string]any{xhttp, mapOf(xhttp["extra"])} {
		if settings == nil {
			continue
		}
		for _, key := range legacyXHTTPSessionKeys {
			if _, ok := settings[key]; ok {
				delete(settings, key)
				changed = true
			}
		}
		if download := mapOf(settings["downloadSettings"]); download != nil && DropLegacyXHTTPSessionKeys(download) {
			changed = true
		}
	}
	return changed
}

func mapOf(value any) map[string]any {
	m, _ := value.(map[string]any)
	return m
}
