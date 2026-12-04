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

// FixUplinkDataPlacement removes an XHTTP "uplinkDataPlacement" Xray-core
// refuses, which keeps all of Xray from starting: anything but auto, body,
// header and cookie, such as the "query" the inbound form offered up to
// v1.15.0, and "header" or "cookie" outside packet-up mode.
// The core then uses its default, "auto". It reports whether anything changed.
func FixUplinkDataPlacement(stream map[string]any) bool {
	xhttp, _ := stream["xhttpSettings"].(map[string]any)
	if xhttp == nil {
		return false
	}
	extra := mapOf(xhttp["extra"])
	// the core overwrites a "mode" in "extra" with the outer one
	mode, _ := xhttp["mode"].(string)
	changed := false
	for _, settings := range []map[string]any{xhttp, extra} {
		if settings == nil {
			continue
		}
		placement, ok := settings["uplinkDataPlacement"]
		if !ok {
			continue
		}
		switch placement {
		case "", "auto", "body":
			continue
		case "header", "cookie":
			if mode == "packet-up" {
				continue
			}
		}
		delete(settings, "uplinkDataPlacement")
		changed = true
	}
	return changed
}
