package xray

import "encoding/json"

// NormalizeStream fixes what Xray-core refuses or misreads in a stream
// settings map that the forms no longer produce but an import, an old share
// link or the API can still bring in: the order of the UDP masks, an XHTTP
// uplinkDataPlacement the core refuses and what v26.12.22 began to refuse. It
// reports whether anything changed.
func NormalizeStream(stream map[string]any) bool {
	sorted := SortUDPMasks(stream)
	fixed := FixUplinkDataPlacement(stream)
	replaced := FixRefusedStreamValues(stream)
	return sorted || fixed || replaced
}

// NormalizeStreamJSON is NormalizeStream on stream settings JSON. It returns
// the input unchanged when there is nothing to fix or it does not parse.
func NormalizeStreamJSON(raw string) string {
	stream := map[string]any{}
	if raw == "" || json.Unmarshal([]byte(raw), &stream) != nil || !NormalizeStream(stream) {
		return raw
	}
	modified, err := json.MarshalIndent(stream, "", "  ")
	if err != nil {
		return raw
	}
	return string(modified)
}
