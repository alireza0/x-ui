package xray

import (
	"reflect"
	"testing"
)

func TestNormalizeStreamJSON(t *testing.T) {
	const clean = `{"network":"kcp","finalmask":{"udp":[{"type":"salamander"},{"type":"xdns"}]}}`
	if got := NormalizeStreamJSON(clean); got != clean {
		t.Fatalf("a clean stream was rewritten: %s", got)
	}
	got := streamFrom(t, NormalizeStreamJSON(`{"network":"xhttp","xhttpSettings":{"mode":"auto","extra":{"uplinkDataPlacement":"query"}},
		"finalmask":{"udp":[{"type":"xdns"},{"type":"salamander"}]}}`))
	want := streamFrom(t, `{"network":"xhttp","xhttpSettings":{"mode":"auto","extra":{}},
		"finalmask":{"udp":[{"type":"salamander"},{"type":"xdns"}]}}`)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	refused := `{"network":"xhttp","finalmask":{"quicParams":{"congestion":"Brutal"}}}`
	fixed := streamFrom(t, refused)
	if !FixRefusedStreamValues(fixed) || !reflect.DeepEqual(streamFrom(t, NormalizeStreamJSON(refused)), fixed) {
		t.Fatalf("a refused value was kept: %s", NormalizeStreamJSON(refused))
	}
	if NormalizeStreamJSON("not json") != "not json" {
		t.Fatal("unparsable stream settings were changed")
	}
}
