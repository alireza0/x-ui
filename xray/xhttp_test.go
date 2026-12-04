package xray

import (
	"reflect"
	"testing"
)

func TestDropLegacyXHTTPSessionKeys(t *testing.T) {
	stream := streamFrom(t, `{"network":"xhttp","xhttpSettings":{"path":"/x","sessionPlacement":"query",
		"extra":{"sessionPlacement":"header","sessionKey":"X-S","seqPlacement":"query",
			"downloadSettings":{"network":"xhttp","xhttpSettings":{"extra":{"sessionKey":"k","noGRPCHeader":true}}}}}}`)
	if !DropLegacyXHTTPSessionKeys(stream) {
		t.Fatal("reported no change")
	}
	want := streamFrom(t, `{"network":"xhttp","xhttpSettings":{"path":"/x",
		"extra":{"seqPlacement":"query",
			"downloadSettings":{"network":"xhttp","xhttpSettings":{"extra":{"noGRPCHeader":true}}}}}}`)
	if !reflect.DeepEqual(stream, want) {
		t.Fatalf("got %v, want %v", stream, want)
	}
	if DropLegacyXHTTPSessionKeys(stream) {
		t.Fatal("reported a change on clean settings")
	}
	if DropLegacyXHTTPSessionKeys(streamFrom(t, `{"network":"tcp"}`)) {
		t.Fatal("reported a change without xhttpSettings")
	}
}

func TestFixUplinkDataPlacement(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{`{"xhttpSettings":{"mode":"packet-up","extra":{"uplinkDataPlacement":"query","uplinkDataKey":"d"}}}`,
			`{"xhttpSettings":{"mode":"packet-up","extra":{"uplinkDataKey":"d"}}}`},
		{`{"xhttpSettings":{"mode":"auto","extra":{"uplinkDataPlacement":"header"}}}`,
			`{"xhttpSettings":{"mode":"auto","extra":{}}}`},
		{`{"xhttpSettings":{"mode":"auto","extra":{"mode":"packet-up","uplinkDataPlacement":"cookie"}}}`,
			`{"xhttpSettings":{"mode":"auto","extra":{"mode":"packet-up"}}}`},
		{`{"xhttpSettings":{"mode":"packet-up","extra":{"mode":"auto","uplinkDataPlacement":"header"}}}`, ""},
		{`{"xhttpSettings":{"extra":{"uplinkDataPlacement":"form"}}}`, `{"xhttpSettings":{"extra":{}}}`},
		{`{"xhttpSettings":{"mode":"packet-up","extra":{"uplinkDataPlacement":"header"}}}`, ""},
		{`{"xhttpSettings":{"mode":"stream-one","extra":{"uplinkDataPlacement":"body"}}}`, ""},
		{`{"network":"tcp"}`, ""},
	} {
		stream := streamFrom(t, c.in)
		changed := FixUplinkDataPlacement(stream)
		if c.want == "" {
			if changed {
				t.Errorf("%s: changed a placement the core accepts: %v", c.in, stream)
			}
			continue
		}
		if !changed || !reflect.DeepEqual(stream, streamFrom(t, c.want)) {
			t.Errorf("%s: got %v (changed %v), want %s", c.in, stream, changed, c.want)
		}
	}
}
