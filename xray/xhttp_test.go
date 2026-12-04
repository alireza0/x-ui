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
