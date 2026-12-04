package xray

import "testing"

func TestCheckOutboundTLS(t *testing.T) {
	for _, stream := range []string{
		`{"security":"tls","tlsSettings":{"allowInsecure":true}}`,
		`{"security":"tls","tlsSettings":{"allowInsecure":"1"}}`,
	} {
		if CheckOutboundTLS(stream) == nil {
			t.Fatalf("%s was accepted", stream)
		}
	}
	for _, stream := range []string{
		``,
		`{"security":"tls","tlsSettings":{"allowInsecure":false,"pinnedPeerCertSha256":"ab"}}`,
		`{"network":"tcp"}`,
	} {
		if err := CheckOutboundTLS(stream); err != nil {
			t.Fatalf("%s: %v", stream, err)
		}
	}
}

func TestDropAllowInsecure(t *testing.T) {
	stream := streamFrom(t, `{"tlsSettings":{"serverName":"a","allowInsecure":true}}`)
	if !DropAllowInsecure(stream) {
		t.Fatal("reported no change")
	}
	if _, ok := stream["tlsSettings"].(map[string]any)["allowInsecure"]; ok {
		t.Fatalf("left behind: %v", stream)
	}
	if DropAllowInsecure(streamFrom(t, `{"network":"tcp"}`)) {
		t.Fatal("reported a change without tlsSettings")
	}
}
