package xray

import "testing"

const xdriveStream = `{"network":"xdrive","xdriveSettings":{"service":"local"}}`

func TestCheckXDriveInbound(t *testing.T) {
	for _, tc := range []struct {
		name, protocol, settings, stream string
		ok                               bool
	}{
		{"not xdrive", "vmess", `{}`, `{"network":"tcp"}`, true},
		{"vless with decryption", "vless", `{"decryption":"mlkem768x25519plus.native.0rtt.abc","clients":[{"email":"a"}]}`, xdriveStream, true},
		{"not vless", "trojan", `{}`, xdriveStream, false},
		{"no decryption", "vless", `{"decryption":"none","clients":[{"email":"a"}]}`, xdriveStream, false},
		{"client flow", "vless", `{"decryption":"x","clients":[{"email":"a","flow":"xtls-rprx-vision"}]}`, xdriveStream, false},
	} {
		err := CheckXDriveInbound(tc.protocol, tc.settings, tc.stream)
		if (err == nil) != tc.ok {
			t.Errorf("%s: err = %v", tc.name, err)
		}
	}
}

func TestCheckXDriveOutbound(t *testing.T) {
	for _, tc := range []struct {
		name, protocol, settings string
		ok                       bool
	}{
		{"without multiplex", "vless", `{"address":"a","port":1,"id":"u","encryption":"mlkem"}`, true},
		{"with multiplex", "vless", `{"id":"u","encryption":"mlkem","multiplex":{"maxInnerConns":8,"xudpProxyUDP443":"allow"}}`, true},
		{"skip udp 443 on a reverse proxy", "vless", `{"id":"u","encryption":"mlkem","reverse":{"tag":"r"},"multiplex":{"xudpProxyUDP443":"skip"}}`, true},
		{"not vless", "vmess", `{}`, false},
		{"no encryption", "vless", `{"id":"u","encryption":"none"}`, false},
		{"flow", "vless", `{"id":"u","encryption":"mlkem","flow":"xtls-rprx-vision"}`, false},
		{"testpre", "vless", `{"id":"u","encryption":"mlkem","testpre":2}`, false},
		{"skip udp 443", "vless", `{"id":"u","encryption":"mlkem","multiplex":{"maxInnerConns":8,"xudpProxyUDP443":"skip"}}`, false},
	} {
		err := CheckXDriveOutbound(tc.protocol, tc.settings, xdriveStream)
		if (err == nil) != tc.ok {
			t.Errorf("%s: err = %v", tc.name, err)
		}
	}
}

func TestXDriveMuxValid(t *testing.T) {
	for mux, want := range map[string]bool{
		`{"enabled":true,"concurrency":8,"xudpConcurrency":16,"xudpProxyUDP443":"reject"}`: true,
		`{"enabled":false}`:                 false,
		``:                                  false,
		`{"enabled":true,"concurrency":-1}`: false,
		`{"enabled":true,"xudpProxyUDP443":"skip"}`: false,
	} {
		if got := XDriveMuxValid(mux); got != want {
			t.Errorf("XDriveMuxValid(%s) = %v", mux, got)
		}
	}
}

func TestUpgradeXDriveService(t *testing.T) {
	stream := streamFrom(t, `{"network":"xdrive","xdriveSettings":{"service":"Google Drive","remoteFolder":"x"}}`)
	if !UpgradeXDriveService(stream) {
		t.Fatal("reported no change")
	}
	if stream["xdriveSettings"].(map[string]any)["service"] != "google-drive" {
		t.Fatalf("service not renamed: %v", stream)
	}
	if UpgradeXDriveService(stream) || UpgradeXDriveService(streamFrom(t, `{"network":"tcp"}`)) {
		t.Fatal("rewrote a stream that needs nothing")
	}
}
