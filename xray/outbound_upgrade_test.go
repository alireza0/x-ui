package xray

import (
	"encoding/json"
	"reflect"
	"testing"
)

func sameJSON(t *testing.T, got, want string) bool {
	t.Helper()
	if got == "" || want == "" {
		return got == want
	}
	var g, w any
	if err := json.Unmarshal([]byte(got), &g); err != nil {
		t.Fatalf("not JSON: %q", got)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("bad fixture: %q", want)
	}
	return reflect.DeepEqual(g, w)
}

func TestUpgradeOutboundJSON(t *testing.T) {
	const mux = `{"enabled":true,"concurrency":8,"xudpConcurrency":16,"xudpProxyUDP443":"reject"}`
	flat := `{"address":"127.0.0.1","port":443,"id":"` + testUUID + `","encryption":"none"`
	tests := []struct {
		name, protocol, settings, stream, mux string
		wantSettings, wantStream              string
	}{
		{"vnext", "vless", `{"vnext":[{"address":"127.0.0.1","port":443,"users":[{"id":"` + testUUID + `","encryption":"none"}]},{"address":"b"}]}`, ``, ``, flat + `}`, ``},
		{"vnext next to a flat address", "vless", flat + `,"vnext":[{"address":"b","port":1,"users":[{"id":"x"}]}]}`, ``, ``, flat + `}`, ``},
		{"servers as null", "trojan", `{"address":"127.0.0.1","port":443,"password":"p","servers":null}`, ``, ``, `{"address":"127.0.0.1","port":443,"password":"p"}`, ``},
		{"socks servers with a user", "socks", `{"servers":[{"address":"127.0.0.1","port":1080,"users":[{"user":"u","pass":"w"}]}]}`, ``, ``,
			`{"address":"127.0.0.1","port":1080,"user":"u","pass":"w"}`, ``},
		{"mux", "vless", flat + `}`, `{"network":"tcp"}`, mux,
			flat + `,"multiplex":{"maxInnerConns":8,"xudpMaxInnerConns":16,"xudpProxyUDP443":"reject"}}`, `{"network":"tcp"}`},
		{"mux with the default concurrency", "vless", flat + `}`, ``, `{"enabled":true}`, flat + `,"multiplex":{"maxInnerConns":8}}`, ``},
		{"mux for UDP only", "vless", flat + `}`, ``, `{"enabled":true,"concurrency":-1,"xudpConcurrency":16}`, flat + `,"multiplex":{"xudpMaxInnerConns":16}}`, ``},
		{"mux with nothing on", "vless", flat + `}`, ``, `{"enabled":true,"concurrency":-1,"xudpConcurrency":-1}`, flat + `}`, ``},
		{"mux off", "vless", flat + `}`, ``, `{"enabled":false,"concurrency":8}`, flat + `}`, ``},
		{"mux next to multiplex", "vless", flat + `,"multiplex":{"maxInnerConns":4}}`, ``, mux, flat + `,"multiplex":{"maxInnerConns":4}}`, ``},
		{"mux on a protocol without multiplex", "trojan", `{"address":"127.0.0.1","port":443,"password":"p"}`, ``, mux, `{"address":"127.0.0.1","port":443,"password":"p"}`, ``},
		{"finalRules", "freedom", `{"finalRules":[{"action":"allow","port":"53"}]}`, ``, ``, `{"firewall":[{"action":"allow","port":"53"}]}`, ``},
		{"finalRules next to firewall", "freedom", `{"finalRules":[{"action":"allow"}],"firewall":[{"action":"block"}]}`, ``, ``, `{"firewall":[{"action":"block"}]}`, ``},
		{"proxyProtocol", "freedom", `{"proxyProtocol":2}`, ``, ``, `{}`, `{"finalmask":{"tcp":[{"type":"proxy-protocol","settings":{"version":2}}]}}`},
		{"proxyProtocol behind a fragment", "freedom", `{"proxyProtocol":1}`, `{"finalmask":{"tcp":[{"type":"fragment","settings":{"packets":"tlshello","length":"1-2","delay":"1"}}]}}`, ``, `{}`,
			`{"finalmask":{"tcp":[{"type":"fragment","settings":{"packets":"tlshello","length":"1-2","delay":"1"}},{"type":"proxy-protocol","settings":{"version":1}}]}}`},
		{"proxyProtocol off", "freedom", `{"proxyProtocol":0}`, ``, ``, `{}`, ``},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			settings, stream, left := UpgradeOutboundJSON(test.protocol, test.settings, test.stream, test.mux)
			if !sameJSON(t, settings, test.wantSettings) {
				t.Errorf("settings = %s", settings)
			}
			if !sameJSON(t, stream, test.wantStream) {
				t.Errorf("stream = %s", stream)
			}
			if left != "" {
				t.Errorf("mux = %s", left)
			}
			outbound := &OutboundConfig{Protocol: test.protocol, Tag: "out", Settings: []byte(settings), StreamSettings: []byte(stream)}
			if err := CheckOutboundForCore(outbound); err != nil {
				t.Errorf("the core refuses the result: %v", err)
			}
			again, streamAgain, _ := UpgradeOutboundJSON(test.protocol, settings, stream, "")
			if again != settings || streamAgain != stream {
				t.Error("a second run changed it again")
			}
		})
	}
}

func TestUpgradeOutboundJSONKeepsWhatItCannotRead(t *testing.T) {
	settings, stream, mux := UpgradeOutboundJSON("vless", `{"vnext":`, `{}`, `{"enabled":true}`)
	if settings != `{"vnext":` || stream != `{}` || mux != `{"enabled":true}` {
		t.Fatalf("got %q %q %q", settings, stream, mux)
	}
}

func TestFixRefusedStreamValues(t *testing.T) {
	for _, test := range []struct{ name, stream, want string }{
		{"XHTTP brutal", `{"network":"xhttp","finalmask":{"quicParams":{"congestion":"brutal","brutalUp":"10 mbps"}}}`,
			`{"network":"xhttp","finalmask":{"quicParams":{"congestion":"bbr","brutalUp":"10 mbps"}}}`},
		{"Hysteria brutal stays", `{"network":"hysteria","finalmask":{"quicParams":{"congestion":"brutal"}}}`, ``},
		{"XHTTP force-brutal stays", `{"network":"xhttp","finalmask":{"quicParams":{"congestion":"force-brutal","brutalUp":"10 mbps"}}}`, ``},
		{"xDNS resolver", `{"network":"kcp","finalmask":{"udp":[{"type":"xdns","settings":{"resolvers":[{"addrs":["https://dns.example"],"quicConfig":{"congestion":"brutal"}}]}}]}}`,
			`{"network":"kcp","finalmask":{"udp":[{"type":"xdns","settings":{"resolvers":[{"addrs":["https://dns.example"],"quicConfig":{"congestion":"bbr"}}]}}]}}`},
		{"download stream", `{"network":"xhttp","xhttpSettings":{"extra":{"downloadSettings":{"network":"xhttp","xhttpSettings":{"scMaxEachPostBytes":"0-5"},"finalmask":{"quicParams":{"congestion":"brutal"}}}}}}`,
			`{"network":"xhttp","xhttpSettings":{"extra":{"downloadSettings":{"network":"xhttp","xhttpSettings":{"scMaxEachPostBytes":"1-5"},"finalmask":{"quicParams":{"congestion":"bbr"}}}}}}`},
		{"post range from 0", `{"network":"xhttp","xhttpSettings":{"scMaxEachPostBytes":"0-1000000"}}`, `{"network":"xhttp","xhttpSettings":{"scMaxEachPostBytes":"1-1000000"}}`},
		{"post range reversed", `{"network":"xhttp","xhttpSettings":{"scMaxEachPostBytes":"100-0"}}`, `{"network":"xhttp","xhttpSettings":{"scMaxEachPostBytes":"1-100"}}`},
		{"negative post size", `{"network":"xhttp","xhttpSettings":{"scMaxEachPostBytes":-1}}`, `{"network":"xhttp","xhttpSettings":{}}`},
		{"post size 0 stays", `{"network":"xhttp","xhttpSettings":{"scMaxEachPostBytes":0}}`, ``},
		{"post size as usual", `{"network":"xhttp","xhttpSettings":{"scMaxEachPostBytes":"1000000"}}`, ``},
		{"other transport", `{"network":"tcp"}`, ``},
	} {
		stream := streamFrom(t, test.stream)
		changed := FixRefusedStreamValues(stream)
		want := test.want
		if want == "" {
			want = test.stream
		}
		if changed != (test.want != "") || !reflect.DeepEqual(stream, streamFrom(t, want)) {
			t.Errorf("%s: changed = %v, got %v", test.name, changed, stream)
		}
	}
}
