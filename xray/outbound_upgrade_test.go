package xray

import (
	"encoding/json"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"github.com/xtls/xray-core/transport/internet/finalmask/xdns"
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
		{"mux with the default concurrency", "vless", flat + `}`, ``, `{"enabled":true}`, flat + `,"multiplex":{"maxInnerConns":128}}`, ``},
		{"mux for UDP only", "vless", flat + `}`, ``, `{"enabled":true,"concurrency":-1,"xudpConcurrency":16}`, flat + `,"multiplex":{"xudpMaxInnerConns":16}}`, ``},
		{"mux with nothing on", "vless", flat + `}`, ``, `{"enabled":true,"concurrency":-1,"xudpConcurrency":-1}`, flat + `}`, ``},
		{"mux off", "vless", flat + `}`, ``, `{"enabled":false,"concurrency":8}`, flat + `}`, ``},
		{"mux next to multiplex", "vless", flat + `,"multiplex":{"maxInnerConns":4}}`, ``, mux, flat + `,"multiplex":{"maxInnerConns":4}}`, ``},
		{"mux on a protocol without multiplex", "trojan", `{"address":"127.0.0.1","port":443,"password":"p"}`, ``, mux, `{"address":"127.0.0.1","port":443,"password":"p"}`, ``},
		{"mux with a flow keeps only UDP", "vless", flat + `,"flow":"xtls-rprx-vision"}`, ``, mux,
			flat + `,"flow":"xtls-rprx-vision","multiplex":{"xudpMaxInnerConns":16,"xudpProxyUDP443":"reject"}}`, ``},
		{"TCP mux with a flow", "vless", flat + `,"flow":"xtls-rprx-vision"}`, ``, `{"enabled":true,"concurrency":8}`, flat + `,"flow":"xtls-rprx-vision"}`, ``},
		{"protocol in capitals", "VLESS", `{"vnext":[{"address":"127.0.0.1","port":443,"users":[{"id":"` + testUUID + `","encryption":"none"}]}]}`, ``, `{"enabled":true}`,
			flat + `,"multiplex":{"maxInnerConns":128}}`, ``},
		{"null stream", "trojan", `{"servers":[{"address":"127.0.0.1","port":443,"password":"p"}]}`, `null`, ``, `{"address":"127.0.0.1","port":443,"password":"p"}`, `null`},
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
		{"brutal in capitals", `{"network":"XHTTP","finalmask":{"quicParams":{"congestion":"Brutal"}}}`, `{"network":"XHTTP","finalmask":{"quicParams":{"congestion":"bbr"}}}`},
		{"splithttpSettings", `{"network":"splithttp","splithttpSettings":{"scMaxEachPostBytes":"0-5"}}`, `{"network":"splithttp","splithttpSettings":{"scMaxEachPostBytes":"1-5"}}`},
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

// The core counts bytes, and a cut inside a character would not survive JSON.
func TestShortenXMCPasswords(t *testing.T) {
	const profiles = `"profiles":[{"username":"Steve","uuid":"8667ba71b85a4004af54457a9734eed7","texturesValue":"dGV4","texturesSignature":"c2ln"}]`
	xmc := func(password string) string {
		return `{"network":"tcp","finalmask":{"tcp":[{"type":"xmc","settings":{"password":"` + password + `",` + profiles + `}}]}}`
	}
	check := func(stream map[string]any) error {
		raw, _ := json.Marshal(stream)
		return CheckOutboundForCore(outboundFor(t, `{"protocol":"vless","tag":"out","settings":{"address":"127.0.0.1","port":443,"id":"`+testUUID+`","encryption":"none"},"streamSettings":`+string(raw)+`}`))
	}
	for _, test := range []struct{ name, password, want string }{
		{"longest", strings.Repeat("p", 113), strings.Repeat("p", 113)},
		{"too long", strings.Repeat("p", 120), strings.Repeat("p", 113)},
		{"cut in a character", strings.Repeat("ر", 60), strings.Repeat("ر", 56)},
	} {
		stream := streamFrom(t, xmc(test.password))
		if test.password != test.want && check(stream) == nil {
			t.Errorf("%s: the core takes it now, so it need not be cut", test.name)
		}
		if changed := ShortenXMCPasswords(stream); changed != (test.password != test.want) || !reflect.DeepEqual(stream, streamFrom(t, xmc(test.want))) {
			t.Errorf("%s: changed = %v, got %v", test.name, changed, stream)
		}
		if err := check(stream); err != nil {
			t.Errorf("%s: the core refuses the result: %v", test.name, err)
		}
	}
}

// Every name has to come out as one the core takes, and a good one untouched.
func TestFixXDNSNames(t *testing.T) {
	long, cut := strings.Repeat("a", 64), strings.Repeat("a", 63)
	for name, want := range map[string]string{
		"t.example.com":       "t.example.com",
		"T.Example.com.":      "T.Example.com.",
		"\u062a.example":      "\u062a.example",
		cut + ".example.com":  cut + ".example.com",
		long + ".example.com": cut + ".example.com",
		"":                    "invalid",
		".":                   "invalid",
		strings.Repeat("\u062a\u0633", 40) + ".example": "",
	} {
		raw, _ := json.Marshal(name)
		stream := `{"network":"kcp","finalmask":{"udp":[{"type":"xdns","settings":{"domains":[{"names":[` + string(raw) + `]}]}}]}}`
		inbound := func(stream map[string]any) *InboundConfig {
			raw, _ := json.Marshal(stream)
			return inboundFor(t, `{"port":443,"protocol":"vless","tag":"in","settings":{"clients":[{"id":"`+testUUID+`"}],"decryption":"none"},"streamSettings":`+string(raw)+`}`)
		}
		before, after := streamFrom(t, stream), streamFrom(t, stream)
		changed := FixXDNSNames(after)
		if refused := CheckInboundForCore(inbound(before)) != nil; changed != refused {
			t.Errorf("%q: changed = %v, refused = %v", name, changed, refused)
		}
		if err := CheckInboundForCore(inbound(after)); err != nil {
			t.Errorf("%q: %v", name, err)
		}
		domain := mapOf(after["finalmask"])["udp"].([]any)[0].(map[string]any)["settings"].(map[string]any)["domains"].([]any)[0].(map[string]any)
		if got := domain["names"].([]any)[0]; want != "" && got != want {
			t.Errorf("%q became %q", name, got)
		}
	}
	for limits, want := range map[string]string{`"lenLimit":44`: "t.example.com", `"lenLimit":43`: "invalid", `"lenLimit":37`: "t.example.com"} {
		domain := streamFrom(t, `{`+limits+`}`)
		if got := dnsName("t.example.com", domain); got != want {
			t.Errorf("%s: %q", limits, got)
		}
	}
	// long labels of other scripts, whose encoded form does not survive every cut
	random := rand.New(rand.NewPCG(1, 2))
	for range 400 {
		label := make([]rune, 15+random.IntN(40))
		first := []rune{0x0627, 0x4e00, 0x1f300, 0x00e0}[random.IntN(4)]
		for i := range label {
			label[i] = first + rune(random.IntN(30))
		}
		fixed := dnsName(string(label)+".example", nil)
		if _, err := xdns.NewDomain(fixed, 255, 63, []uint16{16}, 0, ""); err != nil {
			t.Fatalf("%q became %q: %v", string(label), fixed, err)
		}
	}
	download := streamFrom(t, `{"network":"xhttp","xhttpSettings":{"extra":{"downloadSettings":{"finalmask":{"udp":[{"type":"xdns","settings":{"domains":[{"names":["."]}]}}]}}}}}`)
	if !FixXDNSNames(download) || FixXDNSNames(download) {
		t.Error("the download stream was left out")
	}
	if FixXDNSNames(streamFrom(t, `{"finalmask":{"udp":[{"type":"xdns"},{"type":"xdns","settings":{"domains":["a",{"names":null},{"names":[1]}]}},null]}}`)) {
		t.Error("changed a mask without names")
	}
}
