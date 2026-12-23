package sub

import (
	"encoding/base64"
	"encoding/json"
	"net/url"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/alireza0/x-ui/database/model"
)

func testService() *SubService {
	service := NewSubService(false, "-ieo")
	service.address = "example.com"
	return service
}

func inboundFor(protocol model.Protocol, settings, stream string) *model.Inbound {
	return &model.Inbound{
		Id: 1, Port: 443, Protocol: protocol, Tag: "inbound",
		Remark: "R", Settings: settings, StreamSettings: stream,
	}
}

// Xray accepts far looser transport settings than the link builders used to
// assume: a WebSocket inbound needs no explicit path, a gRPC one no multiMode,
// and streamSettings may be empty entirely. Every case below panicked before
// these fields were read defensively, and because a subscription is built from
// every inbound a client belongs to, one such inbound failed the whole
// subscription rather than just its own link.
func TestLinkBuildersSurviveIncompleteConfigs(t *testing.T) {
	tests := []struct {
		name     string
		protocol model.Protocol
		settings string
		stream   string
	}{
		{"vmess ws without path", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"ws","wsSettings":{}}`},
		{"vmess ws without settings", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"ws"}`},
		{"vmess tcp http without request", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"tcp","tcpSettings":{"header":{"type":"http"}}}`},
		{"vmess tcp http with empty path list", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"tcp","tcpSettings":{"header":{"type":"http","request":{"path":[]}}}}`},
		{"vmess grpc without multiMode", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"grpc","grpcSettings":{}}`},
		{"vmess httpupgrade without path", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"httpupgrade","httpupgradeSettings":{}}`},
		{"vmess xhttp without path", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"xhttp","xhttpSettings":{}}`},
		{"vmess kcp without seed", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"kcp","kcpSettings":{}}`},
		{"vmess tls without settings", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"ws","wsSettings":{"path":"/x"},"security":"tls"}`},
		{"vmess reality without settings", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"tcp","security":"reality"}`},
		{"vmess empty stream", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{}`},
		{"vmess unparsable stream", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `not json`},

		{"vless ws without path", "vless", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"ws","wsSettings":{}}`},
		{"vless tcp http without request", "vless", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"tcp","tcpSettings":{"header":{"type":"http"}}}`},
		{"vless xhttp without path", "vless", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"xhttp","xhttpSettings":{}}`},
		{"vless grpc without serviceName", "vless", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"grpc","grpcSettings":{}}`},
		{"vless reality with empty server names", "vless", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"tcp","security":"reality","realitySettings":{"serverNames":[],"shortIds":[]}}`},
		{"vless empty stream", "vless", `{"clients":[{"id":"u","email":"e"}]}`, `{}`},

		{"trojan ws without path", "trojan", `{"clients":[{"password":"p","email":"e"}]}`, `{"network":"ws","wsSettings":{}}`},
		{"trojan tcp http without request", "trojan", `{"clients":[{"password":"p","email":"e"}]}`, `{"network":"tcp","tcpSettings":{"header":{"type":"http"}}}`},
		{"trojan xhttp without path", "trojan", `{"clients":[{"password":"p","email":"e"}]}`, `{"network":"xhttp","xhttpSettings":{}}`},
		{"trojan empty stream", "trojan", `{"clients":[{"password":"p","email":"e"}]}`, `{}`},

		{"shadowsocks minimal", "shadowsocks", `{"method":"aes-256-gcm","password":"p","clients":[{"password":"c","email":"e"}]}`, `{"network":"tcp"}`},
		{"shadowsocks ws without path", "shadowsocks", `{"method":"aes-256-gcm","password":"p","clients":[{"password":"c","email":"e"}]}`, `{"network":"ws","wsSettings":{}}`},
		{"shadowsocks without method", "shadowsocks", `{"clients":[{"password":"c","email":"e"}]}`, `{"network":"tcp"}`},

		{"hysteria minimal", "hysteria", `{"clients":[{"auth":"a","email":"e"}]}`, `{"security":"tls"}`},
		{"hysteria without security", "hysteria", `{"clients":[{"auth":"a","email":"e"}]}`, `{}`},

		{"external proxy without fields", "vmess", `{"clients":[{"id":"u","email":"e"}]}`, `{"network":"ws","wsSettings":{"path":"/x"},"externalProxy":[{}]}`},
	}

	service := testService()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic: %v", r)
				}
			}()
			service.getLink(inboundFor(test.protocol, test.settings, test.stream), "e")
		})
	}
}

// A caller asking for an email the inbound does not serve must get nothing back
// rather than an index panic.
func TestLinkBuildersRejectUnknownEmail(t *testing.T) {
	service := testService()
	for _, protocol := range []model.Protocol{"vmess", "vless", "trojan", "shadowsocks", "hysteria"} {
		t.Run(string(protocol), func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic: %v", r)
				}
			}()
			settings := `{"method":"aes-256-gcm","password":"p","clients":[{"id":"u","password":"p","auth":"a","email":"someone"}]}`
			if link := service.getLink(inboundFor(protocol, settings, `{"network":"tcp"}`), "nobody"); link != "" {
				t.Fatalf("link = %q, want empty for an email this inbound does not serve", link)
			}
		})
	}
}

// Well-formed configurations must still produce exactly the links they did
// before the builders were made defensive.
func TestLinksForValidConfigs(t *testing.T) {
	tests := []struct {
		name     string
		protocol model.Protocol
		settings string
		stream   string
		want     string
	}{
		{
			name: "vless reality", protocol: "vless",
			settings: `{"clients":[{"id":"11111111-2222-3333-4444-555555555555","email":"e","flow":"xtls-rprx-vision"}]}`,
			stream:   `{"network":"tcp","security":"reality","realitySettings":{"serverNames":["www.example.com"],"shortIds":["abcd1234"],"settings":{"publicKey":"PBK","fingerprint":"chrome","spiderX":"/"}}}`,
			// spx carries a random suffix, so it is normalised before comparing.
			want: "vless://11111111-2222-3333-4444-555555555555@example.com:443?flow=xtls-rprx-vision&fp=chrome&pbk=PBK&security=reality&sid=abcd1234&sni=www.example.com&spx=RANDOM&type=tcp#R-e",
		},
		{
			name: "vless xhttp", protocol: "vless",
			settings: `{"clients":[{"id":"11111111-2222-3333-4444-555555555555","email":"e"}]}`,
			stream:   `{"network":"xhttp","xhttpSettings":{"path":"/x","host":"x.example.com","mode":"packet-up"}}`,
			want:     "vless://11111111-2222-3333-4444-555555555555@example.com:443?host=x.example.com&mode=packet-up&path=%2Fx&security=none&type=xhttp#R-e",
		},
		{
			name: "trojan ws over tls", protocol: "trojan",
			settings: `{"clients":[{"password":"tp","email":"e"}]}`,
			stream:   `{"network":"ws","security":"tls","wsSettings":{"path":"/t","host":"t.example.com"},"tlsSettings":{"serverName":"t.example.com","alpn":["h2"],"settings":{"fingerprint":"firefox"}}}`,
			want:     "trojan://tp@example.com:443?alpn=h2&fp=firefox&host=t.example.com&path=%2Ft&security=tls&sni=t.example.com&type=ws#R-e",
		},
	}

	spiderX := regexp.MustCompile(`spx=[^&#]*`)
	service := testService()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := service.getLink(inboundFor(test.protocol, test.settings, test.stream), "e")
			got = spiderX.ReplaceAllString(got, "spx=RANDOM")
			if got != test.want {
				t.Errorf("link mismatch\n got: %s\nwant: %s", got, test.want)
			}
		})
	}
}

// The 2022 Shadowsocks ciphers put the server password in the userinfo; the
// older ones do not.
func TestShadowsocksEncodesTheRightPassword(t *testing.T) {
	service := testService()

	legacy := service.getLink(inboundFor("shadowsocks",
		`{"method":"aes-256-gcm","password":"srvpass","clients":[{"password":"cli","email":"e"}]}`,
		`{"network":"tcp"}`), "e")
	blake3 := service.getLink(inboundFor("shadowsocks",
		`{"method":"2022-blake3-aes-256-gcm","password":"srvpass","clients":[{"password":"cli","email":"e"}]}`,
		`{"network":"tcp"}`), "e")

	if legacy == "" || blake3 == "" {
		t.Fatal("a shadowsocks link was not produced")
	}
	if legacy == blake3 {
		t.Fatal("the 2022 and legacy ciphers produced the same userinfo")
	}
	if !strings.HasPrefix(legacy, "ss://") || !strings.HasPrefix(blake3, "ss://") {
		t.Fatalf("unexpected scheme:\n%s\n%s", legacy, blake3)
	}
}

// Xray's share link standard carries the whole finalmask as JSON in "fm", and
// port hopping, which the inbound keeps as quicParams.udpHop for share links,
// has to reach the client as the udphop mask.
// Xray-core only accepts the udphop mask, which opens its own sockets, at the
// end of the "udp" list, so next to another UDP mask it has to come last.
func TestLinkPutsUDPHopMaskLast(t *testing.T) {
	stream := `{"network":"kcp","finalmask":{
		"udp":[{"type":"salamander","settings":{"password":"p"}}],
		"quicParams":{"udpHop":{"ports":"20000-30000"}}}}`
	link := testService().getLink(inboundFor("vless", `{"clients":[{"id":"11111111-2222-3333-4444-555555555555","email":"e"}]}`, stream), "e")
	parsed, err := url.Parse(link)
	if err != nil {
		t.Fatalf("unparsable link %q", link)
	}
	var fm map[string]any
	if err := json.Unmarshal([]byte(parsed.Query().Get("fm")), &fm); err != nil {
		t.Fatalf("fm is not JSON in %s", link)
	}
	var want map[string]any
	json.Unmarshal([]byte(`{"udp":[
		{"type":"salamander","settings":{"password":"p"}},
		{"type":"udphop","settings":{"mode":"intervalLocal,intervalRemote","remotePorts":"20000-30000"}}]}`), &want)
	if !reflect.DeepEqual(fm, want) {
		t.Errorf("fm = %v, want %v", fm, want)
	}
}

func TestLinksCarryFinalmask(t *testing.T) {
	stream := `{"network":"xhttp","xhttpSettings":{"path":"/x","mode":"auto"},"finalmask":{
		"tcp":[{"type":"filter","settings":{"allowedSourceIPs":["10.0.0.0/8"]}},{"type":"header-custom","settings":{"clients":[[{"type":"hex","packet":"0d0a"}]]}}],
		"quicParams":{"congestion":"bbr","udpHop":{"ports":"20000-30000"}}}}`
	service := testService()
	for _, protocol := range []model.Protocol{"vless", "trojan", "shadowsocks"} {
		settings := `{"clients":[{"id":"11111111-2222-3333-4444-555555555555","password":"p","email":"e"}],"method":"aes-256-gcm"}`
		link := service.getLink(inboundFor(protocol, settings, stream), "e")
		parsed, err := url.Parse(link)
		if err != nil {
			t.Fatalf("%s: unparsable link %q", protocol, link)
		}
		var fm map[string]any
		if err := json.Unmarshal([]byte(parsed.Query().Get("fm")), &fm); err != nil {
			t.Fatalf("%s: fm is not JSON in %s", protocol, link)
		}
		var want map[string]any
		json.Unmarshal([]byte(`{
			"tcp":[{"type":"header-custom","settings":{"clients":[[{"type":"hex","packet":"0d0a"}]]}}],
			"udp":[{"type":"udphop","settings":{"mode":"intervalLocal,intervalRemote","remotePorts":"20000-30000"}}],
			"quicParams":{"congestion":"bbr"}}`), &want)
		if !reflect.DeepEqual(fm, want) {
			t.Errorf("%s: fm = %v, want %v", protocol, fm, want)
		}
	}

	plain := service.getLink(inboundFor("vless", `{"clients":[{"id":"11111111-2222-3333-4444-555555555555","email":"e"}]}`, `{"network":"tcp"}`), "e")
	if strings.Contains(plain, "fm=") {
		t.Errorf("fm on an inbound without finalmask: %s", plain)
	}
}

// A client reaches an ECH server only with its config list, so every link of
// a TLS inbound that has one carries it as "ech". The pinned certificate hash
// goes out as Xray's "pcs", except in Hysteria 2 links, whose clients read
// only "pinSHA256".
func TestLinksCarryECHAndPin(t *testing.T) {
	const ech = "AFz+DQBYAAAgACChJGKLi6aEhSxieCW7+T1IredEW19NBo1c8IhYdKE1UAAk"
	const pin = "d41f92f4d061fccb40a1ce4bfac4852cac0a62b76655511a695d9ef6fbe34458"
	tls := `"security":"tls","tlsSettings":{"serverName":"t.example.com","settings":{"fingerprint":"chrome",
		"echConfigList":"` + ech + `","pinnedPeerCertSha256":["` + pin + `"],"verifyPeerCertByName":"t.example.com"}}`
	tests := []struct {
		protocol model.Protocol
		settings string
		network  string
		pinKey   string
	}{
		{"vmess", `{"clients":[{"id":"11111111-2222-3333-4444-555555555555","email":"e"}]}`, "tcp", "pcs"},
		{"vless", `{"clients":[{"id":"11111111-2222-3333-4444-555555555555","email":"e"}]}`, "tcp", "pcs"},
		{"trojan", `{"clients":[{"password":"tp","email":"e"}]}`, "tcp", "pcs"},
		{"shadowsocks", `{"method":"aes-256-gcm","clients":[{"password":"cli","email":"e"}]}`, "tcp", "pcs"},
		{"hysteria", `{"version":2,"clients":[{"auth":"a","email":"e"}]}`, "hysteria", "pinSHA256"},
	}
	for _, test := range tests {
		t.Run(string(test.protocol), func(t *testing.T) {
			link := testService().getLink(inboundFor(test.protocol, test.settings, `{"network":"`+test.network+`",`+tls+`}`), "e")
			params := map[string]string{}
			if rest, ok := strings.CutPrefix(link, "vmess://"); ok {
				raw, err := base64.StdEncoding.DecodeString(rest)
				if err != nil {
					t.Fatalf("vmess link is not base64: %v", err)
				}
				var obj map[string]any
				if err := json.Unmarshal(raw, &obj); err != nil {
					t.Fatalf("vmess link is not JSON: %v", err)
				}
				for k, v := range obj {
					if s, ok := v.(string); ok {
						params[k] = s
					}
				}
			} else {
				parsed, err := url.Parse(link)
				if err != nil {
					t.Fatalf("unparsable link %q", link)
				}
				for k := range parsed.Query() {
					params[k] = parsed.Query().Get(k)
				}
			}
			if params["ech"] != ech {
				t.Errorf("ech = %q in %s", params["ech"], link)
			}
			if params[test.pinKey] != pin {
				t.Errorf("%s = %q in %s", test.pinKey, params[test.pinKey], link)
			}
			for _, other := range []string{"pcs", "pinSHA256"} {
				if other != test.pinKey && params[other] != "" {
					t.Errorf("unexpected %s in %s", other, link)
				}
			}
			if params["vcn"] != "t.example.com" {
				t.Errorf("vcn = %q in %s", params["vcn"], link)
			}
		})
	}
}

// A raw inbound saved without a header has none, and the link has to say
// "none": a client that takes the empty "type" over builds a header the core
// refuses, and with it the whole config.
func TestVmessLinkRawWithoutHeader(t *testing.T) {
	link := testService().getLink(inboundFor("vmess", `{"clients":[{"id":"11111111-2222-3333-4444-555555555555","email":"e"}]}`,
		`{"network":"tcp","security":"none","tcpSettings":{}}`), "e")
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(link, "vmess://"))
	if err != nil {
		t.Fatalf("vmess link is not base64: %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("vmess link is not JSON: %v", err)
	}
	if obj["type"] != "none" {
		t.Errorf("type = %q, want none", obj["type"])
	}
}
