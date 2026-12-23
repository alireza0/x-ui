package xray

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/xtls/xray-core/common/geodata"
	"google.golang.org/protobuf/proto"
)

const (
	testUUID  = "11111111-2222-3333-4444-555555555555"
	testWGKey = "aGVsbG8taGVsbG8taGVsbG8taGVsbG8taGVsbG8xMjM="
)

func inboundFor(t *testing.T, raw string) *InboundConfig {
	t.Helper()
	config := new(InboundConfig)
	if err := json.Unmarshal([]byte(raw), config); err != nil {
		t.Fatalf("bad fixture: %v\n%s", err, raw)
	}
	return config
}

func outboundFor(t *testing.T, raw string) *OutboundConfig {
	t.Helper()
	config := new(OutboundConfig)
	if err := json.Unmarshal([]byte(raw), config); err != nil {
		t.Fatalf("bad fixture: %v\n%s", err, raw)
	}
	return config
}

// Each case is a setting the forms let through and the core refuses, or
// panics on once running, next to the same setting as the core takes it.
func TestCoreCheckInbounds(t *testing.T) {
	vlessTCP := func(settings, stream string) string {
		return `{"listen":"0.0.0.0","port":443,"protocol":"vless","tag":"in","settings":` + settings + `,"streamSettings":` + stream + `}`
	}
	clients := `"clients":[{"id":"` + testUUID + `"}]`
	reality := func(extra string) string {
		return `{"network":"tcp","security":"reality","realitySettings":{"target":"example.com:443","serverNames":["example.com"],
			"privateKey":"aGVsbG8taGVsbG8taGVsbG8taGVsbG8taGVsbG8xMjM","shortIds":["abcd"]` + extra + `}}`
	}
	hysteria := func(settings, finalmask string) string {
		return `{"listen":"0.0.0.0","port":443,"protocol":"hysteria","tag":"in","settings":{"version":2,"clients":[{"auth":"a"}]` + settings + `},
			"streamSettings":{"network":"hysteria","security":"tls","tlsSettings":{"certificates":[{"certificateFile":"/missing.crt","keyFile":"/missing.key"}]},
			"hysteriaSettings":{"version":2}` + finalmask + `}}`
	}
	kcp := func(udp string) string {
		return vlessTCP(`{`+clients+`,"decryption":"none"}`, `{"network":"kcp","finalmask":{"udp":[`+udp+`]}}`)
	}
	tests := []struct {
		name      string
		bad, good string
	}{
		{"REALITY xver above 2", vlessTCP(`{`+clients+`,"decryption":"none"}`, reality(`,"xver":3`)),
			vlessTCP(`{`+clients+`,"decryption":"none"}`, reality(`,"xver":2`))},
		{"REALITY shortIds with a space", vlessTCP(`{`+clients+`,"decryption":"none"}`, `{"network":"tcp","security":"reality","realitySettings":{"target":"example.com:443","serverNames":["example.com"],
			"privateKey":"aGVsbG8taGVsbG8taGVsbG8taGVsbG8taGVsbG8xMjM","shortIds":[" abcd"]}}`),
			vlessTCP(`{`+clients+`,"decryption":"none"}`, reality(``))},
		{"VLESS without decryption", vlessTCP(`{`+clients+`,"decryption":""}`, `{"network":"tcp"}`),
			vlessTCP(`{`+clients+`,"decryption":"none"}`, `{"network":"tcp"}`)},
		{"VLESS fallback path without a slash", vlessTCP(`{`+clients+`,"decryption":"none","fallbacks":[{"path":"ws","dest":8080}]}`, `{"network":"tcp"}`),
			vlessTCP(`{`+clients+`,"decryption":"none","fallbacks":[{"path":"/ws","dest":8080}]}`, `{"network":"tcp"}`)},
		{"Vision testseed with a zero bound", vlessTCP(`{`+clients+`,"decryption":"none","testseed":[900,0,900,256]}`, `{"network":"tcp"}`),
			vlessTCP(`{`+clients+`,"decryption":"none","testseed":[0,500,0,256]}`, `{"network":"tcp"}`)},
		{"Hysteria udpIdleTimeout below 2", hysteria(``, `,"hysteriaSettings":{"version":2,"udpIdleTimeout":1}`),
			hysteria(``, `,"hysteriaSettings":{"version":2,"udpIdleTimeout":60}`)},
		{"QUIC maxIdleTimeout below 4", hysteria(``, `,"finalmask":{"quicParams":{"maxIdleTimeout":2}}`),
			hysteria(``, `,"finalmask":{"quicParams":{"maxIdleTimeout":4}}`)},
		{"QUIC keepAlivePeriod below 2", hysteria(``, `,"finalmask":{"quicParams":{"keepAlivePeriod":1}}`),
			hysteria(``, `,"finalmask":{"quicParams":{"keepAlivePeriod":2}}`)},
		{"QUIC receive window below 16384", hysteria(``, `,"finalmask":{"quicParams":{"initStreamReceiveWindow":1000}}`),
			hysteria(``, `,"finalmask":{"quicParams":{"initStreamReceiveWindow":16384}}`)},
		{"xDNS edns0 out of range", kcp(`{"type":"xdns","settings":{"domains":[{"names":["t.example.com"],"edns0":100}]}}`),
			kcp(`{"type":"xdns","settings":{"domains":[{"names":["t.example.com"],"edns0":1232}]}}`)},
		{"xDNS alphabet with a repeated character", kcp(`{"type":"xdns","settings":{"domains":[{"names":["t.example.com"],"alphabet":"v9u8t0s1rqponmlkjihgfedcba76543V"}]}}`),
			kcp(`{"type":"xdns","settings":{"domains":[{"names":["t.example.com"],"alphabet":"v9u8t0s1rqponmlkjihgfedcba765432"}]}}`)},
		{"QUIC maxIncomingStreams below 8", hysteria(``, `,"finalmask":{"quicParams":{"maxIncomingStreams":4}}`),
			hysteria(``, `,"finalmask":{"quicParams":{"maxIncomingStreams":8}}`)},
		{"QUIC force-brutal without up", hysteria(``, `,"finalmask":{"quicParams":{"congestion":"force-brutal"}}`),
			hysteria(``, `,"finalmask":{"quicParams":{"congestion":"force-brutal","brutalUp":"100 mbps"}}`)},
		{"sudoku customTables as text", vlessTCP(`{`+clients+`,"decryption":"none"}`, `{"network":"tcp","finalmask":{"tcp":[{"type":"sudoku","settings":{"password":"p","customTables":"xpxvvpvv"}}]}}`),
			vlessTCP(`{`+clients+`,"decryption":"none"}`, `{"network":"tcp","finalmask":{"tcp":[{"type":"sudoku","settings":{"password":"p","customTables":["xpxvvpvv"]}}]}}`)},
		{"XMC without profiles", vlessTCP(`{`+clients+`,"decryption":"none"}`, `{"network":"tcp","finalmask":{"tcp":[{"type":"xmc","settings":{"password":"p"}}]}}`),
			vlessTCP(`{`+clients+`,"decryption":"none"}`, `{"network":"tcp","finalmask":{"tcp":[{"type":"xmc","settings":{"password":"p","profiles":[{"username":"Steve","uuid":"8667ba71b85a4004af54457a9734eed7","texturesValue":"dGV4","texturesSignature":"c2ln"}]}}]}}`)},
		{"MASQUE mtu below 1280", `{"listen":"0.0.0.0","port":443,"protocol":"masque","tag":"in","settings":{"clients":[{"pass":"p","email":"e"}],"address":["10.0.0.1/24"],"mtu":1000},"streamSettings":{"network":"masque"}}`,
			`{"listen":"0.0.0.0","port":443,"protocol":"masque","tag":"in","settings":{"clients":[{"pass":"p","email":"e"}],"address":["10.0.0.1/24"],"mtu":1280},"streamSettings":{"network":"masque"}}`},
		{"listen on a domain", `{"listen":"example.com","port":443,"protocol":"vless","tag":"in","settings":{` + clients + `,"decryption":"none"}}`,
			`{"listen":"127.0.0.1","port":443,"protocol":"vless","tag":"in","settings":{` + clients + `,"decryption":"none"}}`},
		{"dokodemo portMap without a port", `{"listen":"0.0.0.0","port":443,"protocol":"tunnel","tag":"in","settings":{"portMap":{"80":"example.com"}}}`,
			`{"listen":"0.0.0.0","port":443,"protocol":"tunnel","tag":"in","settings":{"portMap":{"80":"example.com:8080"}}}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := CheckInboundForCore(inboundFor(t, test.bad)); err == nil {
				t.Error("accepted a config the core refuses")
			} else {
				t.Log(err)
			}
			if err := CheckInboundForCore(inboundFor(t, test.good)); err != nil {
				t.Errorf("refused a config the core takes: %v", err)
			}
		})
	}
}

func TestCoreCheckOutbounds(t *testing.T) {
	wireguard := func(address, extra string) string {
		return `{"protocol":"wireguard","tag":"out","settings":{"secretKey":"` + testWGKey + `","address":[` + address + `],
			"peers":[{"publicKey":"` + testWGKey + `","endpoint":"127.0.0.1:51820"}]` + extra + `}}`
	}
	vless := func(address, stream string) string {
		return `{"protocol":"vless","tag":"out","settings":{"address":"` + address + `","port":443,"id":"` + testUUID + `","encryption":"none"},"streamSettings":` + stream + `}`
	}
	tls := `{"network":"tcp","security":"tls","tlsSettings":{"serverName":"example.com"}}`
	kcp := func(udp string) string {
		return vless("127.0.0.1", `{"network":"kcp","finalmask":{"udp":[`+udp+`]}}`)
	}
	tcpMask := func(tcp string) string {
		return vless("127.0.0.1", `{"network":"tcp","finalmask":{"tcp":[`+tcp+`]}}`)
	}
	tests := []struct {
		name      string
		bad, good string
	}{
		{"WireGuard remoteDNS that is not an IP", wireguard(`"10.0.0.2/32"`, `,"remoteDNS":["dns.example.com"]`),
			wireguard(`"10.0.0.2/32"`, `,"remoteDNS":["1.1.1.1"]`)},
		{"WireGuard address with a space", wireguard(`"10.0.0.2/32"," fd00::2/128"`, ``), wireguard(`"10.0.0.2/32","fd00::2/128"`, ``)},
		{"WireGuard reserved of two bytes", wireguard(`"10.0.0.2/32"`, `,"reserved":[1,2]`), wireguard(`"10.0.0.2/32"`, `,"reserved":[1,2,3]`)},
		{"VLESS without TLS to a public address", vless("example.com", `{"network":"tcp"}`), vless("example.com", tls)},
		{"Trojan without TLS to a public address", `{"protocol":"trojan","tag":"out","settings":{"address":"example.com","port":443,"password":"p"}}`,
			`{"protocol":"trojan","tag":"out","settings":{"address":"example.com","port":443,"password":"p"},"streamSettings":` + tls + `}`},
		{"REALITY fingerprint unsafe", vless("example.com", `{"network":"tcp","security":"reality","realitySettings":{"serverName":"example.com","fingerprint":"unsafe",
			"password":"aGVsbG8taGVsbG8taGVsbG8taGVsbG8taGVsbG8xMjM","shortId":"abcd"}}`),
			vless("example.com", `{"network":"tcp","security":"reality","realitySettings":{"serverName":"example.com","fingerprint":"chrome",
			"password":"aGVsbG8taGVsbG8taGVsbG8taGVsbG8taGVsbG8xMjM","shortId":"abcd"}}`)},
		{"Vision testseed with a zero bound", `{"protocol":"vless","tag":"out","settings":{"address":"127.0.0.1","port":443,"id":"` + testUUID + `","encryption":"none","flow":"xtls-rprx-vision","testseed":[900,500,900,0]}}`,
			`{"protocol":"vless","tag":"out","settings":{"address":"127.0.0.1","port":443,"id":"` + testUUID + `","encryption":"none","flow":"xtls-rprx-vision","testseed":[900,500,900,256]}}`},
		{"udphop without mode", kcp(`{"type":"udphop","settings":{"remotePorts":"20000-20010"}}`),
			kcp(`{"type":"udphop","settings":{"mode":"intervalLocal,intervalRemote","remotePorts":"20000-20010"}}`)},
		{"udphop interval below 5", kcp(`{"type":"udphop","settings":{"mode":"intervalLocal,intervalRemote","remotePorts":"20000-20010","interval":"2"}}`),
			kcp(`{"type":"udphop","settings":{"mode":"intervalLocal,intervalRemote","remotePorts":"20000-20010","interval":"5"}}`)},
		{"TURN without a password", kcp(`{"type":"turn","settings":{"servers":[{"server":"turn.example.com","username":"u"}]}}`),
			kcp(`{"type":"turn","settings":{"servers":[{"server":"turn.example.com","username":"u","password":"p"}],"timeout":5000,"lifetime":600,"idle":300,"noChannelBind":true}}`)},
		{"TURN over TLS", kcp(`{"type":"turn","settings":{"servers":[{"server":"turns:turn.example.com:5349","username":"u","password":"p"}]}}`),
			kcp(`{"type":"turn","settings":{"servers":[{"server":"turn:turn.example.com:3478?transport=udp","username":"u","password":"p"}]}}`)},
		{"fragment without length", tcpMask(`{"type":"fragment","settings":{"packets":"tlshello","length":"","delay":"10"}}`),
			tcpMask(`{"type":"fragment","settings":{"packets":"tlshello","length":"100-200","delay":"10"}}`)},
		{"PROXY protocol version 3", tcpMask(`{"type":"proxy-protocol","settings":{"version":3}}`),
			tcpMask(`{"type":"proxy-protocol","settings":{"version":1}}`)},
		{"firewall delay on an allow rule", `{"protocol":"freedom","tag":"out","settings":{"firewall":[{"action":"allow","port":"53","delay":"1-2"}]}}`,
			`{"protocol":"freedom","tag":"out","settings":{"firewall":[{"action":"block","port":"53","delay":"1-2","logLevel":"warning"}]}}`},
		{"firewall reply on an allow rule", `{"protocol":"freedom","tag":"out","settings":{"firewall":[{"action":"allow","port":"53","reply":{"type":"http"}}]}}`,
			`{"protocol":"freedom","tag":"out","settings":{"firewall":[{"action":"block","port":"53","reply":{"type":"http"}}]}}`},
		{"firewall reply that is not base64", `{"protocol":"freedom","tag":"out","settings":{"firewall":[{"action":"block","reply":{"type":"custom","customResponseData":"a b"}}]}}`,
			`{"protocol":"freedom","tag":"out","settings":{"firewall":[{"action":"block","reply":{"type":"custom","customResponseData":"YmxvY2tlZA=="}}]}}`},
		{"firewall rule with an unknown log level", `{"protocol":"freedom","tag":"out","settings":{"firewall":[{"action":"block","port":"53","logLevel":"loud"}]}}`,
			`{"protocol":"freedom","tag":"out","settings":{"firewall":[{"action":"block","port":"53","logLevel":"none"}]}}`},
		{"XDRIVE S3 without a bucket", `{"protocol":"vless","tag":"out","settings":{"address":"127.0.0.1","port":443,"id":"` + testUUID + `","encryption":"mlkem768x25519plus.native.0rtt.2PcBa3Yz0zBdt4p8-PkJMzx9hL-qgu5vCfOWMDQ6yX0"},
			"streamSettings":{"network":"xdrive","xdriveSettings":{"service":"s3","remoteFolder":"x","secrets":["AK","SK"],"s3":{"endpoint":"https://s3.example.com"}}}}`,
			`{"protocol":"vless","tag":"out","settings":{"address":"127.0.0.1","port":443,"id":"` + testUUID + `","encryption":"mlkem768x25519plus.native.0rtt.2PcBa3Yz0zBdt4p8-PkJMzx9hL-qgu5vCfOWMDQ6yX0"},
			"streamSettings":{"network":"xdrive","xdriveSettings":{"service":"s3","remoteFolder":"x","secrets":["AK","SK"],"s3":{"endpoint":"https://s3.example.com","bucket":"walk"}}}}`},
		{"VLESS vnext", `{"protocol":"vless","tag":"out","settings":{"vnext":[{"address":"127.0.0.1","port":443,"users":[{"id":"` + testUUID + `","encryption":"none"}]}]}}`,
			vless("127.0.0.1", `{"network":"tcp"}`)},
		{"Trojan servers", `{"protocol":"trojan","tag":"out","settings":{"servers":[{"address":"127.0.0.1","port":443,"password":"p"}]}}`,
			`{"protocol":"trojan","tag":"out","settings":{"address":"127.0.0.1","port":443,"password":"p"}}`},
		{"multiplex with a negative count", `{"protocol":"vmess","tag":"out","settings":{"address":"127.0.0.1","port":443,"id":"` + testUUID + `","multiplex":{"maxInnerConns":-1}}}`,
			`{"protocol":"vmess","tag":"out","settings":{"address":"127.0.0.1","port":443,"id":"` + testUUID + `","multiplex":{"maxInnerConns":8}}}`},
		{"XHTTP with the brutal congestion", vless("127.0.0.1", `{"network":"xhttp","finalmask":{"quicParams":{"congestion":"brutal"}}}`),
			vless("127.0.0.1", `{"network":"xhttp","finalmask":{"quicParams":{"congestion":"bbr"}}}`)},
		{"XHTTP posts of 0 bytes", vless("127.0.0.1", `{"network":"xhttp","xhttpSettings":{"scMaxEachPostBytes":"0-100"}}`),
			vless("127.0.0.1", `{"network":"xhttp","xhttpSettings":{"scMaxEachPostBytes":"1-100"}}`)},
		{"DNS blockTypes as a number", `{"protocol":"dns","tag":"out","settings":{"blockTypes":65}}`,
			`{"protocol":"dns","tag":"out","settings":{"blockTypes":[65]}}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := CheckOutboundForCore(outboundFor(t, test.bad)); err == nil {
				t.Error("accepted a config the core refuses")
			} else {
				t.Log(err)
			}
			if err := CheckOutboundForCore(outboundFor(t, test.good)); err != nil {
				t.Errorf("refused a config the core takes: %v", err)
			}
		})
	}
}

// Geodata entries are read from the bin folder, as the core reads them.
func TestCoreCheckInboundGeodata(t *testing.T) {
	bin := t.TempDir()
	geoip, err := proto.Marshal(&geodata.GeoIPList{Entry: []*geodata.GeoIP{{
		Code: "PRIVATE",
		Cidr: []*geodata.CIDR{{Ip: []byte{10, 0, 0, 0}, Prefix: 8}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "geoip.dat"), geoip, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XUI_BIN_FOLDER", bin)
	inbound := inboundFor(t, `{"listen":"0.0.0.0","port":443,"protocol":"vless","tag":"in","settings":{"clients":[{"id":"`+testUUID+`"}],"decryption":"none"},
		"sniffing":{"enabled":true,"destOverride":["tls"],"ipsExcluded":["geoip:private"]}}`)
	if err := CheckInboundForCore(inbound); err != nil {
		t.Fatalf("refused geodata the bin folder holds: %v", err)
	}
}

// The forms always write the settings of the chosen transport. The core's config
// code looks some of them up in a table the panel has to fill itself.
func TestCoreCheckTransports(t *testing.T) {
	for network, settings := range map[string]string{
		"tcp":         `"tcpSettings":{"header":{"type":"none"}}`,
		"kcp":         `"kcpSettings":{"mtu":1350,"tti":20,"uplinkCapacity":5,"downlinkCapacity":20}`,
		"ws":          `"wsSettings":{"path":"/"}`,
		"grpc":        `"grpcSettings":{"serviceName":"s"}`,
		"httpupgrade": `"httpupgradeSettings":{"path":"/"}`,
		"xhttp":       `"xhttpSettings":{"path":"/","mode":"auto"}`,
	} {
		stream := `"streamSettings":{"network":"` + network + `","security":"none",` + settings + `}`
		inbound := `{"port":443,"protocol":"vless","tag":"in","settings":{"clients":[{"id":"` + testUUID + `"}],"decryption":"none"},` + stream + `}`
		if err := CheckInboundForCore(inboundFor(t, inbound)); err != nil {
			t.Errorf("%s inbound: %v", network, err)
		}
		outbound := `{"protocol":"vless","tag":"out","settings":{"address":"127.0.0.1","port":443,"id":"` + testUUID + `","encryption":"none"},` + stream + `}`
		if err := CheckOutboundForCore(outboundFor(t, outbound)); err != nil {
			t.Errorf("%s outbound: %v", network, err)
		}
	}
}

// The core builds these and then fails to listen, which stops all of Xray.
func TestCoreCheckClientOnlyMasks(t *testing.T) {
	for _, mask := range []string{
		`{"type":"turn","settings":{"servers":[{"server":"127.0.0.1:3478","username":"u","password":"p"}]}}`,
		`{"type":"udphop","settings":{"mode":"intervalLocal,intervalRemote","remotePorts":"20000-20010"}}`,
	} {
		stream := `"streamSettings":{"network":"kcp","finalmask":{"udp":[` + mask + `]}}`
		inbound := `{"port":443,"protocol":"vless","tag":"in","settings":{"clients":[{"id":"` + testUUID + `"}],"decryption":"none"},` + stream + `}`
		if CheckInboundForCore(inboundFor(t, inbound)) == nil {
			t.Errorf("an inbound was accepted with %s", mask)
		}
		outbound := `{"protocol":"vless","tag":"out","settings":{"address":"127.0.0.1","port":443,"id":"` + testUUID + `","encryption":"none"},` + stream + `}`
		if err := CheckOutboundForCore(outboundFor(t, outbound)); err != nil {
			t.Errorf("an outbound was refused with %s: %v", mask, err)
		}
	}
}
