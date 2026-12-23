package xray

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/infra/conf"
	"github.com/xtls/xray-core/transport/internet"
)

func streamFrom(t *testing.T, raw string) map[string]any {
	t.Helper()
	stream := map[string]any{}
	if err := json.Unmarshal([]byte(raw), &stream); err != nil {
		t.Fatalf("bad fixture: %v", err)
	}
	return stream
}

func TestTakeUDPHopDropsEmptyQuicParams(t *testing.T) {
	stream := streamFrom(t, `{"network":"hysteria","finalmask":{"quicParams":{"udpHop":{"ports":"20000-50000"}}}}`)
	if hop := TakeUDPHop(stream); hop["ports"] != "20000-50000" {
		t.Fatalf("returned %v", hop)
	}
	if _, ok := stream["finalmask"]; ok {
		t.Fatalf("an empty finalmask was left behind: %v", stream)
	}
}

func TestTakeUDPHopKeepsOtherQuicParams(t *testing.T) {
	stream := streamFrom(t, `{"finalmask":{"quicParams":{"congestion":"bbr","udpHop":{"ports":"443"}}}}`)
	TakeUDPHop(stream)
	want := streamFrom(t, `{"finalmask":{"quicParams":{"congestion":"bbr"}}}`)
	if !reflect.DeepEqual(stream, want) {
		t.Fatalf("got %v, want %v", stream, want)
	}
}

func TestTakeUDPHopWithoutHop(t *testing.T) {
	stream := streamFrom(t, `{"network":"tcp"}`)
	if TakeUDPHop(stream) != nil {
		t.Fatal("found a hop that is not there")
	}
}

func TestMoveUDPHopToMaskPutsMaskLast(t *testing.T) {
	stream := streamFrom(t, `{"finalmask":{
		"udp":[{"type":"salamander","settings":{"password":"x"}}],
		"quicParams":{"congestion":"bbr","udpHop":{"ports":"20000-50000","interval":"5-10"}}}}`)
	if !MoveUDPHopToMask(stream) {
		t.Fatal("reported no change")
	}
	want := streamFrom(t, `{"finalmask":{
		"udp":[
			{"type":"salamander","settings":{"password":"x"}},
			{"type":"udphop","settings":{"mode":"intervalLocal,intervalRemote","remotePorts":"20000-50000","interval":"5-10"}}],
		"quicParams":{"congestion":"bbr"}}}`)
	if !reflect.DeepEqual(stream, want) {
		t.Fatalf("got %v, want %v", stream, want)
	}
}

func TestSortUDPMasks(t *testing.T) {
	stream := streamFrom(t, `{"finalmask":{"udp":[
		{"type":"udphop","settings":{"remotePorts":"443"}},
		{"type":"realm","settings":{"stunServers":["stun.example.com:3478"]}},
		{"type":"salamander","settings":{"password":"x"}},
		{"type":"noise","settings":{"reset":5}}]}}`)
	if !SortUDPMasks(stream) {
		t.Fatal("reported no change")
	}
	want := streamFrom(t, `{"finalmask":{"udp":[
		{"type":"salamander","settings":{"password":"x"}},
		{"type":"noise","settings":{"reset":5}},
		{"type":"realm","settings":{"stunServers":["stun.example.com:3478"]}},
		{"type":"udphop","settings":{"remotePorts":"443"}}]}}`)
	if !reflect.DeepEqual(stream, want) {
		t.Fatalf("got %v, want %v", stream, want)
	}
	if SortUDPMasks(stream) {
		t.Fatal("reported a change on masks already in order")
	}

	xdns := streamFrom(t, `{"finalmask":{"udp":[
		{"type":"xdns","settings":{"domains":[{"names":["t.example.com"]}]}},
		{"type":"salamander","settings":{"password":"x"}}]}}`)
	SortUDPMasks(xdns)
	if first := xdns["finalmask"].(map[string]any)["udp"].([]any)[0].(map[string]any)["type"]; first != "salamander" {
		t.Fatalf("xDNS was not moved behind salamander: %v", xdns)
	}
	turn := streamFrom(t, `{"finalmask":{"udp":[
		{"type":"turn","settings":{"servers":[{"server":"127.0.0.1","username":"u","password":"p"}]}},
		{"type":"noise","settings":{}}]}}`)
	SortUDPMasks(turn)
	if last := turn["finalmask"].(map[string]any)["udp"].([]any)[1].(map[string]any)["type"]; last != "turn" {
		t.Fatalf("TURN was not moved last: %v", turn)
	}
	if SortUDPMasks(streamFrom(t, `{"network":"tcp"}`)) {
		t.Fatal("reported a change without masks")
	}
}

// The order has to be one the core itself accepts: it reverses the list and
// refuses a socket mask anywhere but at what was the end of it.
func TestSortedUDPMasksDialInCore(t *testing.T) {
	stream := streamFrom(t, `{"network":"kcp","finalmask":{"udp":[
		{"type":"udphop","settings":{"mode":"intervalLocal,intervalRemote","remotePorts":"40000-40010"}},
		{"type":"salamander","settings":{"password":"abcdefgh"}}]}}`)
	dial := func() error {
		raw, _ := json.Marshal(stream)
		var config conf.StreamConfig
		if err := json.Unmarshal(raw, &config); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		built, err := config.Build()
		if err != nil {
			t.Fatalf("build: %v", err)
		}
		memory, err := internet.ToMemoryStreamConfig(built)
		if err != nil {
			t.Fatalf("memory config: %v", err)
		}
		conn, err := memory.FinalMask.DialUDP(context.Background(), net.UDPDestination(net.LocalHostIP, 40000))
		if conn != nil {
			conn.Close()
		}
		return err
	}
	if dial() == nil {
		t.Fatal("the core accepted udphop in front of salamander; the order rule changed")
	}
	SortUDPMasks(stream)
	if err := dial(); err != nil {
		t.Fatalf("the core refused the sorted masks: %v", err)
	}
}

func TestMoveUDPHopToMaskKeepsExistingMask(t *testing.T) {
	stream := streamFrom(t, `{"finalmask":{
		"udp":[{"type":"udphop","settings":{"mode":"perConnRemote","remotePorts":"443"}}],
		"quicParams":{"udpHop":{"ports":"20000-50000"}}}}`)
	MoveUDPHopToMask(stream)
	want := streamFrom(t, `{"finalmask":{"udp":[{"type":"udphop","settings":{"mode":"perConnRemote","remotePorts":"443"}}]}}`)
	if !reflect.DeepEqual(stream, want) {
		t.Fatalf("got %v, want %v", stream, want)
	}
}

func TestMoveUDPHopToMaskWithoutPorts(t *testing.T) {
	stream := streamFrom(t, `{"finalmask":{"quicParams":{"udpHop":{"interval":"30"}}}}`)
	if !MoveUDPHopToMask(stream) {
		t.Fatal("the stale udpHop was not reported as removed")
	}
	if len(stream) != 0 {
		t.Fatalf("expected nothing left, got %v", stream)
	}
}

func TestUpgradeXDNSMasksFromV26930(t *testing.T) {
	stream := streamFrom(t, `{"finalmask":{"udp":[
		{"type":"salamander","settings":{"password":"x"}},
		{"type":"xdns","settings":{
			"domains":[{"name":"t.example.com","types":[16,1],"edns0":1232}],
			"resolvers":[{"type":"udp","settings":{"addr":"1.1.1.1:53"}},{"type":"tcp","settings":{"addr":"8.8.8.8:53"}}],
			"extraPoll":2}}]}}`)
	if !UpgradeXDNSMasks(stream) {
		t.Fatal("reported no change")
	}
	want := streamFrom(t, `{"finalmask":{"udp":[
		{"type":"salamander","settings":{"password":"x"}},
		{"type":"xdns","settings":{
			"domains":[{"names":["t.example.com"],"types":[16,1],"edns0":1232}],
			"resolvers":[{"addrs":["udp://1.1.1.1:53","tcp://8.8.8.8:53"]}],
			"extraPoll":2}}]}}`)
	if !reflect.DeepEqual(stream, want) {
		t.Fatalf("got %v, want %v", stream, want)
	}
}

func TestUpgradeXDNSMasksFromStrings(t *testing.T) {
	stream := streamFrom(t, `{"finalmask":{"udp":[{"type":"xdns","settings":{
		"domain":"a.example.com",
		"resolvers":["a.example.com:a+udp://1.1.1.1:53","b.example.com+udp://9.9.9.9:53","broken"]}}]}}`)
	if !UpgradeXDNSMasks(stream) {
		t.Fatal("reported no change")
	}
	want := streamFrom(t, `{"finalmask":{"udp":[{"type":"xdns","settings":{
		"domains":[{"names":["a.example.com"],"types":[1]},{"names":["b.example.com"],"types":[16]}],
		"resolvers":[{"addrs":["udp://1.1.1.1:53","udp://9.9.9.9:53"]}]}}]}}`)
	if !reflect.DeepEqual(stream, want) {
		t.Fatalf("got %v, want %v", stream, want)
	}
}

func TestUpgradeXDNSMasksKeepsNewSchema(t *testing.T) {
	const raw = `{"finalmask":{"udp":[{"type":"xdns","settings":{
		"domains":[{"names":["a.example.com","b.example.com"]}],
		"resolvers":[{"addrs":["1.1.1.1","tcp://8.8.8.8"]}]}}]}}`
	stream := streamFrom(t, raw)
	if UpgradeXDNSMasks(stream) {
		t.Fatal("rewrote a mask already in the new schema")
	}
	if !reflect.DeepEqual(stream, streamFrom(t, raw)) {
		t.Fatalf("changed to %v", stream)
	}
}

func TestDropServerMasks(t *testing.T) {
	stream := streamFrom(t, `{"finalmask":{
		"tcp":[{"type":"filter","settings":{"allowedSourceIPs":["10.0.0.0/8"]}},{"type":"proxy-protocol"}],
		"udp":[{"type":"filter"},{"type":"salamander","settings":{"password":"x"}}],
		"quicParams":{"congestion":"bbr"}}}`)
	DropServerMasks(stream)
	want := streamFrom(t, `{"finalmask":{"udp":[{"type":"salamander","settings":{"password":"x"}}],"quicParams":{"congestion":"bbr"}}}`)
	if !reflect.DeepEqual(stream, want) {
		t.Fatalf("got %v, want %v", stream, want)
	}

	xmc := streamFrom(t, `{"finalmask":{"tcp":[{"type":"xmc","settings":{"yggdrasil":{"api":"https://a.example","allow":[{"uuid":"u"}]}}}]}}`)
	DropServerMasks(xmc)
	if !reflect.DeepEqual(xmc, streamFrom(t, `{"finalmask":{"tcp":[{"type":"xmc","settings":{"yggdrasil":{"api":"https://a.example"}}}]}}`)) {
		t.Fatalf("the allowed players were shared: %v", xmc)
	}

	only := streamFrom(t, `{"network":"tcp","finalmask":{"tcp":[{"type":"filter"}]}}`)
	DropServerMasks(only)
	if !reflect.DeepEqual(only, streamFrom(t, `{"network":"tcp"}`)) {
		t.Fatalf("an empty finalmask was left behind: %v", only)
	}
}
