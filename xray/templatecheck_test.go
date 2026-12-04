package xray

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/alireza0/x-ui/config"
)

// template is the panel's default settings template with one section set.
func template(t *testing.T, key, value string) []byte {
	t.Helper()
	var parsed map[string]json.RawMessage
	if err := json.Unmarshal([]byte(config.GetDefaultXrayTemplate()), &parsed); err != nil {
		t.Fatalf("default template: %v", err)
	}
	if key != "" {
		parsed[key] = json.RawMessage(value)
	}
	raw, _ := json.Marshal(parsed)
	return raw
}

func TestCheckTemplateForCore(t *testing.T) {
	bin := t.TempDir()
	t.Setenv("XUI_BIN_FOLDER", bin)
	if err := os.WriteFile(filepath.Join(bin, "route.lua"), []byte("function HandleRoute(ctx) return nil end\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "broken.lua"), []byte("function HandleRoute(\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name      string
		key       string
		bad, good string
	}{
		{"metrics without tag or listen", "metrics", `{}`, `{"tag":"metrics_out"}`},
		{"geodata cron", "geodata", `{"cron":"every day","assets":[{"url":"https://example.com/geosite.dat","file":"geosite.dat"}]}`,
			`{"cron":"0 4 * * *","assets":[{"url":"https://example.com/geosite.dat","file":"geosite.dat"}]}`},
		{"geodata asset not a .dat file", "geodata", `{"cron":"0 4 * * *","assets":[{"url":"https://example.com/geosite.db","file":"geosite.db"}]}`,
			`{"cron":"0 4 * * *","assets":[{"url":"https://example.com/geosite.dat","file":"geosite.dat"}]}`},
		{"geodata every 30 seconds", "geodata", `{"cron":"@every 30s","assets":[{"url":"https://example.com/geosite.dat","file":"geosite.dat"}]}`,
			`{"cron":"@every 1h","assets":[{"url":"https://example.com/geosite.dat","file":"geosite.dat"}]}`},
		{"DNS script next to disableFallback", "dns", `{"script":"route.lua","servers":["1.1.1.1"],"disableFallback":true}`,
			`{"script":"route.lua","servers":["1.1.1.1"]}`},
		{"routing script next to rules", "routing", `{"script":"route.lua","rules":[{"outboundTag":"direct","domain":["example.com"]}]}`,
			`{"script":"route.lua"}`},
		{"routing script missing", "routing", `{"script":"missing.lua"}`, `{"script":"route.lua"}`},
		{"routing script that does not compile", "routing", `{"script":"broken.lua"}`, `{"script":"route.lua"}`},
		{"routing script inline", "routing", `{"script":"base64:ZnVuY3Rpb24gSGFuZGxlUm91dGUoY3R4KSBlbmQ="}`, `{"script":"route.lua"}`},
		{"DNS server query strategy against the global one", "dns",
			`{"queryStrategy":"UseIPv4","servers":[{"address":"1.1.1.1","queryStrategy":"UseIPv6"}]}`,
			`{"queryStrategy":"UseIPv4","servers":[{"address":"1.1.1.1","queryStrategy":"UseIPv4"}]}`},
		{"FakeDNS pool larger than its range", "fakeDns", `[{"ipPool":"198.18.0.0/24","poolSize":65535}]`,
			`[{"ipPool":"198.18.0.0/16","poolSize":65535}]`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := CheckTemplateForCore(template(t, test.key, test.bad)); err == nil {
				t.Error("accepted a template the core refuses")
			} else {
				t.Log(err)
			}
			if err := CheckTemplateForCore(template(t, test.key, test.good)); err != nil {
				t.Errorf("refused a template the core takes: %v", err)
			}
		})
	}
	if err := CheckTemplateForCore(template(t, "", "")); err != nil {
		t.Errorf("refused the default template: %v", err)
	}
}

func TestCheckRoutingRule(t *testing.T) {
	if err := CheckRoutingRule([]byte(`{"outboundTag":"direct","port":"not-a-port"}`)); err == nil {
		t.Error("accepted a rule the core refuses")
	} else {
		t.Log(err)
	}
	if err := CheckRoutingRule([]byte(`{"outboundTag":"direct","port":"443","ip":["10.0.0.0/8"]}`)); err != nil {
		t.Errorf("refused a rule the core takes: %v", err)
	}
}
