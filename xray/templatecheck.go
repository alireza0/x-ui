package xray

import (
	"encoding/json"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/alireza0/x-ui/config"
	"github.com/alireza0/x-ui/util/common"

	"github.com/xtls/xray-core/app/dns"
	"github.com/xtls/xray-core/common/lua"
	"github.com/xtls/xray-core/infra/conf"

	"github.com/robfig/cron/v3"
)

// CheckTemplateForCore builds the Xray settings template with Xray-core's
// config code, and applies the checks the core only makes once it starts:
// the routing and DNS scripts compile, every DNS server has a query
// strategy left, and every FakeDNS pool fits its range. A template failing
// any of them keeps all of Xray from starting.
func CheckTemplateForCore(template []byte) error {
	ensureGeodataAssetPath()
	parsed := new(conf.Config)
	if err := json.Unmarshal(template, parsed); err != nil {
		return coreError(err)
	}
	if err := buildSafely(func() error { _, err := parsed.Build(); return err }); err != nil {
		return coreError(err)
	}
	if parsed.RouterConfig != nil && parsed.RouterConfig.Script != "" {
		if err := checkScript(parsed.RouterConfig.Script); err != nil {
			return common.NewErrorf("routing script: %v", err)
		}
	}
	if parsed.DNSConfig != nil {
		built, err := parsed.DNSConfig.Build()
		if err != nil {
			return coreError(err)
		}
		if built.Script != "" {
			if err := checkScript(built.Script); err != nil {
				return common.NewErrorf("DNS script: %v", err)
			}
		}
		if err := checkDNSQueryStrategies(built); err != nil {
			return err
		}
	}
	if parsed.Geodata != nil {
		if err := checkGeodata(parsed.Geodata); err != nil {
			return err
		}
	}
	if parsed.FakeDNS != nil {
		pools, err := parsed.FakeDNS.Build()
		if err != nil {
			return coreError(err)
		}
		for _, pool := range pools.GetPools() {
			if err := checkFakeDNSPool(pool.IpPool, pool.LruSize); err != nil {
				return common.NewErrorf("FakeDNS pool %s: %v", pool.IpPool, err)
			}
		}
	}
	return nil
}

// checkScript compiles a Lua script as the core does when it starts. Xray
// runs with its config in the bin folder, where it finds a relative path.
func checkScript(script string) error {
	path := script
	if !filepath.IsAbs(script) {
		if joined := filepath.Join(config.GetBinFolderPath(), script); fileExists(joined) {
			path = joined
		}
	}
	_, err := lua.Compile(path)
	return err
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

// checkDNSQueryStrategies refuses a DNS server whose query strategy leaves
// it no address family under the global one, such as "UseIPv6" under
// "UseIPv4": the core does not start with it.
func checkDNSQueryStrategies(config *dns.Config) error {
	ipv4, ipv6 := true, true
	switch config.QueryStrategy {
	case dns.QueryStrategy_USE_IP4:
		ipv6 = false
	case dns.QueryStrategy_USE_IP6:
		ipv4 = false
	}
	for _, server := range config.NameServer {
		v4, v6 := ipv4, ipv6
		switch server.QueryStrategy {
		case dns.QueryStrategy_USE_IP4:
			v6 = false
		case dns.QueryStrategy_USE_IP6:
			v4 = false
		}
		if !v4 && !v6 {
			address := ""
			if server.Address != nil && server.Address.Address != nil {
				address = server.Address.Address.AsAddress().String()
			}
			return common.NewErrorf(`DNS server %s: its "queryStrategy" leaves no address family under the global one`, address)
		}
	}
	return nil
}

// CheckRoutingRule builds one routing rule with Xray-core's config code. The
// rules are otherwise only built when the running Xray takes them, so with
// Xray stopped a rule it refuses was saved and kept it from starting.
func CheckRoutingRule(rule []byte) error {
	ensureGeodataAssetPath()
	router := &conf.RouterConfig{RuleList: []json.RawMessage{rule}}
	if err := buildSafely(func() error { _, err := router.Build(); return err }); err != nil {
		return coreError(err)
	}
	return nil
}

// checkFakeDNSPool applies the rule the core checks when it starts: the
// pool has to fit the addresses of its range.
func checkFakeDNSPool(ipPool string, size int64) error {
	_, ipRange, err := net.ParseCIDR(ipPool)
	if err != nil {
		return err
	}
	ones, bits := ipRange.Mask.Size()
	if math.Log2(float64(size)) >= float64(bits-ones) {
		return common.NewError(`"poolSize" is larger than the range holds`)
	}
	return nil
}

// checkGeodata applies the limits the core checks on scheduled geodata
// updates when it starts: at most 100 assets, each a .dat file, and a
// schedule no shorter than a minute.
func checkGeodata(geodata *conf.GeodataConfig) error {
	if geodata.Cron == nil || *geodata.Cron == "" {
		return nil
	}
	if len(geodata.Assets) > 100 {
		return common.NewError("geodata supports at most 100 assets")
	}
	for _, asset := range geodata.Assets {
		if !strings.EqualFold(filepath.Ext(asset.File), ".dat") {
			return common.NewErrorf("geodata asset %q: the file has to end in .dat", asset.File)
		}
	}
	schedule, err := cron.ParseStandard(*geodata.Cron)
	if err != nil {
		return coreError(err)
	}
	if interval, ok := schedule.(cron.ConstantDelaySchedule); ok && interval.Delay < time.Minute {
		return common.NewError("geodata updates have to be at least a minute apart")
	}
	return nil
}
