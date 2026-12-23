package xray

import (
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/kcp"
)

// Since v26.12.22 the core lists its transports in its main package, which the
// panel does not load. Its config code still looks mKCP up in that list, and
// panics when it is not there.
func init() {
	if _, ok := internet.Transports[kcp.ProtocolName]; ok {
		return
	}
	if internet.Transports == nil {
		internet.Transports = map[string]internet.Transport{}
	}
	internet.Transports[kcp.ProtocolName] = internet.Transport{NewConfig: kcp.NewConfig}
}
