package xray

import (
	"context"
	"encoding/json"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/alireza0/x-ui/config"
	"github.com/alireza0/x-ui/logger"
	"github.com/alireza0/x-ui/util/common"

	"github.com/xtls/xray-core/app/proxyman/command"
	routingcommand "github.com/xtls/xray-core/app/router/command"
	statsService "github.com/xtls/xray-core/app/stats/command"
	"github.com/xtls/xray-core/common/platform"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/infra/conf"
	hysteriaAccount "github.com/xtls/xray-core/proxy/hysteria/account"
	"github.com/xtls/xray-core/proxy/masque"
	"github.com/xtls/xray-core/proxy/shadowsocks"
	"github.com/xtls/xray-core/proxy/shadowsocks_2022"
	"github.com/xtls/xray-core/proxy/trojan"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vmess"
	"github.com/xtls/xray-core/proxy/wireguard"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// queryTimeout bounds what is asked of the core, and the adding and removing of
// an inbound, while a database transaction is open.
const queryTimeout = 3 * time.Second

type XrayAPI struct {
	HandlerServiceClient *command.HandlerServiceClient
	RoutingServiceClient *routingcommand.RoutingServiceClient
	StatsServiceClient   *statsService.StatsServiceClient
	grpcClient           *grpc.ClientConn
	isConnected          bool
}

func (x *XrayAPI) Init(apiAddr string) (err error) {
	if apiAddr == "" {
		return common.NewError("xray api port wrong:", apiAddr)
	}
	x.grpcClient, err = grpc.NewClient(apiAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	x.isConnected = true

	hsClient := command.NewHandlerServiceClient(x.grpcClient)
	rsClient := routingcommand.NewRoutingServiceClient(x.grpcClient)
	ssClient := statsService.NewStatsServiceClient(x.grpcClient)

	x.HandlerServiceClient = &hsClient
	x.RoutingServiceClient = &rsClient
	x.StatsServiceClient = &ssClient

	return
}

func (x *XrayAPI) Close() {
	if x.grpcClient != nil {
		x.grpcClient.Close()
		x.grpcClient = nil
	}
	x.HandlerServiceClient = nil
	x.RoutingServiceClient = nil
	x.StatsServiceClient = nil
	x.isConnected = false
}

func ensureGeodataAssetPath() {
	binPath := config.GetBinFolderPath()
	if binPath != "" {
		os.Setenv(platform.AssetLocation, binPath)
	}
}

func (x *XrayAPI) AddRule(ruleJSON []byte, shouldAppend bool) error {
	if x.RoutingServiceClient == nil {
		return common.NewError("routing api is not initialized")
	}
	ensureGeodataAssetPath()
	rc := &conf.RouterConfig{RuleList: []json.RawMessage{ruleJSON}}
	built, err := rc.Build()
	if err != nil {
		logger.Debug("Failed to build routing rule:", err)
		return err
	}
	if len(built.Rule) == 0 {
		return common.NewError("empty routing rule")
	}
	client := *x.RoutingServiceClient
	_, err = client.AddRule(context.Background(), &routingcommand.AddRuleRequest{
		Config:       serial.ToTypedMessage(built),
		ShouldAppend: shouldAppend,
	})
	return err
}

func (x *XrayAPI) DelRule(ruleTag string) error {
	if x.RoutingServiceClient == nil {
		return common.NewError("routing api is not initialized")
	}
	client := *x.RoutingServiceClient
	_, err := client.RemoveRule(context.Background(), &routingcommand.RemoveRuleRequest{
		RuleTag: ruleTag,
	})
	return err
}

func (x *XrayAPI) AddInbound(inbound []byte) error {
	client := *x.HandlerServiceClient

	conf := new(conf.InboundDetourConfig)
	err := json.Unmarshal(inbound, conf)
	if err != nil {
		logger.Debug("Failed to unmarshal inbound:", err)
		return err
	}
	config, err := conf.Build()
	if err != nil {
		logger.Debug("Failed to build inbound Detur:", err)
		return err
	}
	inboundConfig := command.AddInboundRequest{Inbound: config}

	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
	defer cancel()
	_, err = client.AddInbound(ctx, &inboundConfig)

	return err
}

func (x *XrayAPI) DelInbound(tag string) error {
	client := *x.HandlerServiceClient
	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
	defer cancel()
	_, err := client.RemoveInbound(ctx, &command.RemoveInboundRequest{
		Tag: tag,
	})
	return err
}

// HasInbound reports whether the core runs an inbound with this tag.
func (x *XrayAPI) HasInbound(tag string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
	defer cancel()
	resp, err := (*x.HandlerServiceClient).ListInbounds(ctx, &command.ListInboundsRequest{IsOnlyTags: true})
	if err != nil {
		return false, err
	}
	for _, inbound := range resp.GetInbounds() {
		if inbound.GetTag() == tag {
			return true, nil
		}
	}
	return false, nil
}

// HasUser reports whether the core has a user with this email on the inbound.
func (x *XrayAPI) HasUser(inboundTag string, email string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
	defer cancel()
	resp, err := (*x.HandlerServiceClient).GetInboundUsers(ctx, &command.GetInboundUserRequest{Tag: inboundTag, Email: email})
	if err != nil {
		return false, err
	}
	// for a user it does not have, the core answers with an empty one
	for _, user := range resp.GetUsers() {
		if strings.EqualFold(user.GetEmail(), email) {
			return true, nil
		}
	}
	return false, nil
}

func (x *XrayAPI) AddOutbound(outbound []byte) error {
	client := *x.HandlerServiceClient

	conf := new(conf.OutboundDetourConfig)
	err := json.Unmarshal(outbound, conf)
	if err != nil {
		logger.Debug("Failed to unmarshal outbound:", err)
		return err
	}
	config, err := conf.Build()
	if err != nil {
		logger.Debug("Failed to build outbound:", err)
		return err
	}
	outboundConfig := command.AddOutboundRequest{Outbound: config}

	_, err = client.AddOutbound(context.Background(), &outboundConfig)
	return err
}

func (x *XrayAPI) DelOutbound(tag string) error {
	client := *x.HandlerServiceClient
	_, err := client.RemoveOutbound(context.Background(), &command.RemoveOutboundRequest{
		Tag: tag,
	})
	return err
}

func (x *XrayAPI) HasOutbound(tag string) (bool, error) {
	if x.HandlerServiceClient == nil {
		return false, common.NewError("handler api is not initialized")
	}
	client := *x.HandlerServiceClient
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()

	resp, err := client.ListOutbounds(ctx, &command.ListOutboundsRequest{})
	if err != nil {
		return false, err
	}
	for _, outbound := range resp.GetOutbounds() {
		if outbound.GetTag() == tag {
			return true, nil
		}
	}
	return false, nil
}

func (x *XrayAPI) AddUser(Protocol string, inboundTag string, user map[string]interface{}) error {
	account, err := userAccount(Protocol, user)
	if err != nil || account == nil {
		return err
	}

	client := *x.HandlerServiceClient

	_, err = client.AlterInbound(context.Background(), &command.AlterInboundRequest{
		Tag: inboundTag,
		Operation: serial.ToTypedMessage(&command.AddUserOperation{
			User: &protocol.User{
				Email:   userString(user, "email"),
				Account: account,
			},
		}),
	})
	return err
}

// userAccount builds the account Xray-core attaches to a user added at runtime;
// nil means the protocol cannot take users through the API.
func userAccount(Protocol string, user map[string]interface{}) (*serial.TypedMessage, error) {
	var account *serial.TypedMessage
	switch Protocol {
	case "vmess":
		account = serial.ToTypedMessage(&vmess.Account{
			Id: userString(user, "id"),
		})
	case "vless":
		flow := userString(user, "flow")
		if flow == "xtls-rprx-vision-udp443" {
			flow = "xtls-rprx-vision"
		}
		vlessAccount := &vless.Account{
			Id:   userString(user, "id"),
			Flow: flow,
		}
		// Add testseed if provided
		if testseedVal, ok := user["testseed"]; ok {
			if testseedArr, ok := testseedVal.([]interface{}); ok && len(testseedArr) >= 4 {
				testseed := make([]uint32, len(testseedArr))
				for i, v := range testseedArr {
					if num, ok := v.(float64); ok {
						testseed[i] = uint32(num)
					}
				}
				vlessAccount.Testseed = testseed
			} else if testseedArr, ok := testseedVal.([]uint32); ok && len(testseedArr) >= 4 {
				vlessAccount.Testseed = testseedArr
			}
		}
		// Add testpre if provided (for outbound, but can be in user for compatibility)
		if testpreVal, ok := user["testpre"]; ok {
			if testpre, ok := testpreVal.(float64); ok && testpre > 0 {
				vlessAccount.Testpre = uint32(testpre)
			} else if testpre, ok := testpreVal.(uint32); ok && testpre > 0 {
				vlessAccount.Testpre = testpre
			}
		}
		if reverse, ok := user["reverse"]; ok && reverse != nil {
			// built as the config builds it, sniffing included
			raw, err := json.Marshal(reverse)
			if err != nil {
				return nil, err
			}
			config := new(conf.VLessReverseConfig)
			if err := json.Unmarshal(raw, config); err != nil {
				return nil, err
			}
			if config.Tag != "" {
				built, err := config.Build()
				if err != nil {
					return nil, err
				}
				vlessAccount.Reverse = built
			}
		}
		account = serial.ToTypedMessage(vlessAccount)
	case "trojan":
		account = serial.ToTypedMessage(&trojan.Account{
			Password: userString(user, "password"),
		})
	case "shadowsocks":
		var ssCipherType shadowsocks.CipherType
		switch userString(user, "cipher") {
		case "aes-128-gcm":
			ssCipherType = shadowsocks.CipherType_AES_128_GCM
		case "aes-256-gcm":
			ssCipherType = shadowsocks.CipherType_AES_256_GCM
		case "chacha20-poly1305", "chacha20-ietf-poly1305":
			ssCipherType = shadowsocks.CipherType_CHACHA20_POLY1305
		case "xchacha20-poly1305", "xchacha20-ietf-poly1305":
			ssCipherType = shadowsocks.CipherType_XCHACHA20_POLY1305
		default:
			ssCipherType = shadowsocks.CipherType_UNKNOWN
		}

		if ssCipherType != shadowsocks.CipherType_UNKNOWN {
			account = serial.ToTypedMessage(&shadowsocks.Account{
				Password:   userString(user, "password"),
				CipherType: ssCipherType,
			})
		} else {
			account = serial.ToTypedMessage(&shadowsocks_2022.Account{
				Key: userString(user, "password"),
			})
		}
	case "hysteria":
		account = serial.ToTypedMessage(&hysteriaAccount.Account{
			Auth: userString(user, "auth"),
		})
	case "masque":
		account = serial.ToTypedMessage(&masque.Account{
			Password: userString(user, "pass"),
		})
	case "wireguard":
		peer, err := wireguardPeerConfig(user)
		if err != nil {
			return nil, err
		}
		account = serial.ToTypedMessage(peer)
	default:
		return nil, nil
	}
	return account, nil
}

// wireguardPeerConfig turns a panel client entry into the peer config Xray
// expects. The panel stores keys base64 while the core wants them hex, and the
// server matches an incoming address against a peer's allowed IPs, so a peer
// without them could never be attributed to a user.
// userString reads a string from a user map, or "" when it is missing:
// the maps come from stored settings, where any key may be absent.
func userString(user map[string]interface{}, key string) string {
	value, _ := user[key].(string)
	return value
}

func wireguardPeerConfig(user map[string]interface{}) (*wireguard.PeerConfig, error) {
	publicKey, _ := user["publicKey"].(string)
	if publicKey == "" {
		return nil, common.NewError("wireguard peer without public key")
	}
	peer := &wireguard.PeerConfig{}

	var err error
	peer.PublicKey, err = conf.ParseWireGuardKey(publicKey)
	if err != nil {
		return nil, err
	}

	if preSharedKey, _ := user["preSharedKey"].(string); preSharedKey != "" {
		peer.PreSharedKey, err = conf.ParseWireGuardKey(preSharedKey)
		if err != nil {
			return nil, err
		}
	}

	allowedIPs := toStringSlice(user["allowedIPs"])
	if len(allowedIPs) == 0 {
		return nil, common.NewError("wireguard peer without allowed IPs")
	}
	peer.AllowedIps = allowedIPs

	if keepAlive := toUint32(user["keepAlive"]); keepAlive != 0 {
		peer.KeepAlive = strconv.FormatUint(uint64(keepAlive), 10)
	}

	return peer, nil
}

// The peer map reaches AddUser either built from a model.Client (typed fields)
// or straight out of an inbound's decoded JSON settings (where every list is
// []interface{} and every number a float64), so both shapes have to be read.
func toStringSlice(value interface{}) []string {
	switch typed := value.(type) {
	case []string:
		return typed
	case []interface{}:
		result := make([]string, 0, len(typed))
		for _, item := range typed {
			if str, ok := item.(string); ok && str != "" {
				result = append(result, str)
			}
		}
		return result
	default:
		return nil
	}
}

func toUint32(value interface{}) uint32 {
	switch typed := value.(type) {
	case uint32:
		return typed
	case int:
		if typed > 0 {
			return uint32(typed)
		}
	case int64:
		if typed > 0 {
			return uint32(typed)
		}
	case float64:
		if typed > 0 {
			return uint32(typed)
		}
	case json.Number:
		if parsed, err := typed.Int64(); err == nil && parsed > 0 {
			return uint32(parsed)
		}
	case string:
		if parsed, err := strconv.ParseUint(typed, 10, 32); err == nil {
			return uint32(parsed)
		}
	}
	return 0
}

func (x *XrayAPI) RemoveUser(inboundTag string, email string) error {
	client := *x.HandlerServiceClient
	_, err := client.AlterInbound(context.Background(), &command.AlterInboundRequest{
		Tag: inboundTag,
		Operation: serial.ToTypedMessage(&command.RemoveUserOperation{
			Email: email,
		}),
	})
	return err
}

func (x *XrayAPI) GetUserOnlineIpList(email string) (map[string]int64, error) {
	if x.StatsServiceClient == nil {
		return nil, common.NewError("xray api is not initialized")
	}
	client := *x.StatsServiceClient
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()

	resp, err := client.GetStatsOnlineIpList(ctx, &statsService.GetStatsRequest{
		Name: "user>>>" + email + ">>>online",
	})
	if err != nil {
		return nil, err
	}
	return resp.GetIps(), nil
}

type OnlineUserInfo struct {
	Email string           `json:"email"`
	IPs   map[string]int64 `json:"ips"`
	// Active reports downlink since the traffic job last reset the core's
	// counters: a zero says nothing about a user just after a reset.
	Active bool `json:"-"`
}

func userStatToOnlineUserInfo(user *statsService.UserStat) OnlineUserInfo {
	info := OnlineUserInfo{
		Email: user.GetEmail(),
		IPs:   map[string]int64{},
	}
	for _, entry := range user.GetIps() {
		if entry.GetIp() != "" {
			info.IPs[entry.GetIp()] = entry.GetLastSeen()
		}
	}
	info.Active = user.GetTraffic().GetDownlink() > 0
	return info
}

func (x *XrayAPI) GetUsersOnlineInfo() ([]OnlineUserInfo, error) {
	if x.StatsServiceClient == nil {
		return nil, common.NewError("xray api is not initialized")
	}
	client := *x.StatsServiceClient
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()

	resp, err := client.GetUsersStats(ctx, &statsService.GetUsersStatsRequest{
		IncludeTraffic: true,
		Reset_:         false,
	})
	if err != nil {
		return nil, err
	}

	result := make([]OnlineUserInfo, 0)
	for _, user := range resp.GetUsers() {
		if user.GetEmail() == "" {
			continue
		}
		result = append(result, userStatToOnlineUserInfo(user))
	}
	return result, nil
}

func (x *XrayAPI) GetTraffic(reset bool) ([]*Traffic, []*ClientTraffic, error) {
	if x.grpcClient == nil {
		return nil, nil, common.NewError("xray api is not initialized")
	}
	trafficRegex := regexp.MustCompile("(inbound|outbound)>>>([^>]+)>>>traffic>>>(downlink|uplink)")
	ClientTrafficRegex := regexp.MustCompile("(user)>>>([^>]+)>>>traffic>>>(downlink|uplink)")

	client := *x.StatsServiceClient
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()
	request := &statsService.QueryStatsRequest{
		Reset_: reset,
	}
	resp, err := client.QueryStats(ctx, request)
	if err != nil {
		return nil, nil, err
	}
	tagTrafficMap := map[string]*Traffic{}
	emailTrafficMap := map[string]*ClientTraffic{}

	clientTraffics := make([]*ClientTraffic, 0)
	traffics := make([]*Traffic, 0)
	for _, stat := range resp.GetStat() {
		matchs := trafficRegex.FindStringSubmatch(stat.Name)
		if len(matchs) < 3 {

			matchs := ClientTrafficRegex.FindStringSubmatch(stat.Name)
			if len(matchs) < 3 {
				continue
			} else {

				isUser := matchs[1] == "user"
				email := matchs[2]
				isDown := matchs[3] == "downlink"
				if !isUser {
					continue
				}
				traffic, ok := emailTrafficMap[email]
				if !ok {
					traffic = &ClientTraffic{
						Email: email,
					}
					emailTrafficMap[email] = traffic
					clientTraffics = append(clientTraffics, traffic)
				}
				if isDown {
					traffic.Down = stat.Value
				} else {
					traffic.Up = stat.Value
				}

			}
			continue
		}
		isInbound := matchs[1] == "inbound"
		tag := matchs[2]
		isDown := matchs[3] == "downlink"
		if tag == "api" {
			continue
		}
		traffic, ok := tagTrafficMap[tag]
		if !ok {
			traffic = &Traffic{
				IsInbound: isInbound,
				Tag:       tag,
			}
			tagTrafficMap[tag] = traffic
			traffics = append(traffics, traffic)
		}
		if isDown {
			traffic.Down = stat.Value
		} else {
			traffic.Up = stat.Value
		}
	}

	return traffics, clientTraffics, nil
}
