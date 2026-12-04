package service

import (
	"sort"
	"sync"
	"time"

	"github.com/alireza0/x-ui/database/model"
	"github.com/alireza0/x-ui/iplimit"
	"github.com/alireza0/x-ui/logger"
	"github.com/alireza0/x-ui/xray"
)

var (
	onlineUsersMu      sync.RWMutex
	onlineUsers        []xray.OnlineUserInfo
	ipLimitMu          sync.RWMutex
	ipLimitClients     map[string]*IpLimitClientState
	blockedIPs         map[blockedKey]int64
	ipLimitFw          iplimit.Firewall
	ipBlockAfterRemove bool

	onlineActivityMu sync.Mutex
	onlineLastActive = map[string]time.Time{}
)

// onlineActivityWindow is how long a connected client stays online after its
// downlink was last seen. The core keeps a connection open long after a client
// left, so an open connection alone is not enough; but the traffic job zeroes
// the core's counters every 10 s, so the window has to outlast that interval or
// every active client drops out on the refresh that follows a reset.
const onlineActivityWindow = 20 * time.Second

type blockedKey struct {
	IP   string
	Port uint16
}

type IpLimitClientState struct {
	IpLimit uint16
	Port    uint16
	IPs     []string
	Allowed map[string]struct{}
}

type IpLimitClientUpdate struct {
	Email         string
	LimitIP       uint16
	Port          uint16
	ClientEnable  bool
	StatEnable    bool
	InboundEnable bool
	ResetIPs      bool
}

// ipLimitEnabled reports whether a usable firewall backend is installed. The
// store is initialised from the web server, so callers reachable before that
// (or from the CLI) can find ipLimitFw still nil.
func ipLimitEnabled() bool {
	return ipLimitFw != nil && ipLimitFw.Supported()
}

func cloneOnlineUsers(users []xray.OnlineUserInfo) []xray.OnlineUserInfo {
	if users == nil {
		return nil
	}
	result := make([]xray.OnlineUserInfo, len(users))
	for i, u := range users {
		result[i].Email = u.Email
		result[i].Active = u.Active
		result[i].IPs = make(map[string]int64, len(u.IPs))
		for ip, ts := range u.IPs {
			result[i].IPs[ip] = ts
		}
	}
	return result
}

func SetOnlineUsersCache(users []xray.OnlineUserInfo) {
	onlineUsersMu.Lock()
	onlineUsers = cloneOnlineUsers(users)
	onlineUsersMu.Unlock()
}

func GetOnlineUsersCache() []xray.OnlineUserInfo {
	onlineUsersMu.RLock()
	defer onlineUsersMu.RUnlock()
	return cloneOnlineUsers(onlineUsers)
}

func ClearOnlineUsersCache() {
	onlineActivityMu.Lock()
	onlineLastActive = map[string]time.Time{}
	onlineActivityMu.Unlock()
	SetOnlineUsersCache(nil)
}

// filterActiveOnlineUsers keeps the connected users whose downlink was seen
// within onlineActivityWindow of now, and forgets the rest.
func filterActiveOnlineUsers(users []xray.OnlineUserInfo, now time.Time) []xray.OnlineUserInfo {
	onlineActivityMu.Lock()
	defer onlineActivityMu.Unlock()

	lastActive := make(map[string]time.Time, len(users))
	result := make([]xray.OnlineUserInfo, 0, len(users))
	for _, user := range users {
		last, seen := onlineLastActive[user.Email]
		if user.Active {
			last, seen = now, true
		}
		if !seen || now.Sub(last) > onlineActivityWindow {
			continue
		}
		lastActive[user.Email] = last
		result = append(result, user)
	}
	onlineLastActive = lastActive
	return result
}

func InitOnlineStore(fw iplimit.Firewall, blockAfterRemove bool) error {
	ipLimitFw = fw
	ipBlockAfterRemove = blockAfterRemove
	ipLimitClients = make(map[string]*IpLimitClientState)
	blockedIPs = make(map[blockedKey]int64)

	var inboundService InboundService
	if err := RefreshIpLimitClients(&inboundService); err != nil {
		return err
	}
	return nil
}

func RefreshIpLimitClients(inboundService *InboundService) error {
	inbounds, err := inboundService.GetAllInbounds()
	if err != nil {
		return err
	}

	newMap := make(map[string]*IpLimitClientState)
	for _, inbound := range inbounds {
		if !inbound.Enable {
			continue
		}
		clients, err := inboundService.GetClients(inbound)
		if err != nil {
			continue
		}
		for _, client := range clients {
			if client.LimitIP <= 0 || !client.Enable {
				continue
			}
			if !isClientStatEnabled(inbound, client.Email) {
				continue
			}
			ipLimitMu.RLock()
			existingIPs, allowed := carryOverIPs(client.Email)
			ipLimitMu.RUnlock()
			newMap[client.Email] = &IpLimitClientState{
				IpLimit: client.LimitIP,
				Port:    uint16(inbound.Port),
				IPs:     existingIPs,
				Allowed: allowed,
			}
		}
	}

	ipLimitMu.Lock()
	ipLimitClients = newMap
	ipLimitMu.Unlock()
	return nil
}

// carryOverIPs copies the tracked IPs and the safe set of an existing client
// state. The safe set has to survive an inbound edit: rebuilding it from scratch
// would hand fresh slots to whichever IPs happen to be oldest, letting an IP
// that was blocked a moment ago back in until the next cron tick.
// Callers must hold ipLimitMu.
func carryOverIPs(email string) ([]string, map[string]struct{}) {
	old, ok := ipLimitClients[email]
	if !ok {
		return []string{}, make(map[string]struct{})
	}
	allowed := make(map[string]struct{}, len(old.Allowed))
	for ip := range old.Allowed {
		allowed[ip] = struct{}{}
	}
	return append([]string(nil), old.IPs...), allowed
}

func ipLimitUpdatesFromClients(inbound *model.Inbound, clients []model.Client) []IpLimitClientUpdate {
	updates := make([]IpLimitClientUpdate, 0, len(clients))
	for _, client := range clients {
		if client.Email == "" {
			continue
		}
		updates = append(updates, IpLimitClientUpdate{
			Email:         client.Email,
			LimitIP:       uint16(client.LimitIP),
			Port:          uint16(inbound.Port),
			ClientEnable:  client.Enable,
			StatEnable:    isClientStatEnabled(inbound, client.Email),
			InboundEnable: inbound.Enable,
		})
	}
	return updates
}

func ipLimitRemovedEmails(oldClients, newClients []model.Client) []string {
	newEmails := make(map[string]struct{}, len(newClients))
	for _, client := range newClients {
		if client.Email != "" {
			newEmails[client.Email] = struct{}{}
		}
	}
	removed := make([]string, 0)
	for _, client := range oldClients {
		if client.Email == "" {
			continue
		}
		if _, ok := newEmails[client.Email]; !ok {
			removed = append(removed, client.Email)
		}
	}
	return removed
}

func applyIpLimitMemoryChanges(updates []IpLimitClientUpdate, removeEmails []string) {
	ipLimitMu.Lock()
	defer ipLimitMu.Unlock()

	for _, email := range removeEmails {
		delete(ipLimitClients, email)
	}
	for _, update := range updates {
		if update.Email == "" {
			continue
		}
		if !update.InboundEnable || !update.ClientEnable || !update.StatEnable || update.LimitIP <= 0 {
			delete(ipLimitClients, update.Email)
			continue
		}
		existingIPs := []string{}
		allowed := make(map[string]struct{})
		if !update.ResetIPs {
			existingIPs, allowed = carryOverIPs(update.Email)
		}
		ipLimitClients[update.Email] = &IpLimitClientState{
			IpLimit: update.LimitIP,
			Port:    update.Port,
			IPs:     existingIPs,
			Allowed: allowed,
		}
	}
}

func (s *InboundService) syncIpLimitStore(updates []IpLimitClientUpdate, removeEmails []string) {
	if !ipLimitEnabled() {
		return
	}
	applyIpLimitMemoryChanges(updates, removeEmails)
}

func blockIPsForPort(ips []string, port uint16) {
	if len(ips) == 0 || !ipBlockAfterRemove || !ipLimitEnabled() {
		return
	}
	for _, ip := range ips {
		if err := ipLimitFw.Block(iplimit.BlockKey{IP: ip, Port: port}); err != nil {
			logger.Debug("block ip failed:", err)
		}
	}
}

func isClientStatEnabled(inbound *model.Inbound, email string) bool {
	for _, stat := range inbound.ClientStats {
		if stat.Email == email {
			return stat.Enable
		}
	}
	return true
}

func sortIPsByLastSeen(ips map[string]int64) []string {
	type ipSeen struct {
		ip string
		ts int64
	}
	list := make([]ipSeen, 0, len(ips))
	for ip, ts := range ips {
		list = append(list, ipSeen{ip: ip, ts: ts})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].ts == list[j].ts {
			return list[i].ip < list[j].ip
		}
		return list[i].ts < list[j].ts
	})
	result := make([]string, len(list))
	for i, item := range list {
		result[i] = item.ip
	}
	return result
}

func updateIpLimitOnlineIPs(onlineUsers []xray.OnlineUserInfo) {
	onlineMap := make(map[string]xray.OnlineUserInfo, len(onlineUsers))
	for _, user := range onlineUsers {
		onlineMap[user.Email] = user
	}

	ipLimitMu.Lock()
	defer ipLimitMu.Unlock()

	deadline := time.Now().Add(iplimit.BlockDuration).Unix()

	for email, state := range ipLimitClients {
		if state.Allowed == nil {
			state.Allowed = make(map[string]struct{})
		}
		info, online := onlineMap[email]
		if !online {
			state.IPs = nil
			for ip := range state.Allowed {
				delete(state.Allowed, ip)
			}
			continue
		}

		for ip := range state.Allowed {
			if _, ok := info.IPs[ip]; !ok {
				delete(state.Allowed, ip)
			}
		}

		limit := int(state.IpLimit)
		ordered := sortIPsByLastSeen(info.IPs)
		state.IPs = ordered

		// A carried-over safe set can outgrow a limit that was lowered since;
		// keep the slots of the IPs seen longest ago and release the rest.
		if len(state.Allowed) > limit {
			kept := 0
			for _, ip := range ordered {
				if _, ok := state.Allowed[ip]; !ok {
					continue
				}
				if kept < limit {
					kept++
					continue
				}
				delete(state.Allowed, ip)
			}
		}

		for _, ip := range ordered {
			if _, ok := state.Allowed[ip]; ok {
				continue // already within the safe set
			}
			if len(state.Allowed) < limit {
				state.Allowed[ip] = struct{}{} // reserve a safe slot
				continue
			}
			// Beyond the limit: block this IP on the client's inbound port.
			key := blockedKey{IP: ip, Port: state.Port}
			if _, exists := blockedIPs[key]; !exists {
				logger.Debug("blocked ip: ", ip, " for user:", email)
			}
			blockedIPs[key] = deadline
		}
	}
}

func ProcessIpLimitCron(onlineUsers []xray.OnlineUserInfo) {
	if !ipLimitEnabled() {
		return
	}
	updateIpLimitOnlineIPs(onlineUsers)
	reapplyBlocks()
}

func reapplyBlocks() {
	ipLimitMu.Lock()
	defer ipLimitMu.Unlock()
	now := time.Now().Unix()
	for key, deadline := range blockedIPs {
		if deadline <= now {
			delete(blockedIPs, key)
			continue
		}
		if err := ipLimitFw.Block(iplimit.BlockKey{IP: key.IP, Port: key.Port}); err != nil {
			logger.Debug("block ip limit failed:", err)
		}
	}
}
