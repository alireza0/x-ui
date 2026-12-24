package service

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"

	"github.com/alireza0/x-ui/xray"

	"github.com/xtls/xray-core/app/proxyman/command"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/core/configpb"
	"google.golang.org/grpc"
)

// fakeCore answers the panel's calls like a running core: it knows its inbounds
// and their users, and notes what is changed.
type fakeCore struct {
	command.UnimplementedHandlerServiceServer
	mu       sync.Mutex
	inbounds map[string][]string // tag to emails
	refuse   error               // the answer to the removal of an inbound, if set
	noAdd    error               // the answer to the adding of an inbound, if set
	changes  []string
	noUser   error // the answer to the adding of a user, if set
	noList   error // the answer to the question for the inbounds, if set
	lists    int   // how often the inbounds were asked for
}

// startFakeCore puts a fake core in the place of the running one.
func startFakeCore(t *testing.T, inbounds map[string][]string) *fakeCore {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeCore{inbounds: inbounds}
	server := grpc.NewServer()
	command.RegisterHandlerServiceServer(server, fake)
	go server.Serve(listener)
	running := p
	p = xray.NewProcess(&xray.Config{API: xray.APIConfig{Listen: listener.Addr().String()}})
	t.Cleanup(func() {
		p = running
		server.Stop()
	})
	return fake
}

// took returns the changes made since the last call.
func (f *fakeCore) took() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	changes := f.changes
	f.changes = nil
	return changes
}

func (f *fakeCore) users(tag string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.inbounds[tag])
}

func (f *fakeCore) has(tag, email string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Contains(f.inbounds[tag], email)
}

func (f *fakeCore) ListInbounds(context.Context, *command.ListInboundsRequest) (*command.ListInboundsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lists++
	if f.noList != nil {
		return nil, f.noList
	}
	response := &command.ListInboundsResponse{}
	for tag := range f.inbounds {
		response.Inbounds = append(response.Inbounds, &configpb.InboundHandlerConfig{Tag: tag})
	}
	return response, nil
}

func (f *fakeCore) GetInboundUsers(_ context.Context, request *command.GetInboundUserRequest) (*command.GetInboundUserResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	emails, ok := f.inbounds[request.Tag]
	if !ok {
		return nil, errors.New("failed to get handler: " + request.Tag)
	}
	if !slices.Contains(emails, request.Email) {
		return &command.GetInboundUserResponse{Users: []*protocol.User{nil}}, nil // as the core does
	}
	return &command.GetInboundUserResponse{Users: []*protocol.User{{Email: request.Email}}}, nil
}

func (f *fakeCore) AddInbound(_ context.Context, request *command.AddInboundRequest) (*command.AddInboundResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.noAdd != nil {
		return nil, f.noAdd
	}
	f.changes = append(f.changes, "add "+request.Inbound.Tag)
	emails := []string{}
	if settings, err := request.Inbound.ProxySettings.GetInstance(); err == nil {
		if vless, ok := settings.(interface{ GetUsers() []*protocol.User }); ok {
			for _, user := range vless.GetUsers() {
				emails = append(emails, user.Email)
			}
		}
	}
	f.inbounds[request.Inbound.Tag] = emails
	return &command.AddInboundResponse{}, nil
}

func (f *fakeCore) RemoveInbound(_ context.Context, request *command.RemoveInboundRequest) (*command.RemoveInboundResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.refuse != nil {
		return nil, f.refuse
	}
	if _, ok := f.inbounds[request.Tag]; !ok {
		return nil, common.ErrNoClue
	}
	f.changes = append(f.changes, "remove "+request.Tag)
	delete(f.inbounds, request.Tag)
	return &command.RemoveInboundResponse{}, nil
}

func (f *fakeCore) AlterInbound(_ context.Context, request *command.AlterInboundRequest) (*command.AlterInboundResponse, error) {
	operation, err := request.Operation.GetInstance()
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	emails, ok := f.inbounds[request.Tag]
	if !ok {
		return nil, errors.New("failed to get handler: " + request.Tag)
	}
	switch operation := operation.(type) {
	case *command.AddUserOperation:
		if f.noUser != nil {
			return nil, f.noUser
		}
		f.changes = append(f.changes, "add "+operation.User.Email)
		f.inbounds[request.Tag] = append(emails, operation.User.Email)
	case *command.RemoveUserOperation:
		at := slices.Index(emails, operation.Email)
		if at < 0 {
			return nil, errors.New("User " + operation.Email + " not found.")
		}
		f.changes = append(f.changes, "remove "+operation.Email)
		f.inbounds[request.Tag] = slices.Delete(emails, at, at+1)
	}
	return &command.AlterInboundResponse{}, nil
}
