// Package transport connects source and target agents over authenticated gRPC.
package transport

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"proxmox-replicator/internal/replica"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const serviceName = "replication.v1.Replication"
const maxMessage = 96 << 20

type codec struct{}

func (codec) Name() string                          { return "replica-json" }
func (codec) Marshal(value any) ([]byte, error)     { return json.Marshal(value) }
func (codec) Unmarshal(raw []byte, value any) error { return json.Unmarshal(raw, value) }

func init() { encoding.RegisterCodec(codec{}) }

type reference struct {
	Relationship string
	ID           string
}
type putRequest struct {
	reference
	Index int
	Data  []byte
}
type headResponse struct{ ID string }
type purgeRequest struct {
	Relationship string
	Operation    string
	ExpectedHead string
}

type enrollment struct {
	Relationship string
	VM           int
}

type RecoveryConfig struct {
	AllowEnrollment bool
	PeerName        string
	VMs             map[string]int
	Storage         string
}

type handler struct {
	recovery     RecoveryConfig
	store        *replica.Store
	relationship string
	allowPurge   bool
}
type replicationService interface{ authorize(string) error }

func (h *handler) authorize(relationship string) error {
	_, err := h.authorization(relationship)
	return err
}

func (h *handler) authorization(relationship string) (int, error) {
	if relationship != "" {
		if h.relationship == "*" || slices.Contains(strings.Split(h.relationship, ","), relationship) {
			return 0, nil
		}
		if h.recovery.AllowEnrollment {
			vm, err := h.store.EnrolledVM(relationship)
			if err != nil {
				return 0, err
			}
			if vm != 0 {
				return vm, nil
			}
		}
	}
	return 0, status.Error(codes.PermissionDenied, "relationship denied")
}

func method[Request, Reply any](name string, operate func(*handler, *Request) (*Reply, error)) grpc.MethodDesc {
	return grpc.MethodDesc{
		MethodName: name,
		Handler: func(srv any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			req := new(Request)
			if err := decode(req); err != nil {
				return nil, status.Error(codes.InvalidArgument, "invalid message")
			}
			invoke := func(_ context.Context, input any) (any, error) {
				reply, err := operate(srv.(*handler), input.(*Request))
				if err != nil && status.Code(err) == codes.Unknown {
					return nil, status.Error(codes.FailedPrecondition, err.Error())
				}
				return reply, err
			}
			if interceptor == nil {
				return invoke(ctx, req)
			}
			return interceptor(ctx, req, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/" + serviceName + "/" + name}, invoke)
		},
	}
}

func NewServer(store *replica.Store, relationship string, config *tls.Config, allowPurge bool) *grpc.Server {
	return NewServerWithRecovery(store, relationship, config, allowPurge, RecoveryConfig{})
}

func NewServerWithRecovery(store *replica.Store, relationship string, config *tls.Config, allowPurge bool, recovery RecoveryConfig) *grpc.Server {
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(config)), grpc.MaxRecvMsgSize(maxMessage),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			isRecovery := false
			if identity, ok := peer.FromContext(ctx); ok {
				if connection, ok := identity.AuthInfo.(credentials.TLSInfo); ok && len(connection.State.PeerCertificates) > 0 {
					isRecovery = recovery.PeerName != "" && slices.Contains(connection.State.PeerCertificates[0].DNSNames, recovery.PeerName)
				}
			}
			control := info.FullMethod == "/"+serviceName+"/Recover" || info.FullMethod == "/"+serviceName+"/Enroll" || info.FullMethod == "/"+serviceName+"/Enrollment"
			if control != isRecovery {
				return nil, status.Error(codes.PermissionDenied, "recovery requires the separately authorized client certificate")
			}
			return next(ctx, req)
		}))
	server.RegisterService(&grpc.ServiceDesc{
		ServiceName: serviceName,
		HandlerType: (*replicationService)(nil),
		Methods: []grpc.MethodDesc{
			method("Head", func(h *handler, req *reference) (*headResponse, error) {
				if err := h.authorize(req.Relationship); err != nil {
					return nil, err
				}
				id, err := h.store.Head(req.Relationship)
				return &headResponse{ID: id}, err
			}),
			method("Enroll", func(h *handler, r *enrollment) (*struct{}, error) {
				if !h.recovery.AllowEnrollment {
					return nil, status.Error(codes.PermissionDenied, "receiver enrollment is disabled")
				}
				return &struct{}{}, h.store.Enroll(r.Relationship, r.VM, h.recovery.Storage, h.recovery.VMs)
			}),
			method("Enrollment", func(h *handler, r *enrollment) (*enrollment, error) {
				if !h.recovery.AllowEnrollment {
					return nil, status.Error(codes.PermissionDenied, "receiver enrollment is disabled")
				}
				vm, err := h.store.EnrolledVM(r.Relationship)
				if err != nil {
					return nil, err
				}
				if vm == 0 {
					vm = h.recovery.VMs[r.Relationship]
				}
				return &enrollment{Relationship: r.Relationship, VM: vm}, nil
			}),
			method("Recover", func(h *handler, r *replica.RecoveryRequest) (*recoveryResult, error) {
				if err := h.authorize(r.Relationship); err != nil {
					return nil, err
				}
				vm := h.recovery.VMs[r.Relationship]
				if vm == 0 && h.recovery.AllowEnrollment {
					enrolled, err := h.store.EnrolledVM(r.Relationship)
					if err != nil {
						return nil, err
					}
					vm = enrolled
				}
				if h.relationship == "*" || vm == 0 || vm != r.VM {
					return nil, status.Error(codes.PermissionDenied, "destination VM is outside the receiver recovery mapping")
				}
				err := h.store.Recover(*r, h.recovery.Storage, h.recovery.VMs[r.Relationship] == 0)
				var testFailure *replica.TestRecoveryFailure
				if r.Mode == "test" && errors.As(err, &testFailure) {
					return &recoveryResult{TestCompleted: true, TestFailure: testFailure.Error()}, nil
				}
				return &recoveryResult{TestCompleted: r.Mode == "test" && err == nil}, err
			}),
			method("Purge", func(h *handler, req *purgeRequest) (*struct{}, error) {
				if err := h.authorize(req.Relationship); err != nil && !h.store.HasPurgeReceipt(req.Relationship, req.Operation) {
					return nil, err
				}
				if !h.allowPurge || h.relationship == "*" {
					return nil, status.Error(codes.PermissionDenied, "receiver purge is disabled")
				}
				err := h.store.Purge(req.Relationship, req.Operation, req.ExpectedHead)
				if errors.Is(err, replica.ErrPurgeHeadChanged) {
					return nil, status.Error(codes.Aborted, err.Error())
				}
				return &struct{}{}, err
			}),
			method("Begin", func(h *handler, req *replica.Manifest) (*replica.Status, error) {
				vm, err := h.authorization(req.Relationship)
				if err != nil {
					return nil, err
				}
				result, err := h.store.Begin(*req, vm)
				return &result, err
			}),
			method("Put", func(h *handler, req *putRequest) (*struct{}, error) {
				vm, err := h.authorization(req.Relationship)
				if err != nil {
					return nil, err
				}
				return &struct{}{}, h.store.Put(req.Relationship, req.ID, req.Index, req.Data, vm)
			}),
			method("Commit", func(h *handler, req *reference) (*struct{}, error) {
				vm, err := h.authorization(req.Relationship)
				if err != nil {
					return nil, err
				}
				return &struct{}{}, h.store.Commit(req.Relationship, req.ID, vm)
			}),
		},
	}, &handler{store: store, relationship: relationship, allowPurge: allowPurge, recovery: recovery})
	return server
}

type Client struct{ connection *grpc.ClientConn }

func Dial(address string, config *tls.Config) (*Client, error) {
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(credentials.NewTLS(config)),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(codec{}), grpc.UseCompressor(gzip.Name), grpc.MaxCallSendMsgSize(maxMessage)))
	if err != nil {
		return nil, err
	}
	return &Client{connection: connection}, nil
}

func (c *Client) Head(ctx context.Context, relationship string) (string, error) {
	var result headResponse
	if err := c.call(ctx, "Head", &reference{Relationship: relationship}, &result); err != nil {
		return "", err
	}
	return result.ID, nil
}

func (c *Client) Enroll(ctx context.Context, relationship string, vm int) error {
	return c.call(ctx, "Enroll", &enrollment{Relationship: relationship, VM: vm}, &struct{}{})
}

func (c *Client) Enrollment(ctx context.Context, relationship string) (int, error) {
	var result enrollment
	if err := c.call(ctx, "Enrollment", &enrollment{Relationship: relationship}, &result); err != nil {
		return 0, err
	}
	return result.VM, nil
}

func (c *Client) Recover(ctx context.Context, request replica.RecoveryRequest) error {
	return c.call(ctx, "Recover", &request, &struct{}{})
}

type recoveryResult struct {
	TestCompleted bool
	TestFailure   string
}

func (c *Client) TestRecovery(ctx context.Context, request replica.RecoveryRequest) (string, error) {
	request.Mode = "test"
	var result recoveryResult
	if err := c.call(ctx, "Recover", &request, &result); err != nil {
		return "", err
	}
	if !result.TestCompleted {
		return "", fmt.Errorf("receiver did not confirm test completion")
	}
	return result.TestFailure, nil
}

func (c *Client) Purge(ctx context.Context, relationship, operation, expectedHead string) error {
	return c.call(ctx, "Purge", &purgeRequest{Relationship: relationship, Operation: operation, ExpectedHead: expectedHead}, &struct{}{})
}

func (c *Client) Close() error { return c.connection.Close() }

func (c *Client) call(ctx context.Context, method string, input, output any) error {
	return c.connection.Invoke(ctx, "/"+serviceName+"/"+method, input, output)
}

// Sync resumes an identical manifest at the target's durable checkpoint.
func (c *Client) Sync(ctx context.Context, manifest replica.Manifest, source io.ReaderAt) (string, error) {
	var staging replica.Status
	if err := c.call(ctx, "Begin", &manifest, &staging); err != nil {
		return "", err
	}
	if staging.ID != manifest.ID() || staging.Next < 0 || staging.Next > len(manifest.Chunks) ||
		(staging.Committed && staging.Next != len(manifest.Chunks)) {
		return "", fmt.Errorf("invalid target checkpoint")
	}
	if staging.Committed {
		return staging.ID, nil
	}
	ref := reference{Relationship: manifest.Relationship, ID: staging.ID}
	buffer := make([]byte, replica.ChunkSize)
	for i := staging.Next; i < len(manifest.Chunks); i++ {
		chunk := manifest.Chunks[i]
		var data []byte
		if !chunk.Zero {
			data = buffer[:chunk.Length]
			if _, err := io.ReadFull(io.NewSectionReader(source, chunk.Offset, int64(chunk.Length)), data); err != nil {
				return "", err
			}
		}
		if err := c.call(ctx, "Put", &putRequest{reference: ref, Index: i, Data: data}, &struct{}{}); err != nil {
			return "", err
		}
	}
	if err := c.call(ctx, "Commit", &ref, &struct{}{}); err != nil {
		return "", err
	}
	return staging.ID, nil
}
