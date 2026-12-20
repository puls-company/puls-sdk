package puls

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/puls-company/puls-sdk/go/internal/gate"
	"github.com/puls-company/puls-sdk/go/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

const (
	maxEndpointBytes = 2048
	maxWireMsgBytes  = 2 << 20
	maxConnections   = 16
)

// Config configures one authenticated gRPC connection to a Puls Computer node.
type Config struct {
	// Endpoint is either a hostname (e.g. "puls.example.com", "127.0.0.1") or an
	// HTTP(S) origin (e.g. "https://puls.example.com:7447", "http://127.0.0.1:7447").
	Endpoint string
	// Port optionally overrides the destination port. When omitted, TLS defaults
	// to "443" and loopback plaintext defaults to "80".
	Port string
	// Credential is the bearer token or API macaroon attached to every RPC.
	Credential string
	// Insecure disables TLS for loopback development endpoints only.
	Insecure bool
	// TLS optionally customizes TLS verification (for example custom root CAs).
	// Ignored when Insecure is true. MinVersion is raised to TLS 1.2 if unset.
	TLS *tls.Config
	// Batch tunes transparent concurrent Emit coalescing. Zero selects defaults.
	Batch BatchConfig
	// DisableBatch sends every Emit on its own unary RPC instead of coalescing.
	DisableBatch bool
	// Connections sets the number of independent gRPC connections opened to the
	// node so batch shards and reads spread HTTP/2 framing across sockets. Zero
	// or 1 opens a single connection; at most 16 are allowed.
	Connections int
}

// BatchConfig tunes transparent client-side Emit micro-batching.
// Zero fields select tuned defaults.
type BatchConfig struct {
	MaxBatch    int
	MaxWait     time.Duration
	MaxInFlight int
	MaxPending  int
}

// Option customizes a Conn constructed via New from an existing gRPC connection.
type Option func(*connOptions)

type connOptions struct {
	batch        BatchConfig
	disableBatch bool
	extraConns   []grpc.ClientConnInterface
	defaultAuth  string
}

// WithBatching configures adaptive Emit micro-batching parameters.
func WithBatching(cfg BatchConfig) Option {
	return func(o *connOptions) {
		o.disableBatch = false
		o.batch = cfg
	}
}

// WithoutBatching forces every Subject.Emit call onto unary Emit RPCs.
func WithoutBatching() Option {
	return func(o *connOptions) {
		o.disableBatch = true
	}
}

// WithConnections supplies additional gRPC connections so stripe-aligned batch
// shards spread HTTP/2 framing and TCP socket locks across independent sockets.
func WithConnections(conns ...grpc.ClientConnInterface) Option {
	return func(o *connOptions) {
		for _, cc := range conns {
			if cc != nil {
				o.extraConns = append(o.extraConns, cc)
			}
		}
	}
}

// WithCredential configures a default bearer token attached to Subject calls on
// a Conn created via New without allocating outgoing metadata per Emit.
// Per-call authorization metadata attached to ctx takes precedence when present.
func WithCredential(token string) Option {
	return func(o *connOptions) {
		if token == "" {
			o.defaultAuth = ""

			return
		}

		o.defaultAuth = "Bearer " + token
	}
}

// Connect creates an authenticated connection to a Puls Computer node.
// TLS with system trust and hostname verification is enabled by default;
// plaintext is restricted to loopback hosts. Call Close when finished.
func Connect(ctx context.Context, cfg Config) (*Conn, error) {
	if ctx == nil {
		return nil, newError("connect", ReasonInvalidInput, "context is required")
	}

	if err := ctx.Err(); err != nil {
		return nil, contextError("connect", err, OutcomeNone)
	}

	target, err := resolveTarget(cfg)
	if err != nil {
		return nil, err
	}

	if !validCredential(cfg.Credential) {
		return nil, newError("connect", ReasonInvalidInput, "invalid credential")
	}

	if cfg.Connections < 0 || cfg.Connections > maxConnections {
		return nil, newError("connect", ReasonInvalidInput, "invalid connection count")
	}

	transport := insecure.NewCredentials()
	if target.secure {
		var tlsCfg *tls.Config
		if cfg.TLS != nil {
			tlsCfg = cfg.TLS.Clone()
		} else {
			tlsCfg = &tls.Config{}
		}

		if tlsCfg.MinVersion < tls.VersionTLS12 {
			tlsCfg.MinVersion = tls.VersionTLS12
		}

		if tlsCfg.ServerName == "" {
			tlsCfg.ServerName = target.host
		}

		transport = credentials.NewTLS(tlsCfg)
	}

	addr := "passthrough:///" + net.JoinHostPort(target.host, target.port)
	dialOpts := []grpc.DialOption{
		grpc.WithNoProxy(),
		grpc.WithDisableServiceConfig(),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxWireMsgBytes),
			grpc.MaxCallSendMsgSize(maxWireMsgBytes),
		),
		grpc.WithKeepaliveParams(
			keepalive.ClientParameters{
				Time:                30 * time.Second,
				Timeout:             10 * time.Second,
				PermitWithoutStream: false,
			},
		),
		grpc.WithInitialWindowSize(4 << 20),
		grpc.WithInitialConnWindowSize(16 << 20),
		grpc.WithWriteBufferSize(256 << 10),
		grpc.WithReadBufferSize(256 << 10),
		grpc.WithTransportCredentials(transport),
		grpc.WithPerRPCCredentials(
			bearer{
				token:  cfg.Credential,
				secure: target.secure,
			},
		),
	}

	connCount := max(1, cfg.Connections)
	conns := make([]*grpc.ClientConn, 0, connCount)
	for range connCount {
		cc, err := grpc.NewClient(addr, dialOpts...)
		if err != nil {
			for _, prev := range conns {
				_ = prev.Close()
			}

			return nil, newError("connect", ReasonUnavailable, "failed to configure gRPC client")
		}

		conns = append(conns, cc)
	}

	var opts []Option
	if cfg.DisableBatch {
		opts = append(opts, WithoutBatching())
	} else {
		opts = append(opts, WithBatching(cfg.Batch))
	}

	if len(conns) > 1 {
		extra := make([]grpc.ClientConnInterface, len(conns)-1)
		for i := 1; i < len(conns); i++ {
			extra[i-1] = conns[i]
		}

		opts = append(opts, WithConnections(extra...))
	}

	return newConn(conns[0], true, opts...), nil
}

// New wraps an existing caller-owned gRPC connection. Closing the returned Conn
// closes pooled EmitStreams and timers without closing cc.
func New(cc grpc.ClientConnInterface, opts ...Option) *Conn {
	return newConn(cc, false, opts...)
}

// newConn builds one Conn around cc and initializes its auto-ID prefix and batcher.
func newConn(cc grpc.ClientConnInterface, ownsConn bool, opts ...Option) *Conn {
	var cfg connOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	pending := cfg.batch.MaxPending
	if pending <= 0 {
		pending = defaultMaxPending
	}

	if cc == nil {
		return &Conn{
			permits:  gate.NewLimiter(pending),
			idPrefix: newIDPrefix(),
		}
	}

	auth := callAuth{
		defaultHeader: cfg.defaultAuth,
		perRPC:        ownsConn,
	}
	rpc := proto.NewSubjectsClient(cc)
	rpcs := make([]proto.SubjectsClient, 1, 1+len(cfg.extraConns))
	rpcs[0] = rpc
	for _, extra := range cfg.extraConns {
		rpcs = append(rpcs, proto.NewSubjectsClient(extra))
	}

	var batcher *emitBatcher
	if !cfg.disableBatch {
		batcher = newEmitBatcher(rpcs, cfg.batch, auth)
	}

	var owned []*grpc.ClientConn
	if ownsConn {
		if raw, ok := cc.(*grpc.ClientConn); ok && raw != nil {
			owned = append(owned, raw)
		}

		for _, extra := range cfg.extraConns {
			if raw, ok := extra.(*grpc.ClientConn); ok && raw != nil {
				owned = append(owned, raw)
			}
		}
	}

	return &Conn{
		rpc:      rpc,
		rpcs:     rpcs,
		owned:    owned,
		auth:     auth,
		permits:  gate.NewLimiter(pending),
		batcher:  batcher,
		idPrefix: newIDPrefix(),
	}
}

type dialTarget struct {
	host   string
	port   string
	secure bool
}

// resolveTarget validates Config.Endpoint, Config.Port, and Config.Insecure
// without echoing caller input in error messages.
func resolveTarget(cfg Config) (dialTarget, error) {
	if cfg.Endpoint == "" {
		return dialTarget{}, newError("connect", ReasonInvalidInput, "endpoint is required")
	}

	if len(cfg.Endpoint) > maxEndpointBytes || !utf8.ValidString(cfg.Endpoint) {
		return dialTarget{}, newError("connect", ReasonInvalidInput, "invalid endpoint")
	}

	var host, port string
	secure := !cfg.Insecure
	if strings.Contains(cfg.Endpoint, "://") {
		u, err := url.Parse(cfg.Endpoint)
		if err != nil ||
			u.Hostname() == "" ||
			u.User != nil ||
			u.RawQuery != "" ||
			u.ForceQuery ||
			strings.Contains(cfg.Endpoint, "#") ||
			u.Path != "" ||
			u.RawPath != "" ||
			u.Opaque != "" ||
			(u.Scheme != "https" && u.Scheme != "http") {
			return dialTarget{}, newError("connect", ReasonInvalidInput, "invalid endpoint origin")
		}

		if u.Scheme == "http" {
			secure = false
		} else if cfg.Insecure {
			return dialTarget{}, newError("connect", ReasonInvalidInput,
				"insecure mode conflicts with https endpoint",
			)
		}

		host = u.Hostname()
		port = u.Port()
		if cfg.Port != "" {
			if port != "" && port != cfg.Port {
				return dialTarget{}, newError("connect", ReasonInvalidInput,
					"conflicting port in endpoint and Port field",
				)
			}

			port = cfg.Port
		}
	} else {
		if !validHostInput(cfg.Endpoint) {
			return dialTarget{}, newError("connect", ReasonInvalidInput,
				"invalid endpoint hostname",
			)
		}

		host = cfg.Endpoint
		if strings.HasPrefix(host, "[") || strings.HasSuffix(host, "]") {
			if !strings.HasPrefix(host, "[") || !strings.HasSuffix(host, "]") {
				return dialTarget{}, newError("connect", ReasonInvalidInput,
					"invalid endpoint hostname",
				)
			}

			host = host[1 : len(host)-1]
			if net.ParseIP(host) == nil {
				return dialTarget{}, newError("connect", ReasonInvalidInput,
					"invalid endpoint hostname",
				)
			}
		}

		if host == "" || strings.ContainsAny(host, "[]") {
			return dialTarget{}, newError("connect", ReasonInvalidInput,
				"invalid endpoint hostname",
			)
		}

		// Reject bare host:port unless it is a valid IPv6 literal.
		if strings.Contains(host, ":") && net.ParseIP(host) == nil {
			return dialTarget{}, newError("connect", ReasonInvalidInput,
				"specify port via Config.Port or an origin URL",
			)
		}

		port = cfg.Port
	}

	if !secure && !loopbackHost(host) {
		return dialTarget{}, newError("connect", ReasonInvalidInput,
			"plaintext is allowed only for loopback development",
		)
	}

	if port == "" {
		if secure {
			port = "443"
		} else {
			port = "80"
		}
	}

	if !validPort(port) {
		return dialTarget{}, newError("connect", ReasonInvalidInput, "invalid port")
	}

	return dialTarget{
		host:   host,
		port:   port,
		secure: secure,
	}, nil
}

// validHostInput accepts printable ASCII hostname or bracketed IPv6 tokens
// without whitespace, control bytes, or URL delimiters.
func validHostInput(raw string) bool {
	for i := range len(raw) {
		c := raw[i]
		if c < 33 ||
			c > 126 ||
			c == '/' ||
			c == '?' ||
			c == '#' ||
			c == '@' ||
			c == '\\' {
			return false
		}
	}

	return true
}

// loopbackHost reports whether host is localhost (case-insensitive) or a loopback IP.
func loopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}

	ip := net.ParseIP(host)

	return ip != nil && ip.IsLoopback()
}

// validPort checks that port is a canonical decimal TCP port number in 1..65535.
func validPort(port string) bool {
	if len(port) == 0 ||
		len(port) > 5 ||
		port[0] < '1' ||
		port[0] > '9' {
		return false
	}

	for i := 1; i < len(port); i++ {
		if port[i] < '0' || port[i] > '9' {
			return false
		}
	}

	n, err := strconv.Atoi(port)

	return err == nil && n >= 1 && n <= 65535
}

// validCredential accepts printable, non-whitespace credentials without echoing them.
func validCredential(token string) bool {
	if len(token) == 0 || len(token) > 16<<10 {
		return false
	}

	for i := range len(token) {
		if token[i] < 33 || token[i] > 126 {
			return false
		}
	}

	return true
}

// newIDPrefix generates a process- and connection-unique lowercase code prefix
// ("e_<24hex>_") for auto-generated Emit retry IDs.
func newIDPrefix() string {
	var raw [12]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic("puls: entropy unavailable: " + err.Error())
	}

	return "e_" + hex.EncodeToString(raw[:]) + "_"
}

type bearer struct {
	token  string
	secure bool
}

// GetRequestMetadata supplies the credential to the configured origin only.
func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + b.token}, nil
}

// RequireTransportSecurity forbids downgrading a remote credential.
func (b bearer) RequireTransportSecurity() bool {
	return b.secure
}
