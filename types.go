package arctic

import (
	"crypto/tls"
	"encoding/gob"
	"errors"
	"net"
	"net/netip"
	"reflect"
	"sync"
	"time"
)

var (
	ErrTLSUnsupportedForUDP       error           = errors.New("arctic: TLS is not supported for UDP")
	ErrTLSCertificatePairRequired error           = errors.New("arctic: TLS certificate and key files must both be provided")
	ErrTLSConfigRequiresTLS       error           = errors.New("arctic: TLSConfig requires TLS to be enabled for TCP")
	ErrTLSFlagTCPOnly             error           = errors.New("arctic: the TLS flag is only supported for TCP; use a wss:// address for WebSockets")
	ErrProtocolUnsupported        error           = errors.New("arctic: protocol is not supported")
	ErrClientNotConnected         error           = errors.New("arctic: client is not connected")
	ErrServerAlreadyListening     error           = errors.New("arctic: server is already listening")
	ErrEndpointInUse              error           = errors.New("arctic: endpoint is already in use")
	ErrSidecarAlreadyAttached     error           = errors.New("arctic: websocket sidecar is already attached")
	ErrMessageTooLarge            error           = errors.New("arctic: message exceeds configured buffer size")
	ErrMetadataInvalid            error           = errors.New("arctic: metadata is invalid")
	ErrGobTypeInvalid             error           = errors.New("arctic: gob message type must be a struct")
	ErrGobTypeNotRegistered       error           = errors.New("arctic: gob message type is not registered")
	ErrGobTypeRegistrationFailed  error           = errors.New("arctic: gob message type registration failed")
	gobTypes                      gobTypeRegistry = gobTypeRegistry{
		registered: map[reflect.Type]struct{}{},
	}
)

const (
	ProtocolTCP       Protocol = "tcp"
	ProtocolUDP       Protocol = "udp"
	ProtocolWebSocket Protocol = "websocket"
)

type (
	Protocol string

	ClientConfig struct {
		ServerAddress string
		Protocol      Protocol
		// TLS enables TLS for TCP. WebSocket clients select TLS with a wss:// address.
		TLS bool
		// TLSConfig customizes TLS verification or client-certificate settings.
		TLSConfig      *tls.Config
		BufferSize     int
		Timeout        time.Duration
		UnsafeZeroCopy bool
		Metadata       map[string]any
	}

	ServerConfig struct {
		BindAddress string
		Protocol    Protocol
		// CertFile and KeyFile enable TLS when both paths are set. They are unsupported with UDP.
		CertFile       string
		KeyFile        string
		BufferSize     int
		Timeout        time.Duration
		UnsafeZeroCopy bool
	}

	WebSocketServerConfig struct {
		BindAddress string
		Path        string
		// CertFile and KeyFile enable TLS when both paths are set.
		CertFile       string
		KeyFile        string
		OriginPatterns []string
		Timeout        time.Duration
	}

	MessageHandler func(message []byte)
	ClientHandler  func(client *ServerClient)
	CloseHandler   func()
	ErrorHandler   func(err error)
	Middleware     func(ctx *MessageContext, next Next) (err error)
	Next           func(ctx *MessageContext) (err error)

	MessageContext struct {
		Client  *Client
		Message []byte
	}

	Client struct {
		conn        net.Conn
		udpConn     *net.UDPConn
		udpAddr     *net.UDPAddr
		udpAddrPort udpClientKey
		config      ClientConfig
		metadata    map[string]any
		onMessage   MessageHandler
		onClose     CloseHandler
		onError     ErrorHandler
		middleware  []Middleware
		mutex       sync.RWMutex
		writeMutex  sync.Mutex
		writeBuffer []byte
		udpWriter   *sync.Mutex
		closeOnce   sync.Once
		closeHook   func()
		ownsConn    bool
		done        chan struct{}
	}

	ServerClient struct {
		id int
		*Client
	}

	Server struct {
		listener            net.Listener
		udpConn             *net.UDPConn
		udpConns            []*net.UDPConn
		config              ServerConfig
		clientIDAccumulator int
		clients             map[int]*ServerClient
		udpClients          map[udpClientKey]*ServerClient
		onClient            ClientHandler
		onClose             CloseHandler
		onError             ErrorHandler
		mutex               sync.RWMutex
		udpWriter           sync.Mutex
		closeOnce           sync.Once
		done                chan struct{}
		webSocketSidecars   []*WebSocketServer
		listening           bool
		listenErr           error
	}

	WebSocketServer struct {
		config   WebSocketServerConfig
		server   any
		listener net.Listener
		parent   *Server
		release  func()
		mutex    sync.RWMutex
	}

	GobMessageHandler[MessageType any] func(MessageType)
	GobClientHandler[MessageType any]  func(*GobServerClient[MessageType])
	GobMiddleware[MessageType any]     func(*GobMessageContext[MessageType], GobNext[MessageType]) error
	GobNext[MessageType any]           func(*GobMessageContext[MessageType]) error

	GobMessageContext[MessageType any] struct {
		Client  *GobClient[MessageType]
		Message MessageType
	}

	GobClient[MessageType any] struct {
		*Client
		encoder       *gob.Encoder
		decoder       *gob.Decoder
		udpGobEncoder *gobDatagramEncoder
		onMessage     GobMessageHandler[MessageType]
		middleware    []GobMiddleware[MessageType]
		mutex         sync.RWMutex
		udpGobMutex   sync.Mutex
	}

	GobServerClient[MessageType any] struct {
		id int
		*GobClient[MessageType]
	}

	GobServer[MessageType any] struct {
		*Server
		gobClients map[int]*GobServerClient[MessageType]
		onClient   GobClientHandler[MessageType]
		mutex      sync.RWMutex
	}

	ContractFactory[ContractType any] func(*ContractPeer) ContractType

	ContractClient[ContractType any] struct {
		*Client
		Contract ContractType
	}

	ContractServerClient[ContractType any] struct {
		*ServerClient
		Contract ContractType
	}

	ContractServer[ContractType any] struct {
		*Server
		factory  ContractFactory[ContractType]
		onClient func(*ContractServerClient[ContractType])
		mutex    sync.RWMutex
	}

	gobTypeRegistry struct {
		mutex      sync.RWMutex
		registered map[reflect.Type]struct{}
	}

	gobDatagramChunk struct {
		start int
	}

	gobDatagramWriter struct {
		data   []byte
		chunks []gobDatagramChunk
	}

	gobDatagramEncoder struct {
		encoder *gob.Encoder
		writer  gobDatagramWriter
		// Cached descriptors keep UDP datagrams self-contained without rebuilding type metadata.
		descriptorPrefix []byte
		sendBuffer       []byte
	}

	udpClientKey = netip.AddrPort
)
