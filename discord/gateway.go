package discord

import (
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/goccy/go-json"
	"github.com/krishnassh/discoself/types"
)

const (
	handshakeTimeout  = 30 * time.Second
	writeTimeout      = 10 * time.Second
	maxReconnectDelay = time.Minute
	eventQueueSize    = 1024
)

var errGatewayClosed = errors.New("gateway connection is closed")

type Gateway struct {
	CloseChan         chan struct{} // closed once the gateway shuts down for good
	Closed            bool
	Config            *types.Config
	Connection        *websocket.Conn
	GatewayURL        string
	Handlers          Handlers
	LastSeq           int
	Selfbot           *Selfbot
	SessionID         string
	ClientBuildNumber string
	superProperties   string // cached, super properties string to avoid re-encoding on every identify

	resumeURL string
	events    chan func()

	mu        sync.Mutex // protects WebSocket writes
	state     sync.Mutex // protects Closed, CloseChan, Connection, LastSeq, SessionID, resumeURL
	connectMu sync.Mutex // serializes Connect calls
}

// session is the state belonging to a single WebSocket connection.
type session struct {
	conn  *websocket.Conn
	done  chan struct{} // closed to stop the heartbeat of this connection
	acked atomic.Bool
	once  sync.Once
}

func (s *session) close() {
	s.once.Do(func() {
		close(s.done)
		s.conn.Close()
	})
}

func CreateGateway(selfbot *Selfbot, config *types.Config) *Gateway {
	return &Gateway{
		CloseChan:         make(chan struct{}),
		Selfbot:           selfbot,
		GatewayURL:        "wss://gateway.discord.gg/?encoding=json&v=" + config.ApiVersion,
		Config:            config,
		ClientBuildNumber: clientBuildNumber,
	}
}

// Connect performs the login handshake and returns once the READY event has
// been handled. Events are then processed in the background until Close is
// called or Discord rejects the session for good.
func (gateway *Gateway) Connect() error {
	gateway.connectMu.Lock()
	defer gateway.connectMu.Unlock()

	gateway.state.Lock()
	if gateway.Connection != nil && !gateway.Closed {
		gateway.state.Unlock()
		return errors.New("gateway is already connected")
	}
	gateway.Closed = false
	select {
	case <-gateway.CloseChan:
		gateway.CloseChan = make(chan struct{})
	default:
	}
	stop := gateway.CloseChan
	gateway.clearSessionLocked()
	gateway.state.Unlock()

	s, ready, err := gateway.open(stop)
	if err != nil {
		return err
	}

	events := make(chan func(), eventQueueSize)
	gateway.events = events

	for _, handler := range gateway.Handlers.OnReady {
		handler(ready)
	}

	go dispatch(events, stop)
	go gateway.run(s, stop)
	return nil
}

// dispatch runs handlers in order, away from the read loop, so that a slow
// handler does not stop heartbeat acknowledgements from being read.
func dispatch(events chan func(), stop chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case event := <-events:
			event()
		}
	}
}

func (gateway *Gateway) emit(stop chan struct{}, event func()) {
	select {
	case gateway.events <- event:
	case <-stop:
	}
}

// open dials the gateway and either identifies (waiting for READY) or resumes
// the previous session, in which case the returned ready data is nil.
func (gateway *Gateway) open(stop chan struct{}) (*session, *types.ReadyEventData, error) {
	gateway.state.Lock()
	url, resume := gateway.GatewayURL, gateway.canReconnect()
	if resume {
		url = gateway.resumeURL
	}
	gateway.state.Unlock()

	header := make(http.Header)
	header.Set("User-Agent", gateway.Config.UserAgent)

	conn, _, err := websocket.DefaultDialer.Dial(url, header)
	if err != nil {
		return nil, nil, err
	}

	s := &session{conn: conn, done: make(chan struct{})}
	s.acked.Store(true)

	gateway.state.Lock()
	if isClosed(stop) {
		gateway.state.Unlock()
		s.close()
		return nil, nil, errGatewayClosed
	}
	gateway.Connection = conn
	gateway.state.Unlock()

	ready, err := gateway.handshake(s, stop, resume)
	if err != nil {
		s.close()
		return nil, nil, err
	}
	return s, ready, nil
}

func (gateway *Gateway) handshake(s *session, stop chan struct{}, resume bool) (*types.ReadyEventData, error) {
	s.conn.SetReadDeadline(time.Now().Add(handshakeTimeout))

	interval, err := hello(s.conn)
	if err != nil {
		return nil, err
	}
	go gateway.heartbeatSender(s, interval)

	if resume {
		if err := gateway.resume(); err != nil {
			return nil, err
		}
		// Missed events and RESUMED are handled by the read loop.
		return nil, s.conn.SetReadDeadline(time.Time{})
	}

	if err := gateway.identify(); err != nil {
		return nil, err
	}

	for {
		_, msg, err := s.conn.ReadMessage()
		if err != nil {
			return nil, describeCloseError(err)
		}

		var event types.DefaultEvent
		if err := json.Unmarshal(msg, &event); err != nil {
			return nil, err
		}

		switch event.Op {
		case types.OpcodeHeartbeat:
			if err := gateway.sendHeartbeat(); err != nil {
				return nil, err
			}
		case types.OpcodeHeartbeatACK:
			s.acked.Store(true)
		case types.OpcodeInvalidSession:
			return nil, errors.New("gateway rejected the session")
		case types.OpcodeDispatch:
			gateway.setSeq(event.S)
			if event.T != types.EventNameReady {
				continue
			}
			var ready types.ReadyEvent
			if err := json.Unmarshal(msg, &ready); err != nil {
				return nil, err
			}
			gateway.ready(&ready.D)
			return &ready.D, s.conn.SetReadDeadline(time.Time{})
		default:
			return nil, fmt.Errorf("unexpected opcode %d during handshake", event.Op)
		}
	}
}

func hello(conn *websocket.Conn) (time.Duration, error) {
	_, msg, err := conn.ReadMessage()
	if err != nil {
		return 0, describeCloseError(err)
	}

	var resp types.HelloEvent
	if err = json.Unmarshal(msg, &resp); err != nil {
		return 0, err
	}

	if resp.Op != types.OpcodeHello {
		return 0, fmt.Errorf("unexpected opcode, expected %d, got %d", types.OpcodeHello, resp.Op)
	}
	if resp.D.HeartbeatInterval <= 0 {
		return 0, fmt.Errorf("invalid heartbeat interval %d", resp.D.HeartbeatInterval)
	}

	return time.Duration(resp.D.HeartbeatInterval) * time.Millisecond, nil
}

func (gateway *Gateway) ready(data *types.ReadyEventData) {
	gateway.Selfbot.User = data.User

	gateway.state.Lock()
	gateway.SessionID = data.SessionID
	gateway.resumeURL = resumeURL(data.ResumeGatewayURL, gateway.GatewayURL)
	gateway.state.Unlock()

	if gateway.superProperties == "" {
		gateway.superProperties = GenerateSuperProperties(gateway)
	}
}

// resumeURL adds the query parameters of the base URL, which Discord leaves
// out of resume_gateway_url.
func resumeURL(resume, base string) string {
	_, query, found := strings.Cut(base, "?")
	if resume == "" || !found {
		return resume
	}
	return strings.TrimRight(resume, "/") + "/?" + query
}

func (gateway *Gateway) identify() error {
	return gateway.sendJSON(types.IdentifyPayload{
		Op: types.OpcodeIdentify,
		D: types.IdentifyPayloadData{
			Token:        gateway.Selfbot.Token,
			Capabilities: gateway.Config.Capabilities,
			Properties:   superProperties(gateway),
			Presence: types.Presence{
				Status:     gateway.Config.Presence,
				Since:      0,
				Activities: []any{},
				Afk:        false,
			},
			Compress: false,
			ClientState: types.ClientState{
				GuildVersions:            types.GuildVersions{},
				HighestLastMessageID:     "0",
				ReadStateVersion:         0,
				UserGuildSettingsVersion: -1,
				UserSettingsVersion:      -1,
				PrivateChannelsVersion:   "0",
				APICodeVersion:           0,
			},
		},
	})
}

func (gateway *Gateway) resume() error {
	gateway.state.Lock()
	data := types.ResumePayloadData{
		Token:     gateway.Selfbot.Token,
		SessionID: gateway.SessionID,
		Seq:       gateway.LastSeq,
	}
	gateway.state.Unlock()

	return gateway.sendJSON(types.ResumePayload{Op: types.OpcodeResume, D: data})
}

// canReconnect reports whether the session can be resumed. The caller must hold state.
func (gateway *Gateway) canReconnect() bool {
	return gateway.SessionID != "" && gateway.LastSeq != 0 && gateway.resumeURL != ""
}

func (gateway *Gateway) clearSessionLocked() {
	gateway.SessionID = ""
	gateway.LastSeq = 0
	gateway.resumeURL = ""
}

func (gateway *Gateway) clearSession() {
	gateway.state.Lock()
	defer gateway.state.Unlock()
	gateway.clearSessionLocked()
}

func (gateway *Gateway) sessionID() string {
	gateway.state.Lock()
	defer gateway.state.Unlock()
	return gateway.SessionID
}

func (gateway *Gateway) setSeq(seq int) {
	if seq == 0 {
		return
	}
	gateway.state.Lock()
	defer gateway.state.Unlock()
	gateway.LastSeq = seq
}

func (gateway *Gateway) heartbeatSender(s *session, interval time.Duration) {
	// Discord asks for the first heartbeat to be sent after a random delay.
	timer := time.NewTimer(time.Duration(rand.Int63n(int64(interval))))
	defer timer.Stop()

	for {
		select {
		case <-timer.C:
			// No ACK since the last beat means the connection is dead.
			// Closing it makes the read loop reconnect.
			if !s.acked.Swap(false) {
				s.close()
				return
			}
			if err := gateway.sendHeartbeat(); err != nil {
				s.close()
				return
			}
			timer.Reset(interval)
		case <-s.done:
			return
		}
	}
}

func (gateway *Gateway) sendHeartbeat() error {
	// d is the last sequence number received, or null if there is none yet.
	var seq *int
	gateway.state.Lock()
	if gateway.LastSeq != 0 {
		last := gateway.LastSeq
		seq = &last
	}
	gateway.state.Unlock()

	return gateway.sendJSON(struct {
		Op int  `json:"op"`
		D  *int `json:"d"`
	}{types.OpcodeHeartbeat, seq})
}

func (gateway *Gateway) sendJSON(v any) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return gateway.sendMessage(payload)
}

func (gateway *Gateway) sendMessage(payload []byte) error {
	gateway.state.Lock()
	conn := gateway.Connection
	gateway.state.Unlock()

	if conn == nil {
		return errGatewayClosed
	}

	gateway.mu.Lock()
	defer gateway.mu.Unlock()

	conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	return conn.WriteMessage(websocket.TextMessage, payload)
}

// run reads events, reconnecting as needed, until the gateway is shut down.
func (gateway *Gateway) run(s *session, stop chan struct{}) {
	for {
		err := gateway.readLoop(s, stop)
		s.close()

		if isClosed(stop) {
			return
		}
		if isFatal(err) {
			fmt.Println("Gateway:", describeCloseError(err))
			gateway.shutdown(stop)
			return
		}
		if s = gateway.reconnect(stop); s == nil {
			return
		}
	}
}

func (gateway *Gateway) readLoop(s *session, stop chan struct{}) error {
	for {
		_, msg, err := s.conn.ReadMessage()
		if err != nil {
			var closeError *websocket.CloseError
			if errors.As(err, &closeError) {
				switch closeError.Code {
				// These codes mean the session cannot be resumed.
				case websocket.CloseNormalClosure, websocket.CloseGoingAway,
					types.CloseEventCodeInvalidSeq.Code, types.CloseEventCodeSessionTimed.Code:
					gateway.clearSession()
				}
			}
			return err
		}

		var event types.DefaultEvent
		if err := json.Unmarshal(msg, &event); err != nil {
			fmt.Println("Gateway: ignoring malformed message:", err)
			continue
		}
		gateway.setSeq(event.S)

		switch event.Op {
		case types.OpcodeDispatch:
			if err := gateway.callHandlers(stop, msg, event); err != nil {
				fmt.Printf("Gateway: ignoring %s event: %v\n", event.T, err)
			}
		case types.OpcodeHeartbeat:
			if err := gateway.sendHeartbeat(); err != nil {
				return err
			}
		case types.OpcodeHeartbeatACK:
			s.acked.Store(true)
		case types.OpcodeReconnect:
			return errors.New("gateway requested a reconnect")
		case types.OpcodeInvalidSession:
			// d says whether the session may still be resumed.
			if resumable, _ := event.D.(bool); !resumable {
				gateway.clearSession()
			}
			for _, handler := range gateway.Handlers.OnInvalidated {
				gateway.emit(stop, handler)
			}
			select {
			case <-time.After(time.Second + time.Duration(rand.Int63n(int64(4*time.Second)))):
			case <-stop:
			}
			return errors.New("gateway invalidated the session")
		}
	}
}

// reconnect retries with exponential backoff. It returns nil if the gateway was
// shut down in the meantime.
func (gateway *Gateway) reconnect(stop chan struct{}) *session {
	delay := time.Second
	for {
		if isClosed(stop) {
			return nil
		}

		s, ready, err := gateway.open(stop)
		if err == nil {
			if ready != nil {
				for _, handler := range gateway.Handlers.OnReady {
					gateway.emit(stop, func() { handler(ready) })
				}
			}
			for _, handler := range gateway.Handlers.OnReconnect {
				gateway.emit(stop, handler)
			}
			return s
		}

		if isFatal(err) {
			fmt.Println("Gateway:", err)
			gateway.shutdown(stop)
			return nil
		}

		select {
		case <-time.After(delay):
		case <-stop:
			return nil
		}
		delay = min(delay*2, maxReconnectDelay)
	}
}

func isClosed(stop chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

// isFatal reports whether Discord closed the connection with a code that makes
// reconnecting pointless, such as a bad token.
func isFatal(err error) bool {
	var closeError *websocket.CloseError
	if !errors.As(err, &closeError) {
		return false
	}
	event, ok := types.CloseEventCodes[closeError.Code]
	return ok && !event.Reconnect
}

func describeCloseError(err error) error {
	var closeError *websocket.CloseError
	if errors.As(err, &closeError) {
		if event, ok := types.CloseEventCodes[closeError.Code]; ok {
			return fmt.Errorf("gateway closed with code %d: %s - %s: %w", event.Code, event.Description, event.Explanation, err)
		}
	}
	return err
}

// emitEvent decodes the payload of a dispatch message and queues its handlers.
func emitEvent[T any](gateway *Gateway, stop chan struct{}, msg []byte, handlers []func(*T)) error {
	if len(handlers) == 0 {
		return nil
	}

	var event struct {
		D T `json:"d"`
	}
	if err := json.Unmarshal(msg, &event); err != nil {
		return err
	}

	for _, handler := range handlers {
		gateway.emit(stop, func() { handler(&event.D) })
	}
	return nil
}

func (gateway *Gateway) callHandlers(stop chan struct{}, msg []byte, event types.DefaultEvent) error {
	handlers := &gateway.Handlers

	switch event.T {
	case types.EventNameMessageCreate:
		return emitEvent(gateway, stop, msg, handlers.OnMessageCreate)
	case types.EventNameMessageUpdate:
		return emitEvent(gateway, stop, msg, handlers.OnMessageUpdate)
	case types.EventNameMessageDelete:
		return emitEvent(gateway, stop, msg, handlers.OnMessageDelete)
	case types.EventNameGuildMembersChunk:
		return emitEvent(gateway, stop, msg, handlers.OnGuildMembersChunk)
	case types.EventNameTypingStart:
		return emitEvent(gateway, stop, msg, handlers.OnTypingStart)
	case types.EventNamePresenceUpdate:
		return emitEvent(gateway, stop, msg, handlers.OnPresenceUpdate)
	}

	return nil
}

// shutdown closes the gateway if stop still identifies the current run.
func (gateway *Gateway) shutdown(stop chan struct{}) {
	gateway.state.Lock()
	current := gateway.CloseChan == stop
	gateway.state.Unlock()

	if current {
		gateway.Close()
	}
}

// Close disconnects the gateway and stops all reconnect attempts.
func (gateway *Gateway) Close() error {
	gateway.state.Lock()
	if gateway.Closed || gateway.Connection == nil {
		gateway.state.Unlock()
		return errors.New("gateway connection is already closed")
	}
	conn := gateway.Connection
	gateway.Closed = true
	gateway.Connection = nil
	close(gateway.CloseChan)
	gateway.clearSessionLocked()
	gateway.state.Unlock()

	// Best effort: the socket is closed even if the close frame cannot be sent.
	err := conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(writeTimeout))
	conn.Close()
	return err
}

func (gateway *Gateway) GetMembers(id string, ids []string) error {
	return gateway.sendJSON(types.DefaultEvent{
		Op: types.OpcodeRequestGuildMembers,
		D:  map[string]any{"guild_id": id, "presences": true, "user_ids": ids},
	})
}
