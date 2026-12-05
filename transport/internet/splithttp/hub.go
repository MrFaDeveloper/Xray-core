package splithttp

import (
	"bytes"
	"context"
	"crypto/rand"
	gotls "crypto/tls"
	"encoding/base64"
	"encoding/json"
	stderrors "errors"
	"io"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apernet/quic-go"
	"github.com/apernet/quic-go/http3"
	goreality "github.com/xtls/reality"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/platform"
	http_proto "github.com/xtls/xray-core/common/protocol/http"
	"github.com/xtls/xray-core/common/routepresence"
	"github.com/xtls/xray-core/common/signal/done"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/hysteria/congestion"
	"github.com/xtls/xray-core/transport/internet/hysteria/congestion/bbr"
	"github.com/xtls/xray-core/transport/internet/reality"
	"github.com/xtls/xray-core/transport/internet/tls"
)

var packetUpInlinePrefix = platform.NewEnvFlag("xray.xhttp.packetup.inline.prefix").GetValueAsInt(0) == 1

type requestHandler struct {
	config         *Config
	host           string
	path           string
	ln             *Listener
	sessionMu      *sync.Mutex
	sessions       sync.Map
	localAddr      net.Addr
	socketSettings *internet.SocketConfig
	shapingPolicy  *downloadShapePolicy
}

type httpSession struct {
	uploadQueue      *uploadQueue
	routes           routeState
	handshakeExpired atomic.Bool
	// for as long as the GET request is not opened by the client, this will be
	// open ("undone"), and the session may be expired within a certain TTL.
	// after the client connects, this becomes "done" and the session lives as
	// long as the GET request.
	isFullyConnected *done.Instance
	expiry           *time.Timer
}

func (h *requestHandler) upsertSession(sessionId string) *httpSession {
	// fast path
	currentSessionAny, ok := h.sessions.Load(sessionId)
	if ok {
		return currentSessionAny.(*httpSession)
	}

	// slow path
	h.sessionMu.Lock()
	defer h.sessionMu.Unlock()

	currentSessionAny, ok = h.sessions.Load(sessionId)
	if ok {
		return currentSessionAny.(*httpSession)
	}

	s := &httpSession{
		uploadQueue:      NewUploadQueue(h.ln.config.GetNormalizedScMaxBufferedPosts()),
		isFullyConnected: done.New(),
	}

	// Reap the session if the client never opens the download request.
	// A runtime timer instead of two parked goroutines per session keeps
	// short-lived connections cheap.
	s.expiry = time.AfterFunc(30*time.Second, func() {
		// Creation publishes the session and its timer under the same lock.
		h.sessionMu.Lock()
		expired := !s.isFullyConnected.Done() && h.sessions.CompareAndDelete(sessionId, s)
		h.sessionMu.Unlock()
		if expired {
			s.uploadQueue.Close()
		}
	})
	h.sessions.Store(sessionId, s)

	return s
}

// headerUplinkChunks returns the positional uplink chunks carried in the
// headers "<key>-0", "<key>-1", ... up to the first missing index. Building
// the name by hand keeps this off fmt's reflection path, which used to run
// once per chunk of every POST.
func headerUplinkChunks(request *http.Request, key string) []string {
	var chunks []string
	for i := 0; ; i++ {
		chunk := request.Header.Get(key + "-" + strconv.Itoa(i))
		if chunk == "" {
			break
		}
		chunks = append(chunks, chunk)
	}
	return chunks
}

// cookieUplinkChunks returns the positional uplink chunks carried in the
// cookies "<key>_0", "<key>_1", ... up to the first missing index. Reading one
// cookie by name re-parses every Cookie header on each call, which is
// quadratic in the number of chunks, so the jar is parsed once.
func cookieUplinkChunks(request *http.Request, key string) []string {
	values := make(map[string]string, 4)
	for _, c := range request.Cookies() {
		if _, exists := values[c.Name]; !exists { // the first cookie of a name wins
			values[c.Name] = c.Value
		}
	}
	var chunks []string
	for i := 0; ; i++ {
		value, ok := values[key+"_"+strconv.Itoa(i)]
		if !ok {
			break
		}
		chunks = append(chunks, value)
	}
	return chunks
}

func (h *requestHandler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if len(h.host) > 0 && !internet.IsValidHTTPHost(request.Host, h.host) {
		errors.LogInfo(context.Background(), "failed to validate host, request:", request.Host, ", config:", h.host)
		writer.WriteHeader(http.StatusNotFound)
		return
	}

	if !strings.HasPrefix(request.URL.Path, h.path) {
		errors.LogInfo(context.Background(), "failed to validate path, request:", request.URL.Path, ", config:", h.path)
		writer.WriteHeader(http.StatusNotFound)
		return
	}

	h.config.WriteResponseHeader(writer, request.Method, request.Header)
	length := int(h.config.GetNormalizedXPaddingBytes().rand())
	config := XPaddingConfig{Length: length}

	if h.config.XPaddingObfsMode {
		config.Placement = XPaddingPlacement{
			Placement: h.config.XPaddingPlacement,
			Key:       h.config.XPaddingKey,
			Header:    h.config.XPaddingHeader,
		}
		config.Method = PaddingMethod(h.config.XPaddingMethod)
	} else {
		config.Placement = XPaddingPlacement{
			Placement: PlacementHeader,
			Header:    "X-Padding",
		}
	}

	h.config.ApplyXPaddingToResponse(writer, config)

	// A real CORS preflight always carries Access-Control-Request-Method. An OPTIONS request without it is an
	// uplink request (uplinkHTTPMethod: "OPTIONS") and must go through the normal handling below.
	if request.Method == "OPTIONS" && request.Header.Get("Access-Control-Request-Method") != "" {
		writer.WriteHeader(http.StatusOK)
		return
	}

	/*
		clientVer := []int{0, 0, 0}
		x_version := strings.Split(request.URL.Query().Get("x_version"), ".")
		for j := 0; j < 3 && len(x_version) > j; j++ {
			clientVer[j], _ = strconv.Atoi(x_version[j])
		}
	*/

	validRange := h.config.GetNormalizedXPaddingBytes()
	paddingValue, paddingPlacement := h.config.ExtractXPaddingFromRequest(request, h.config.XPaddingObfsMode)

	if !h.config.IsPaddingValid(paddingValue, validRange.From, validRange.To, PaddingMethod(h.config.XPaddingMethod)) {
		errors.LogInfo(context.Background(), "invalid padding ("+paddingPlacement+") length:", int32(len(paddingValue)))
		writer.WriteHeader(http.StatusBadRequest)
		return
	}
	obfsPaddingAccepted := h.config.XPaddingObfsMode && paddingValue != ""

	sessionId, seqStr := h.config.ExtractMetaFromRequest(request, h.path)

	if sessionId == "" && h.config.Mode != "" && h.config.Mode != "auto" && h.config.Mode != "stream-one" && h.config.Mode != "stream-up" {
		errors.LogInfo(context.Background(), "stream-one mode is not allowed")
		writer.WriteHeader(http.StatusBadRequest)
		return
	}

	var remoteAddr net.Addr
	var err error
	remoteAddr, err = net.ResolveTCPAddr("tcp", request.RemoteAddr)
	if err != nil {
		remoteAddr = &net.TCPAddr{
			IP:   []byte{0, 0, 0, 0},
			Port: 0,
		}
	}
	route := routepresence.TrustedProxyRoute(remoteAddr, request.Header.Values("X-DropConnect-Route"),
		request.Header.Values("X-DropConnect-Route-Auth"))
	if request.ProtoMajor == 3 {
		remoteAddr = &net.UDPAddr{
			IP:   remoteAddr.(*net.TCPAddr).IP,
			Port: remoteAddr.(*net.TCPAddr).Port,
		}
	}
	var trustedXFF []string
	if h.socketSettings != nil {
		trustedXFF = h.socketSettings.TrustedXForwardedFor
	}
	remoteAddr = http_proto.ApplyTrustedXForwardedFor(request.Header, trustedXFF, remoteAddr)

	var currentSession *httpSession
	if sessionId != "" {
		currentSession = h.upsertSession(sessionId)
		releaseRoute := currentSession.routes.acquire(route)
		defer releaseRoute()
	}
	scMaxEachPostBytes := int(h.ln.config.GetNormalizedScMaxEachPostBytes().To)
	isUplinkRequest := false

	switch request.Method {
	case "GET":
		isUplinkRequest = seqStr != ""
	default:
		isUplinkRequest = true
	}

	uplinkDataKey := h.config.UplinkDataKey

	if isUplinkRequest && sessionId != "" { // stream-up, packet-up
		if seqStr == "" {
			if h.config.Mode != "" && h.config.Mode != "auto" && h.config.Mode != "stream-up" {
				errors.LogInfo(context.Background(), "stream-up mode is not allowed")
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
			// The POST remains readable while response padding is written.
			if request.ProtoMajor == 1 {
				controller := http.NewResponseController(writer)
				if err := controller.EnableFullDuplex(); err != nil && !stderrors.Is(err, http.ErrNotSupported) {
					errors.LogDebugInner(request.Context(), err, "failed to enable XHTTP stream-up full duplex")
				}
			}
			httpSC := &httpServerConn{
				Instance:       done.New(),
				Reader:         request.Body,
				ResponseWriter: writer,
			}
			err = currentSession.uploadQueue.Push(Packet{
				Reader: httpSC,
			})
			if err != nil {
				errors.LogInfoInner(context.Background(), err, "failed to upload (PushReader)")
				writer.WriteHeader(http.StatusConflict)
			} else {
				writer.Header().Set("X-Accel-Buffering", "no")
				writer.Header().Set("Cache-Control", "no-store")
				writer.WriteHeader(http.StatusOK)
				scStreamUpServerSecs := h.config.GetNormalizedScStreamUpServerSecs()
				hasLegacyRefererCompatMarker := request.Header.Get("Referer") != ""
				if (hasLegacyRefererCompatMarker || obfsPaddingAccepted) && scStreamUpServerSecs.To > 0 {
					go httpSC.writeUploadPadding(request.Context().Done(), h.config.GetNormalizedXPaddingBytes(), scStreamUpServerSecs)
				}
				select {
				case <-request.Context().Done():
				case <-httpSC.Wait():
				}
			}
			if currentSession.handshakeExpired.Load() {
				// Stop net/http from waiting for the rest of an unfinished upload.
				_ = http.NewResponseController(writer).SetReadDeadline(time.Now())
			}
			httpSC.Close()
			return
		}

		if h.config.Mode != "" && h.config.Mode != "auto" && h.config.Mode != "packet-up" {
			errors.LogInfo(context.Background(), "packet-up mode is not allowed")
			writer.WriteHeader(http.StatusBadRequest)
			return
		}

		dataPlacement := h.config.GetNormalizedUplinkDataPlacement()
		var headerPayload []byte
		if dataPlacement == PlacementAuto || dataPlacement == PlacementHeader {
			headerPayloadEncoded := strings.Join(headerUplinkChunks(request, uplinkDataKey), "")
			headerPayload, err = base64.RawURLEncoding.DecodeString(headerPayloadEncoded)
			if err != nil {
				errors.LogInfo(context.Background(), "Invalid base64 in header's payload: ", err.Error())
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
		}

		var cookiePayload []byte
		if dataPlacement == PlacementAuto || dataPlacement == PlacementCookie {
			cookiePayloadEncoded := strings.Join(cookieUplinkChunks(request, uplinkDataKey), "")
			cookiePayload, err = base64.RawURLEncoding.DecodeString(cookiePayloadEncoded)
			if err != nil {
				errors.LogInfo(context.Background(), "Invalid base64 in cookies' payload: ", err.Error())
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
		}

		var bodyPayload, inlinePayload []byte
		if dataPlacement == PlacementAuto || dataPlacement == PlacementBody {
			var readErr error
			if request.ContentLength > int64(scMaxEachPostBytes) {
				errors.LogInfo(context.Background(), "Too large upload. scMaxEachPostBytes is set to ", scMaxEachPostBytes, "but request size exceed it. Adjust scMaxEachPostBytes on the server to be at least as large as client.")
				writer.WriteHeader(http.StatusRequestEntityTooLarge)
				return
			}
			if request.ContentLength > 0 {
				bodyLen := int(request.ContentLength)
				prefixLen := 0
				if packetUpInlinePrefix && dataPlacement == PlacementAuto {
					// Keep the usual read-before-size-check order for oversized mixed uploads.
					room := scMaxEachPostBytes - bodyLen
					if len(headerPayload) <= room && len(cookiePayload) <= room-len(headerPayload) {
						prefixLen = len(headerPayload) + len(cookiePayload)
					}
				}
				readBuffer := getPayloadBuffer(prefixLen + bodyLen)
				if prefixLen > 0 {
					inlinePayload = readBuffer
					copy(inlinePayload, headerPayload)
					copy(inlinePayload[len(headerPayload):], cookiePayload)
				}
				bodyPayload = readBuffer[prefixLen:]
				_, readErr = io.ReadFull(request.Body, bodyPayload)
				if readErr != nil {
					putPayloadBuffer(readBuffer)
				}
			} else {
				bodyPayload, readErr = buf.ReadAllToBytes(io.LimitReader(request.Body, int64(scMaxEachPostBytes)+1))
			}
			if readErr != nil {
				errors.LogInfoInner(context.Background(), readErr, "failed to read body payload")
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
		}

		var payload []byte
		switch dataPlacement {
		case PlacementHeader:
			payload = headerPayload
		case PlacementCookie:
			payload = cookiePayload
		case PlacementBody:
			payload = bodyPayload
		case PlacementAuto:
			switch {
			case len(headerPayload) == 0 && len(cookiePayload) == 0:
				payload = bodyPayload // common case: no copy
			case len(cookiePayload) == 0 && len(bodyPayload) == 0:
				payload = headerPayload
			case len(headerPayload) == 0 && len(bodyPayload) == 0:
				payload = cookiePayload
			case inlinePayload != nil:
				payload = inlinePayload
			default:
				payload = slices.Concat(headerPayload, cookiePayload, bodyPayload)
				putPayloadBuffer(bodyPayload)
			}
		}
		pooled := inlinePayload
		if pooled == nil && len(bodyPayload) > 0 && len(payload) > 0 && &payload[0] == &bodyPayload[0] {
			pooled = bodyPayload
		}

		if len(payload) > scMaxEachPostBytes {
			errors.LogInfo(context.Background(), "Too large upload. scMaxEachPostBytes is set to ", scMaxEachPostBytes, "but request size exceed it. Adjust scMaxEachPostBytes on the server to be at least as large as client.")
			writer.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}

		seq, err := strconv.ParseUint(seqStr, 10, 64)
		if err != nil {
			putPayloadBuffer(inlinePayload)
			errors.LogInfoInner(context.Background(), err, "failed to upload (ParseUint)")
			writer.WriteHeader(http.StatusInternalServerError)
			return
		}

		err = currentSession.uploadQueue.Push(Packet{
			Payload: payload,
			Seq:     seq,
			pooled:  pooled,
		})
		if err != nil {
			errors.LogInfoInner(context.Background(), err, "failed to upload (PushPayload)")
			writer.WriteHeader(http.StatusInternalServerError)
			return
		}

		if len(bodyPayload) == 0 {
			// Methods without a body are usually cached by default.
			writer.Header().Set("Cache-Control", "no-store")
		}

		writer.WriteHeader(http.StatusOK)
	} else if request.Method == "GET" || sessionId == "" { // stream-down, stream-one
		if sessionId != "" {
			// after GET is done, the connection is finished. disable automatic
			// session reaping, and handle it in defer
			currentSession.isFullyConnected.Close()
			currentSession.expiry.Stop()
			defer h.sessions.CompareAndDelete(sessionId, currentSession)
		}

		// magic header instructs nginx + apache to not buffer response body
		writer.Header().Set("X-Accel-Buffering", "no")
		// A web-compliant header telling all middleboxes to disable caching.
		// Should be able to prevent overloading the cache, or stop CDNs from
		// teeing the response stream into their cache, causing slowdowns.
		writer.Header().Set("Cache-Control", "no-store")

		if !h.config.NoSSEHeader {
			// magic header to make the HTTP middle box consider this as SSE to disable buffer
			writer.Header().Set("Content-Type", "text/event-stream")
		}

		writer.WriteHeader(http.StatusOK)
		writer.(http.Flusher).Flush()

		httpSC := &httpServerConn{
			Instance:       done.New(),
			Reader:         request.Body,
			ResponseWriter: writer,
		}
		localAddr := h.localAddr
		if la, ok := request.Context().Value(http.LocalAddrContextKey).(net.Addr); ok && la != nil {
			localAddr = la
		}
		conn := splitConn{
			writer:        httpSC,
			reader:        httpSC,
			remoteAddr:    remoteAddr,
			routePresence: route,
			localAddr:     localAddr,
		}
		var handshakeExpired *atomic.Bool
		if sessionId != "" { // if not stream-one
			conn.reader = currentSession.uploadQueue
			conn.routes = &currentSession.routes
			handshakeExpired = &currentSession.handshakeExpired
		} else {
			handshakeExpired = new(atomic.Bool)
		}
		if shape, err := h.shapingPolicy.current(); shape != nil {
			httpSC.shaping = &downloadShapeState{config: *shape}
			if err != nil {
				errors.LogWarning(context.Background(), "XHTTP shaping retained previous policy: ", err)
			}
		} else if err != nil {
			errors.LogWarning(context.Background(), "XHTTP shaping retained previous policy: ", err)
		}

		h.ln.addConn(&serverSplitConn{
			splitConn:        &conn,
			stream:           httpSC,
			handshakeExpired: handshakeExpired,
		})

		// "A ResponseWriter may not be used after [Handler.ServeHTTP] has returned."
		select {
		case <-request.Context().Done():
			httpSC.abort()
		case <-httpSC.Wait():
		}

		if sessionId == "" && handshakeExpired.Load() {
			_ = http.NewResponseController(writer).SetReadDeadline(time.Now())
		}
		conn.Close()
	} else {
		errors.LogInfo(context.Background(), "unsupported method: ", request.Method)
		writer.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// A server request can wait on a different HTTP request for its uplink.
// Completing the handler wakes both legs through the existing Close path.
type serverSplitConn struct {
	*splitConn
	stream           *httpServerConn
	handshakeExpired *atomic.Bool
}

// StartHandshakeTimeout returns a function that reports whether the handshake
// finished before the timeout claimed the stream.
func (c *serverSplitConn) StartHandshakeTimeout(timeout time.Duration) func() bool {
	timer := time.AfterFunc(timeout, func() {
		c.handshakeExpired.Store(true)
		c.stream.Instance.Close()
	})
	return timer.Stop
}

type httpServerConn struct {
	sync.Mutex
	*done.Instance
	io.Reader // no need to Close request.Body
	http.ResponseWriter
	shaping *downloadShapeState
}

// writeUploadPadding preserves the randomized write cadence while the upload is open.
func (c *httpServerConn) writeUploadPadding(requestDone <-chan struct{}, padding, interval *RangeConfig) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-requestDone:
			return
		case <-c.Wait():
			return
		case <-timer.C:
		}
		if _, err := c.Write(bytes.Repeat([]byte{'X'}, int(padding.rand()))); err != nil {
			return
		}
		timer.Reset(time.Duration(interval.rand()) * time.Second)
	}
}

func (c *httpServerConn) Write(b []byte) (int, error) {
	c.Lock()
	defer c.Unlock()
	if c.Done() {
		return 0, io.ErrClosedPipe
	}
	if c.shaping != nil {
		return c.writeShapedLocked(b)
	}
	n, err := c.ResponseWriter.Write(b)
	if err == nil {
		c.ResponseWriter.(http.Flusher).Flush()
	}
	return n, err
}

// WriteMultiBuffer coalesces mb into as few response writes as possible and
// flushes once. With HTTP/2 every ResponseWriter.Write is a synchronous
// handoff to the connection's serve goroutine, so batching removes most of the
// per-buffer scheduling overhead on the download path.
func (c *httpServerConn) WriteMultiBuffer(mb buf.MultiBuffer) error {
	c.Lock()
	defer c.Unlock()
	if c.Done() {
		buf.ReleaseMulti(mb)
		return io.ErrClosedPipe
	}
	if c.shaping != nil {
		return buf.WriteCoalesced(mb, func(b []byte) error {
			_, err := c.writeShapedLocked(b)
			return err
		})
	}
	err := buf.WriteCoalesced(mb, func(b []byte) error {
		_, err := c.ResponseWriter.Write(b)
		return err
	})
	if err == nil {
		c.ResponseWriter.(http.Flusher).Flush()
	}
	return err
}

func (c *httpServerConn) Close() error {
	c.Lock()
	defer c.Unlock()
	if c.shaping != nil {
		c.stopShapeTimerLocked()
		if !c.Done() {
			c.flushShapeLocked()
		}
		c.shaping.pending = nil
		c.Instance.Close()
		return c.shaping.err
	}
	return c.Instance.Close()
}

type Listener struct {
	sync.Mutex
	server     http.Server
	h3server   *http3.Server
	listener   net.Listener
	h3listener http3.QUICListener
	config     *Config
	addConn    internet.ConnHandler
	isH3       bool
}

func ListenXH(ctx context.Context, address net.Address, port net.Port, streamSettings *internet.MemoryStreamConfig, addConn internet.ConnHandler) (internet.Listener, error) {
	l := &Listener{
		addConn: addConn,
	}
	l.config = streamSettings.ProtocolSettings.(*Config)
	shapingPolicy, shapeErr := newDownloadShapePolicy(int(port))
	if shapeErr != nil {
		return nil, errors.New("failed to load server XHTTP shaping").Base(shapeErr)
	}
	if l.config != nil {
		if streamSettings.SocketSettings == nil {
			streamSettings.SocketSettings = &internet.SocketConfig{}
		}
	}
	handler := &requestHandler{
		config:         l.config,
		host:           l.config.Host,
		path:           l.config.GetNormalizedPath(),
		ln:             l,
		sessionMu:      &sync.Mutex{},
		sessions:       sync.Map{},
		socketSettings: streamSettings.SocketSettings,
		shapingPolicy:  shapingPolicy,
	}
	tlsConfig := getTLSConfig(streamSettings)
	l.isH3 = len(tlsConfig.NextProtos) == 1 && tlsConfig.NextProtos[0] == "h3"

	var err error
	if l.isH3 {
		var pktConn net.PacketConn
		var err error
		if streamSettings.FinalMask != nil {
			pktConn, err = streamSettings.FinalMask.ListenPacket(context.Background(), &net.UDPAddr{IP: address.IP(), Port: int(port)})
		} else {
			pktConn, err = internet.ListenSystemPacket(context.Background(), &net.UDPAddr{IP: address.IP(), Port: int(port)}, streamSettings.SocketSettings)
		}
		if err != nil {
			return nil, errors.New("failed to listen UDP for XHTTP/3 on ", address, ":", port).Base(err)
		}

		quicParams := streamSettings.QuicParams
		if quicParams == nil {
			quicParams = &internet.QuicParams{
				BbrProfile: string(bbr.ProfileStandard),
			}
		}

		quicConfig := &quic.Config{
			InitialStreamReceiveWindow:     quicParams.InitStreamReceiveWindow,
			MaxStreamReceiveWindow:         quicParams.MaxStreamReceiveWindow,
			InitialConnectionReceiveWindow: quicParams.InitConnReceiveWindow,
			MaxConnectionReceiveWindow:     quicParams.MaxConnReceiveWindow,
			MaxIdleTimeout:                 time.Duration(quicParams.MaxIdleTimeout) * time.Second,
			MaxIncomingStreams:             quicParams.MaxIncomingStreams,
			DisablePathMTUDiscovery:        quicParams.DisablePathMtuDiscovery || (runtime.GOOS != "linux" && runtime.GOOS != "windows" && runtime.GOOS != "darwin"),
		}
		if quicParams.MaxIncomingStreams == 0 {
			// quic-go's default of 100 concurrent streams is easily
			// exhausted by packet-up (one stream per in-flight POST plus
			// the GET of every multiplexed session) and makes new
			// sessions queue for stream credit (~1 s p99 under churn).
			quicConfig.MaxIncomingStreams = 1024
		}

		var k *quic.StatelessResetKey
		if !quicParams.DisableStatelessReset {
			k = &quic.StatelessResetKey{}
			common.Must2(rand.Read((*k)[:]))
		}

		tr := &quic.Transport{Conn: pktConn, DisableGSO: quicParams.DisableGSO, StatelessResetKey: k}

		l.h3listener, err = tr.ListenEarly(tlsConfig, quicConfig)
		if err != nil {
			return nil, errors.New("failed to listen QUIC for XHTTP/3 on ", address, ":", port).Base(err)
		}
		l.h3listener = &QListener{
			QUICListener: l.h3listener,
			quicParams:   quicParams,
		}
		errors.LogInfo(ctx, "listening QUIC for XHTTP/3 on ", address, ":", port)

		handler.localAddr = l.h3listener.Addr()

		l.h3server = &http3.Server{
			Handler: handler,
		}
		go func() {
			if err := l.h3server.ServeListener(l.h3listener); err != nil {
				errors.LogErrorInner(ctx, err, "failed to serve HTTP/3 for XHTTP/3")
			}
			_ = tr.Close()
			_ = pktConn.Close()
		}()
	} else {
		var addr net.Addr
		if port == net.Port(0) { // unix
			addr = &net.UnixAddr{Name: address.Domain(), Net: "unix"}
		} else { // tcp
			addr = &net.TCPAddr{IP: address.IP(), Port: int(port)}
		}
		if streamSettings.FinalMask != nil {
			l.listener, err = streamSettings.FinalMask.Listen(ctx, addr)
		} else {
			l.listener, err = internet.ListenSystem(ctx, addr, streamSettings.SocketSettings)
		}
		if err != nil {
			return nil, errors.New("failed to listen ", addr.Network(), " for XHTTP on ", address, ":", port).Base(err)
		}
		errors.LogInfo(ctx, "listening ", addr.Network(), " for XHTTP on ", address, ":", port)
	}

	// tcp/unix (h1/h2)
	if l.listener != nil {
		if config := tls.ConfigFromStreamSettings(streamSettings); config != nil {
			if tlsConfig := config.GetTLSConfig(); tlsConfig != nil {
				l.listener = gotls.NewListener(l.listener, tlsConfig)
			}
		}
		if config := reality.ConfigFromStreamSettings(streamSettings); config != nil {
			l.listener = goreality.NewListener(l.listener, config.GetREALITYConfig())
		}

		handler.localAddr = l.listener.Addr()

		var http2Config *http.HTTP2Config
		if len(l.config.H2Params) > 0 {
			// explicit H2Params from the config always win over the fork defaults
			http2Config = new(http.HTTP2Config)
			if err := json.Unmarshal(l.config.H2Params, http2Config); err != nil {
				return nil, errors.New("failed to parse HTTP2Config").Base(err)
			}
		} else {
			http2Config = h2ServerConfig()
		}

		// server can handle both plaintext HTTP/1.1 and h2c
		protocols := new(http.Protocols)
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		l.server = http.Server{
			Handler:           handler,
			ReadHeaderTimeout: time.Second * 4,
			MaxHeaderBytes:    l.config.GetNormalizedServerMaxHeaderBytes(),
			Protocols:         protocols,
			HTTP2:             http2Config,
		}
		go func() {
			if err := l.server.Serve(l.listener); err != nil {
				errors.LogErrorInner(ctx, err, "failed to serve HTTP for XHTTP")
			}
		}()
	}

	return l, err
}

// Addr implements net.Listener.Addr().
func (ln *Listener) Addr() net.Addr {
	if ln.h3listener != nil {
		return ln.h3listener.Addr()
	}
	if ln.listener != nil {
		return ln.listener.Addr()
	}
	return nil
}

// Close implements net.Listener.Close().
func (ln *Listener) Close() error {
	if ln.h3server != nil {
		return ln.h3server.Close()
	} else if ln.listener != nil {
		return ln.listener.Close()
	}
	return errors.New("listener does not have an HTTP/3 server or a net.listener")
}

// Go's HTTP/2 server advertises a 1 MiB receive window per stream and per
// connection, which caps XHTTP uploads at ~130 Mbit/s on a 60 ms path no
// matter how fast the link is. Windows only bound how much unread upload
// data may be in flight; buffers grow with actual traffic.
var (
	h2StreamWindow = platform.NewEnvFlag("xray.xhttp.h2.streamwindow").GetValueAsInt(8 << 20)
	h2ConnWindow   = platform.NewEnvFlag("xray.xhttp.h2.connwindow").GetValueAsInt(16 << 20)
)

func h2ServerConfig() *http.HTTP2Config {
	return &http.HTTP2Config{
		MaxConcurrentStreams:          8,
		MaxReceiveBufferPerStream:     h2StreamWindow,
		MaxReceiveBufferPerConnection: max(h2ConnWindow, h2StreamWindow),
	}
}

func getTLSConfig(streamSettings *internet.MemoryStreamConfig) *gotls.Config {
	config := tls.ConfigFromStreamSettings(streamSettings)
	if config == nil {
		return &gotls.Config{}
	}
	return config.GetTLSConfig()
}

func init() {
	common.Must(internet.RegisterTransportListener(protocolName, ListenXH))
}

type QListener struct {
	http3.QUICListener
	quicParams *internet.QuicParams
}

func (l *QListener) Accept(ctx context.Context) (*quic.Conn, error) {
	conn, err := l.QUICListener.Accept(ctx)
	if err != nil {
		return nil, err
	}
	switch l.quicParams.Congestion {
	case "reno":
	case "", "bbr":
		congestion.UseBBR(conn, bbr.Profile(l.quicParams.BbrProfile))
	case "force-brutal":
		congestion.UseBrutal(conn, l.quicParams.BrutalUp, l.quicParams.BrutalDisableLossCompensation)
	default:
		panic(l.quicParams.Congestion)
	}
	return conn, nil
}
