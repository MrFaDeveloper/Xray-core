package dispatcher

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/xtls/xray-core/app/userprio"
	"github.com/xtls/xray-core/app/wlquota"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/egresspolicy"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	routing_session "github.com/xtls/xray-core/features/routing/session"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/pipe"
)

var errSniffingTimeout = errors.New("timeout on sniffing")

type cachedReader struct {
	sync.Mutex
	reader buf.TimeoutReader // *pipe.Reader or *buf.TimeoutWrapperReader
	cache  buf.MultiBuffer
}

func (r *cachedReader) Cache(b *buf.Buffer, deadline time.Duration) error {
	mb, err := r.reader.ReadMultiBufferTimeout(deadline)
	if err != nil {
		return err
	}
	r.Lock()
	if !mb.IsEmpty() {
		r.cache, _ = buf.MergeMulti(r.cache, mb)
	}
	b.Clear()
	rawBytes := b.Extend(min(r.cache.Len(), b.Cap()))
	n := r.cache.Copy(rawBytes)
	b.Resize(0, int32(n))
	r.Unlock()
	return nil
}

func (r *cachedReader) readInternal() buf.MultiBuffer {
	r.Lock()
	defer r.Unlock()

	if r.cache != nil && !r.cache.IsEmpty() {
		mb := r.cache
		r.cache = nil
		return mb
	}

	return nil
}

func (r *cachedReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb := r.readInternal()
	if mb != nil {
		return mb, nil
	}

	return r.reader.ReadMultiBuffer()
}

func (r *cachedReader) ReadMultiBufferTimeout(timeout time.Duration) (buf.MultiBuffer, error) {
	mb := r.readInternal()
	if mb != nil {
		return mb, nil
	}

	return r.reader.ReadMultiBufferTimeout(timeout)
}

func (r *cachedReader) Interrupt() {
	r.Lock()
	if r.cache != nil {
		r.cache = buf.ReleaseMulti(r.cache)
	}
	r.Unlock()
	if p, ok := r.reader.(*pipe.Reader); ok {
		p.Interrupt()
	}
}

// DefaultDispatcher is a default implementation of Dispatcher.
type DefaultDispatcher struct {
	ohm    outbound.Manager
	router routing.Router
	policy policy.Manager
	stats  stats.Manager
	fdns   dns.FakeDNSEngine
	dns    dns.Client
	egress *egressGuard
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		d := new(DefaultDispatcher)
		if err := core.RequireFeatures(ctx, func(om outbound.Manager, router routing.Router, pm policy.Manager, sm stats.Manager, dc dns.Client) error {
			d.dns = dc
			core.OptionalFeatures(ctx, func(fdns dns.FakeDNSEngine) {
				d.fdns = fdns
			})
			return d.Init(config.(*Config), om, router, pm, sm)
		}); err != nil {
			return nil, err
		}
		return d, nil
	}))
}

// Init initializes DefaultDispatcher.
func (d *DefaultDispatcher) Init(config *Config, om outbound.Manager, router routing.Router, pm policy.Manager, sm stats.Manager) error {
	d.ohm = om
	d.router = router
	d.policy = pm
	d.stats = sm
	guard, err := loadEgressGuard()
	if err != nil {
		return err
	}
	d.egress = guard
	return nil
}

// Type implements common.HasType.
func (*DefaultDispatcher) Type() interface{} {
	return routing.DispatcherType()
}

// Start implements common.Runnable.
func (d *DefaultDispatcher) Start() error {
	if d.egress != nil {
		return d.egress.start()
	}
	return nil
}

// Close implements common.Closable.
func (d *DefaultDispatcher) Close() error {
	if d.egress != nil {
		d.egress.close()
	}
	return nil
}

func (d *DefaultDispatcher) getLink(ctx context.Context) (*transport.Link, *transport.Link, *wlquota.Gate) {
	opt := pipe.OptionsFromContext(ctx)
	uplinkReader, uplinkWriter := pipe.New(opt...)
	downlinkReader, downlinkWriter := pipe.New(opt...)

	inboundLink := &transport.Link{
		Reader: downlinkReader,
		Writer: uplinkWriter,
	}

	outboundLink := &transport.Link{
		Reader: uplinkReader,
		Writer: downlinkWriter,
	}

	sessionInbound := session.InboundFromContext(ctx)
	var user *protocol.MemoryUser
	if sessionInbound != nil {
		user = sessionInbound.User
	}

	var gate *wlquota.Gate
	if user != nil && len(user.Email) > 0 {
		trackNodeRoute(ctx, d.stats, user.Email, sessionInbound)
		p := d.policy.ForLevel(user.Level)
		wl := wlFor(sessionInbound)
		up, down := userTrafficCounters(d.stats, user.Email, p.Stats.UserUplink, p.Stats.UserDownlink)
		if wl != nil {
			gate = wl.NewGate(user.Email)
			up = wl.GatedCounter(up, user.Email, wlquota.DirUp, gate)
			down = wl.GatedCounter(down, user.Email, wlquota.DirDown, gate)
		} else if tf := tfFor(sessionInbound); tf != nil {
			up = tf.TFCounter(up, user.Email, wlquota.DirUp)
			down = tf.TFCounter(down, user.Email, wlquota.DirDown)
		}
		if pr := prioFor(sessionInbound); pr != nil {
			up = pr.Counter(up, user.Email, userprio.DirUp)
			down = pr.Counter(down, user.Email, userprio.DirDown)
		}
		if up != nil {
			inboundLink.Writer = &SizeStatWriter{
				Counter: up,
				Writer:  inboundLink.Writer,
			}
		}
		if down != nil {
			outboundLink.Writer = &SizeStatWriter{
				Counter: down,
				Writer:  outboundLink.Writer,
			}
		}

		if p.Stats.UserOnline {
			trackOnlineIP(ctx, d.stats, user.Email, sessionInbound.Source.Address.String())
		}
	}

	return inboundLink, outboundLink, gate
}

func WrapLink(ctx context.Context, policyManager policy.Manager, statsManager stats.Manager, link *transport.Link) *transport.Link {
	link, gate := wrapLink(ctx, policyManager, statsManager, link)
	// No routing follows this path (reverse proxy): charge WL bytes as they come.
	gate.Decide(false)
	return link
}

func wrapLink(ctx context.Context, policyManager policy.Manager, statsManager stats.Manager, link *transport.Link) (*transport.Link, *wlquota.Gate) {
	sessionInbound := session.InboundFromContext(ctx)
	var user *protocol.MemoryUser
	if sessionInbound != nil {
		user = sessionInbound.User
	}

	link.Reader = &buf.TimeoutWrapperReader{Reader: link.Reader}

	var gate *wlquota.Gate
	if user != nil && len(user.Email) > 0 {
		trackNodeRoute(ctx, statsManager, user.Email, sessionInbound)
		p := policyManager.ForLevel(user.Level)
		wl := wlFor(sessionInbound)
		up, down := userTrafficCounters(statsManager, user.Email, p.Stats.UserUplink, p.Stats.UserDownlink)
		if wl != nil {
			gate = wl.NewGate(user.Email)
			up = wl.GatedCounter(up, user.Email, wlquota.DirUp, gate)
			down = wl.GatedCounter(down, user.Email, wlquota.DirDown, gate)
		} else if tf := tfFor(sessionInbound); tf != nil {
			up = tf.TFCounter(up, user.Email, wlquota.DirUp)
			down = tf.TFCounter(down, user.Email, wlquota.DirDown)
		}
		if pr := prioFor(sessionInbound); pr != nil {
			up = pr.Counter(up, user.Email, userprio.DirUp)
			down = pr.Counter(down, user.Email, userprio.DirDown)
		}
		if up != nil {
			link.Reader.(*buf.TimeoutWrapperReader).Counter = up
		}
		if down != nil {
			link.Writer = &SizeStatWriter{
				Counter: down,
				Writer:  link.Writer,
			}
		}
		if p.Stats.UserOnline {
			trackOnlineIP(ctx, statsManager, user.Email, sessionInbound.Source.Address.String())
		}
	}

	return link, gate
}

type wlGateKey struct{}

func withWLGate(ctx context.Context, g *wlquota.Gate) context.Context {
	if g == nil {
		return ctx
	}
	return context.WithValue(ctx, wlGateKey{}, g)
}

func wlGateFrom(ctx context.Context) *wlquota.Gate {
	g, _ := ctx.Value(wlGateKey{}).(*wlquota.Gate)
	return g
}

// userTrafficCounters returns the user's traffic counters through the cached
// lookup when the statistics manager provides one, and falls back to building
// the two names per connection otherwise. The fallback keeps other
// implementations of stats.Manager working unchanged.
func userTrafficCounters(sm stats.Manager, email string, wantUp, wantDown bool) (stats.Counter, stats.Counter) {
	if m, ok := sm.(interface {
		UserTrafficCounters(string, bool, bool) (stats.Counter, stats.Counter)
	}); ok {
		return m.UserTrafficCounters(email, wantUp, wantDown)
	}
	var up, down stats.Counter
	if wantUp {
		up, _ = sm.GetOrRegisterCounter("user>>>" + email + ">>>traffic>>>uplink")
	}
	if wantDown {
		down, _ = sm.GetOrRegisterCounter("user>>>" + email + ">>>traffic>>>downlink")
	}
	return up, down
}

// wlFor returns the WL accountant when the inbound is a whitelist inbound.
// Splice is turned off for such connections: spliced bytes bypass the
// counter's Add, so they could neither be throttled nor (on the read side)
// counted before they leave. WL inbounds are XHTTP, which never splices, so
// this only guards future configs.
func wlFor(in *session.Inbound) *wlquota.Manager {
	if in == nil {
		return nil
	}
	m := wlquota.Global()
	if m == nil || !m.IsWL(in.Tag) {
		return nil
	}
	in.CanSpliceCopy = 3
	return m
}

// tfFor returns the WL accountant when the inbound belongs to the
// free-but-capped class (CDN lines that do not spend the WL allowance but are
// paced at a fixed rate). Splice is off for the same reason as wlFor.
func tfFor(in *session.Inbound) *wlquota.Manager {
	if in == nil {
		return nil
	}
	m := wlquota.Global()
	if m == nil || !m.IsTF(in.Tag) {
		return nil
	}
	in.CanSpliceCopy = 3
	return m
}

// prioFor returns the subscription-priority shaper when the feature is
// enabled. Splice is turned off for every connection the feature can shape:
// spliced bytes bypass the counter's Add, so a capped user could not be
// paced. The feature is on only with XRAY_PRIO_STATE_DIR / XRAY_WL_STATE_DIR
// set, so a node without them keeps stock splice behavior.
func prioFor(in *session.Inbound) *userprio.Manager {
	if in == nil {
		return nil
	}
	m := userprio.Global()
	if m == nil {
		return nil
	}
	in.CanSpliceCopy = 3
	return m
}

// denyNew refuses a new connection when the node is congested and the user's
// subscription weight is below the policy threshold (load shedding, opt-in).
// Connections without an authenticated user (API, probes) always pass.
func denyNew(in *session.Inbound) error {
	if in == nil || in.User == nil || in.User.Email == "" {
		return nil
	}
	m := userprio.Global()
	if m == nil {
		return nil
	}
	if m.DenyNew(in.User.Email) {
		return errors.New("userprio: connection refused for overloaded node")
	}
	return nil
}

func trackOnlineIP(ctx context.Context, sm stats.Manager, email, ip string) {
	name := "user>>>" + email + ">>>online"
	if om, _ := sm.GetOrRegisterOnlineMap(name); om != nil {
		om.AddIP(ip)
		context.AfterFunc(ctx, func() { om.RemoveIP(ip) })
	}
}

func trackNodeRoute(ctx context.Context, sm stats.Manager, email string, inbound *session.Inbound) {
	if manager, ok := sm.(interface{ OpenNodeRoute(string, string) func() }); ok {
		if source, ok := stat.TryUnwrapStatsConn(inbound.Conn).(interface {
			SubscribeRoute(func(string, bool)) func()
		}); ok {
			opened := make(map[string]func())
			unsubscribe := source.SubscribeRoute(func(route string, active bool) {
				if active {
					opened[route] = manager.OpenNodeRoute(route, email)
				} else if close := opened[route]; close != nil {
					close()
					delete(opened, route)
				}
			})
			context.AfterFunc(ctx, unsubscribe)
		} else if close := manager.OpenNodeRoute(inbound.NodeRoute, email); close != nil {
			context.AfterFunc(ctx, close)
		}
	}
}

func (d *DefaultDispatcher) shouldOverride(ctx context.Context, result SniffResult, request session.SniffingRequest, destination net.Destination) bool {
	domain := result.Domain()
	if domain == "" {
		return false
	}
	if request.ExcludeForDomain != nil && request.ExcludeForDomain.MatchAny(strings.ToLower(domain)) {
		return false
	}
	if request.ExcludeForIP != nil && destination.Address.Family().IsIP() && request.ExcludeForIP.Match(destination.Address.IP()) {
		return false
	}
	protocolString := result.Protocol()
	if resComp, ok := result.(SnifferResultComposite); ok {
		protocolString = resComp.ProtocolForDomainResult()
	}
	for _, p := range request.OverrideDestinationForProtocol {
		if strings.HasPrefix(protocolString, p) || strings.HasPrefix(p, protocolString) {
			return true
		}
		if fkr0, ok := d.fdns.(dns.FakeDNSEngineRev0); ok && protocolString != "bittorrent" && p == "fakedns" &&
			fkr0.IsIPInIPPool(destination.Address) {
			errors.LogInfo(ctx, "Using sniffer ", protocolString, " since the fake DNS missed")
			return true
		}
		if resultSubset, ok := result.(SnifferIsProtoSubsetOf); ok {
			if resultSubset.IsProtoSubsetOf(p) {
				return true
			}
		}
	}

	return false
}

// Dispatch implements routing.Dispatcher.
func (d *DefaultDispatcher) Dispatch(ctx context.Context, destination net.Destination) (*transport.Link, error) {
	if !destination.IsValid() {
		panic("Dispatcher: Invalid destination.")
	}
	if err := denyNew(session.InboundFromContext(ctx)); err != nil {
		return nil, err
	}
	outbounds := session.OutboundsFromContext(ctx)
	if len(outbounds) == 0 {
		outbounds = []*session.Outbound{{}}
		ctx = session.ContextWithOutbounds(ctx, outbounds)
	}
	ob := outbounds[len(outbounds)-1]
	ob.OriginalTarget = destination
	ob.Target = destination
	content := session.ContentFromContext(ctx)
	if content == nil {
		content = new(session.Content)
		ctx = session.ContextWithContent(ctx, content)
	}

	sniffingRequest := content.SniffingRequest
	inbound, outbound, gate := d.getLink(ctx)
	ctx = withWLGate(ctx, gate)
	if !sniffingRequest.Enabled {
		go d.routedDispatch(ctx, outbound, destination)
	} else {
		go func() {
			cReader := &cachedReader{
				reader: outbound.Reader.(*pipe.Reader),
			}
			outbound.Reader = cReader
			result, err := sniffer(ctx, cReader, sniffingRequest.MetadataOnly, destination.Network)
			if err == nil {
				content.Protocol = result.Protocol()
			}
			if err == nil && d.shouldOverride(ctx, result, sniffingRequest, destination) {
				domain := result.Domain()
				errors.LogInfo(ctx, "sniffed domain: ", domain)
				destination.Address = net.ParseAddress(domain)
				protocol := result.Protocol()
				if resComp, ok := result.(SnifferResultComposite); ok {
					protocol = resComp.ProtocolForDomainResult()
				}
				isFakeIP := false
				if fkr0, ok := d.fdns.(dns.FakeDNSEngineRev0); ok && fkr0.IsIPInIPPool(ob.Target.Address) {
					isFakeIP = true
				}
				if sniffingRequest.RouteOnly && protocol != "fakedns" && protocol != "fakedns+others" && !isFakeIP {
					ob.RouteTarget = destination
				} else {
					ob.Target = destination
				}
			}
			d.routedDispatch(ctx, outbound, destination)
		}()
	}
	return inbound, nil
}

// DispatchLink implements routing.Dispatcher.
func (d *DefaultDispatcher) DispatchLink(ctx context.Context, destination net.Destination, outbound *transport.Link) error {
	if !destination.IsValid() {
		return MarkDispatchErrorBeforeHandoff(errors.New("Dispatcher: Invalid destination."))
	}
	if err := denyNew(session.InboundFromContext(ctx)); err != nil {
		return MarkDispatchErrorBeforeHandoff(err)
	}
	outbounds := session.OutboundsFromContext(ctx)
	if len(outbounds) == 0 {
		outbounds = []*session.Outbound{{}}
		ctx = session.ContextWithOutbounds(ctx, outbounds)
	}
	ob := outbounds[len(outbounds)-1]
	ob.OriginalTarget = destination
	ob.Target = destination
	content := session.ContentFromContext(ctx)
	if content == nil {
		content = new(session.Content)
		ctx = session.ContextWithContent(ctx, content)
	}
	outbound, gate := wrapLink(ctx, d.policy, d.stats, outbound)
	ctx = withWLGate(ctx, gate)
	sniffingRequest := content.SniffingRequest
	if !sniffingRequest.Enabled {
		d.routedDispatch(ctx, outbound, destination)
	} else {
		cReader := &cachedReader{
			reader: outbound.Reader.(buf.TimeoutReader),
		}
		outbound.Reader = cReader
		result, err := sniffer(ctx, cReader, sniffingRequest.MetadataOnly, destination.Network)
		if err == nil {
			content.Protocol = result.Protocol()
		}
		if err == nil && d.shouldOverride(ctx, result, sniffingRequest, destination) {
			domain := result.Domain()
			errors.LogInfo(ctx, "sniffed domain: ", domain)
			destination.Address = net.ParseAddress(domain)
			protocol := result.Protocol()
			if resComp, ok := result.(SnifferResultComposite); ok {
				protocol = resComp.ProtocolForDomainResult()
			}
			isFakeIP := false
			if fkr0, ok := d.fdns.(dns.FakeDNSEngineRev0); ok && fkr0.IsIPInIPPool(ob.Target.Address) {
				isFakeIP = true
			}
			if sniffingRequest.RouteOnly && protocol != "fakedns" && protocol != "fakedns+others" && !isFakeIP {
				ob.RouteTarget = destination
			} else {
				ob.Target = destination
			}
		}
		d.routedDispatch(ctx, outbound, destination)
	}

	return nil
}

func sniffer(ctx context.Context, cReader *cachedReader, metadataOnly bool, network net.Network) (SniffResult, error) {
	payload := buf.NewWithSize(32767)
	defer payload.Release()

	sniffer := NewSniffer(ctx)

	metaresult, metadataErr := sniffer.SniffMetadata(ctx)

	if metadataOnly {
		return metaresult, metadataErr
	}

	contentResult, contentErr := func() (SniffResult, error) {
		cacheDeadline := 200 * time.Millisecond
		totalAttempt := 0
		for {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
				cachingStartingTimeStamp := time.Now()
				err := cReader.Cache(payload, cacheDeadline)
				if err != nil {
					return nil, err
				}
				cachingTimeElapsed := time.Since(cachingStartingTimeStamp)
				cacheDeadline -= cachingTimeElapsed

				if !payload.IsEmpty() {
					result, err := sniffer.Sniff(ctx, payload.Bytes(), network)
					switch err {
					case common.ErrNoClue: // No Clue: protocol not matches, and sniffer cannot determine whether there will be a match or not
						totalAttempt++
					case protocol.ErrProtoNeedMoreData: // Protocol Need More Data: protocol matches, but need more data to complete sniffing
						// in this case, do not add totalAttempt(allow to read until timeout)
					default:
						return result, err
					}
				} else {
					totalAttempt++
				}
				if totalAttempt >= 2 || cacheDeadline <= 0 {
					return nil, errSniffingTimeout
				}
			}
		}
	}()
	if contentErr != nil && metadataErr == nil {
		return metaresult, nil
	}
	if contentErr == nil && metadataErr == nil {
		return CompositeResult(metaresult, contentResult), nil
	}
	return contentResult, contentErr
}

func (d *DefaultDispatcher) routedDispatch(ctx context.Context, link *transport.Link, destination net.Destination) {
	// WL bytes are held from the first read until the route is known; a free
	// rule (reachability check, monitor, blocked Wi-Fi) drops them, every other
	// path charges them (the defer covers the early returns).
	gate := wlGateFrom(ctx)
	defer gate.Decide(false)
	outbounds := session.OutboundsFromContext(ctx)
	ob := outbounds[len(outbounds)-1]

	var handler outbound.Handler

	routingLink := routing_session.AsRoutingContext(ctx)
	inTag := routingLink.GetInboundTag()
	isPickRoute := 0
	if forcedOutboundTag := session.GetForcedOutboundTagFromContext(ctx); forcedOutboundTag != "" {
		ctx = session.SetForcedOutboundTagToContext(ctx, "")
		if h := d.ohm.GetHandler(forcedOutboundTag); h != nil {
			isPickRoute = 1
			errors.LogInfo(ctx, "taking platform initialized detour [", forcedOutboundTag, "] for [", destination, "]")
			handler = h
		} else {
			errors.LogError(ctx, "non existing tag for platform initialized detour: ", forcedOutboundTag)
			common.Close(link.Writer)
			common.Interrupt(link.Reader)
			return
		}
	} else if d.router != nil {
		if route, err := d.router.PickRoute(routingLink); err == nil {
			outTag := route.GetOutboundTag()
			if h := d.ohm.GetHandler(outTag); h != nil {
				isPickRoute = 2
				if gate != nil && wlquota.Global().IsFreeRule(route.GetRuleTag()) {
					gate.Decide(true)
				}
				if route.GetRuleTag() == "" {
					errors.LogInfo(ctx, "taking detour [", outTag, "] for [", destination, "]")
				} else {
					errors.LogInfo(ctx, "Hit route rule: [", route.GetRuleTag(), "] so taking detour [", outTag, "] for [", destination, "]")
				}
				handler = h
			} else {
				errors.LogWarning(ctx, "non existing outTag: ", outTag)
				common.Close(link.Writer)
				common.Interrupt(link.Reader)
				return // DO NOT CHANGE: the traffic shouldn't be processed by default outbound if the specified outbound tag doesn't exist (yet), e.g., VLESS Reverse Proxy
			}
		} else {
			if err != common.ErrNoClue {
				errors.LogErrorInner(ctx, err, "failed to pick route for ", destination)
			}
			errors.LogInfo(ctx, "default route for ", destination)
		}
	}

	if handler == nil {
		handler = d.ohm.GetDefaultHandler()
	}

	if handler == nil {
		errors.LogInfo(ctx, "default outbound handler not exist")
		common.Close(link.Writer)
		common.Interrupt(link.Reader)
		return
	}

	if d.egress != nil && len(outbounds) == 1 && d.egress.applies(ctx, handler.Tag(), handler.ProxySettings) {
		original := ob.Target
		name := routingLink.GetTargetDomain()
		email := session.InboundFromContext(ctx).User.Email
		snapshot := d.egress.current.Load()
		checked, decision, err := snapshot.evaluate(session.InboundFromContext(ctx), handler.Tag(), name, original, d.egressLookup)
		if err != nil || decision == egresspolicy.Block || decision == egresspolicy.Direct {
			if err != nil {
				d.egress.lookupErrors.Add(1)
			}
			recordEgressDirectRejection(email, decision, err)
			d.egress.denied.Add(1)
			common.Close(link.Writer)
			common.Interrupt(link.Reader)
			return
		}
		d.egress.allowed.Add(1)
		ob.Target = checked
		if original.Network == net.Network_UDP {
			link.Reader = d.egress.wrapPackets(link.Reader, original, checked, d.egressLookup, email, name, snapshot.generation)
		}
	}

	ob.Tag = handler.Tag()
	// The route is final: charge the held WL bytes now. Waiting for the
	// deferred call would hold them for the whole (long-lived) XHTTP session.
	gate.Decide(false)
	if accessMessage := log.AccessMessageFromContext(ctx); accessMessage != nil {
		if tag := handler.Tag(); tag != "" {
			if inTag == "" {
				accessMessage.Detour = tag
			} else if isPickRoute == 1 {
				accessMessage.Detour = inTag + " ==> " + tag
			} else if isPickRoute == 2 {
				accessMessage.Detour = inTag + " -> " + tag
			} else {
				accessMessage.Detour = inTag + " >> " + tag
			}
		}
		log.Record(accessMessage)
	}

	handler.Dispatch(ctx, link)
}
