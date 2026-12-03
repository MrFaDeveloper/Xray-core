package inbound

import (
	"bytes"
	"context"
	"errors"
	stdnet "net"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/common/buf"
	coreNet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/uuid"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/encoding"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet/stat"
)

const earlyBufferPayload = "short-first-buffer"

var errDispatchRejected = errors.New("test dispatcher rejected before reader handoff")
var errDispatchAmbiguous = errors.New("test dispatcher returned an error after retaining the reader")

type earlyBufferConn struct {
	input  *bytes.Reader
	output bytes.Buffer
}

func (c *earlyBufferConn) Read(p []byte) (int, error)  { return c.input.Read(p) }
func (c *earlyBufferConn) Write(p []byte) (int, error) { return c.output.Write(p) }
func (*earlyBufferConn) Close() error                  { return nil }
func (*earlyBufferConn) LocalAddr() stdnet.Addr {
	return &stdnet.TCPAddr{IP: stdnet.IPv4(127, 0, 0, 1), Port: 443}
}
func (*earlyBufferConn) RemoteAddr() stdnet.Addr {
	return &stdnet.TCPAddr{IP: stdnet.IPv4(127, 0, 0, 1), Port: 12345}
}
func (*earlyBufferConn) SetDeadline(time.Time) error      { return nil }
func (*earlyBufferConn) SetReadDeadline(time.Time) error  { return nil }
func (*earlyBufferConn) SetWriteDeadline(time.Time) error { return nil }

type earlyBufferDispatcher struct {
	accept  bool
	async   bool
	reject  error
	ready   chan struct{}
	proceed chan struct{}
	done    chan struct{}
	once    sync.Once
	link    *transport.Link
	payload []byte
}

func (*earlyBufferDispatcher) Type() interface{} { return routing.DispatcherType() }
func (*earlyBufferDispatcher) Start() error      { return nil }
func (*earlyBufferDispatcher) Close() error      { return nil }

func (d *earlyBufferDispatcher) Dispatch(context.Context, coreNet.Destination) (*transport.Link, error) {
	return nil, errors.New("unexpected Dispatch call")
}

func (d *earlyBufferDispatcher) DispatchLink(_ context.Context, _ coreNet.Destination, link *transport.Link) error {
	d.link = link
	if d.ready != nil {
		d.once.Do(func() { close(d.ready) })
	}
	if !d.accept {
		if d.reject != nil {
			return d.reject
		}
		return errDispatchRejected
	}
	if d.async {
		go func() {
			<-d.proceed
			_ = d.consume(link)
			close(d.done)
		}()
		return nil
	}
	if d.proceed != nil {
		<-d.proceed
	}
	return d.consume(link)
}

func (d *earlyBufferDispatcher) consume(link *transport.Link) error {
	mb, err := link.Reader.(buf.Reader).ReadMultiBuffer()
	if err != nil {
		return err
	}
	payload := make([]byte, mb.Len())
	n := mb.Copy(payload)
	d.payload = append([]byte(nil), payload[:n]...)
	buf.ReleaseMulti(mb)
	return nil
}

func TestProcessReleasesFirstBufferWhenDispatchMarksPreHandoffRejection(t *testing.T) {
	dispatcher := &earlyBufferDispatcher{
		reject: dispatcher.MarkDispatchErrorBeforeHandoff(errDispatchRejected),
	}
	conn, handler, ctx := earlyBufferHarness(t, dispatcher)
	err := handler.Process(ctx, coreNet.Network_TCP, stat.Connection(conn), dispatcher)
	if err == nil {
		t.Fatal("expected dispatch rejection")
	}
	if !errors.Is(err, errDispatchRejected) {
		t.Fatalf("wrapped dispatch error lost its cause: %v", err)
	}
	buffered, ok := dispatcher.link.Reader.(*buf.BufferedReader)
	if !ok || len(buffered.Buffer) != 1 {
		t.Fatalf("expected the failed reader to retain the first buffer for inspection: %#v", dispatcher.link.Reader)
	}
	first := buffered.Buffer[0]
	if first.Len() != 0 || first.Bytes() != nil {
		t.Fatalf("first buffer was not returned after pre-handoff rejection: len=%d bytes=%q", first.Len(), first.Bytes())
	}
}

func TestProcessKeepsFirstBufferWhenDispatcherReturnsUnmarkedError(t *testing.T) {
	dispatcher := &earlyBufferDispatcher{reject: errDispatchAmbiguous}
	conn, handler, ctx := earlyBufferHarness(t, dispatcher)
	err := handler.Process(ctx, coreNet.Network_TCP, stat.Connection(conn), dispatcher)
	if err == nil {
		t.Fatal("expected dispatch error")
	}
	buffered, ok := dispatcher.link.Reader.(*buf.BufferedReader)
	if !ok || len(buffered.Buffer) != 1 {
		t.Fatalf("expected the retained reader to keep its first buffer: %#v", dispatcher.link.Reader)
	}
	if got := string(buffered.Buffer[0].Bytes()); got != earlyBufferPayload {
		t.Fatalf("first buffer changed after an unmarked error: got %q want %q", got, earlyBufferPayload)
	}
}

func TestProcessKeepsFirstBufferUntilSynchronousDispatcherConsumesIt(t *testing.T) {
	dispatcher := &earlyBufferDispatcher{accept: true}
	conn, handler, ctx := earlyBufferHarness(t, dispatcher)
	if err := handler.Process(ctx, coreNet.Network_TCP, stat.Connection(conn), dispatcher); err != nil {
		t.Fatalf("Process failed after synchronous handoff: %v", err)
	}
	if got := string(dispatcher.payload); got != earlyBufferPayload {
		t.Fatalf("dispatcher received %q, want %q", got, earlyBufferPayload)
	}
	buffered, ok := dispatcher.link.Reader.(*buf.BufferedReader)
	if !ok {
		t.Fatalf("expected one first buffer at handoff: %#v", dispatcher.link.Reader)
	}
	if len(buffered.Buffer) != 0 {
		t.Fatalf("synchronous dispatcher left %d buffers after consuming the reader", len(buffered.Buffer))
	}
}

func TestProcessKeepsFirstBufferUntilSuccessfulDispatcherConsumesIt(t *testing.T) {
	dispatcher := &earlyBufferDispatcher{
		accept:  true,
		async:   true,
		ready:   make(chan struct{}),
		proceed: make(chan struct{}),
		done:    make(chan struct{}),
	}
	conn, handler, ctx := earlyBufferHarness(t, dispatcher)
	result := make(chan error, 1)
	go func() { result <- handler.Process(ctx, coreNet.Network_TCP, stat.Connection(conn), dispatcher) }()

	select {
	case <-dispatcher.ready:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatcher did not receive the link")
	}
	buffered, ok := dispatcher.link.Reader.(*buf.BufferedReader)
	if !ok || len(buffered.Buffer) != 1 {
		t.Fatalf("expected one first buffer at handoff: %#v", dispatcher.link.Reader)
	}
	first := buffered.Buffer[0]
	if got := string(first.Bytes()); got != earlyBufferPayload {
		t.Fatalf("first buffer changed before receiver read: got %q want %q", got, earlyBufferPayload)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("Process failed after asynchronous handoff: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Process waited for an accepted asynchronous reader")
	}
	if got := string(first.Bytes()); got != earlyBufferPayload {
		t.Fatalf("Process released the accepted buffer before its async reader ran: got %q", got)
	}
	close(dispatcher.proceed)
	select {
	case <-dispatcher.done:
	case <-time.After(2 * time.Second):
		t.Fatal("async dispatcher did not consume the reader")
	}
	if got := string(dispatcher.payload); got != earlyBufferPayload {
		t.Fatalf("dispatcher received %q, want %q", got, earlyBufferPayload)
	}
	if first.Len() != 0 || first.Bytes() != nil {
		t.Fatalf("dispatcher did not release consumed buffer: len=%d bytes=%q", first.Len(), first.Bytes())
	}
}

func earlyBufferHarness(t *testing.T, dispatcher *earlyBufferDispatcher) (*earlyBufferConn, *Handler, context.Context) {
	t.Helper()

	id := uuid.New()
	account, err := (&vless.Account{Id: id.String()}).AsAccount()
	if err != nil {
		t.Fatal(err)
	}
	user := &protocol.MemoryUser{Level: 0, Email: "early-buffer@test.invalid", Account: account}
	validator := new(vless.MemoryValidator)
	if err := validator.Add(user); err != nil {
		t.Fatal(err)
	}
	request := &protocol.RequestHeader{
		Version: encoding.Version,
		User:    user,
		Command: protocol.RequestCommandTCP,
		Address: coreNet.DomainAddress("example.invalid"),
		Port:    coreNet.Port(443),
	}
	header := buf.StackNew()
	defer header.Release()
	if err := encoding.EncodeRequestHeader(&header, request, &encoding.Addons{}); err != nil {
		t.Fatal(err)
	}
	wire := append(append([]byte(nil), header.Bytes()...), earlyBufferPayload...)
	conn := &earlyBufferConn{input: bytes.NewReader(wire)}
	handler := &Handler{
		policyManager:     policy.DefaultManager{},
		validator:         validator,
		defaultDispatcher: dispatcher,
		ctx:               context.Background(),
	}
	ctx := session.ContextWithInbound(context.Background(), &session.Inbound{})
	return conn, handler, ctx
}
