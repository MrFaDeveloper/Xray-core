package dispatcher

import (
	"context"
	"errors"
	"strings"
	"testing"

	coreNet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport"
)

func TestDispatchErrorBeforeHandoffPreservesError(t *testing.T) {
	cause := errors.New("dispatcher rejected before taking ownership")
	marked := MarkDispatchErrorBeforeHandoff(cause)
	if got, want := marked.Error(), cause.Error(); got != want {
		t.Fatalf("marked error text = %q, want %q", got, want)
	}
	if !errors.Is(marked, cause) {
		t.Fatal("marked error does not unwrap to its cause")
	}
	if !IsDispatchErrorBeforeHandoff(marked) {
		t.Fatal("marked error was not classified as a pre-handoff rejection")
	}
	if IsDispatchErrorBeforeHandoff(cause) {
		t.Fatal("unmarked error was classified as a pre-handoff rejection")
	}
}

func TestDefaultDispatcherMarksInvalidDestinationBeforeHandoff(t *testing.T) {
	err := new(DefaultDispatcher).DispatchLink(context.Background(), coreNet.Destination{}, &transport.Link{})
	if err == nil {
		t.Fatal("expected invalid destination error")
	}
	if !IsDispatchErrorBeforeHandoff(err) {
		t.Fatalf("invalid destination error is not marked: %v", err)
	}
	if !strings.HasSuffix(err.Error(), "Dispatcher: Invalid destination.") {
		t.Fatalf("invalid destination error text changed: %q", err.Error())
	}
}
