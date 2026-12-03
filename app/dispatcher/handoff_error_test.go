package dispatcher

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/userprio"
	coreNet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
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

func TestDefaultDispatcherMarksDenyNewBeforeHandoff(t *testing.T) {
	const childEnv = "XRAY_TEST_DENY_NEW_CHILD"
	if os.Getenv(childEnv) == "1" {
		const email = "low@test.invalid"
		deadline := time.Now().Add(4 * time.Second)
		for !userprio.Global().DenyNew(email) {
			if time.Now().After(deadline) {
				t.Fatal("test policy did not engage denyNew")
			}
			time.Sleep(20 * time.Millisecond)
		}

		ctx := session.ContextWithInbound(context.Background(), &session.Inbound{
			User: &protocol.MemoryUser{Email: email},
		})
		err := new(DefaultDispatcher).DispatchLink(ctx, coreNet.TCPDestination(coreNet.DomainAddress("example.invalid"), 443), &transport.Link{})
		if !IsDispatchErrorBeforeHandoff(err) {
			t.Fatalf("denyNew error is not marked: %v", err)
		}
		if !strings.HasSuffix(err.Error(), "userprio: connection refused for overloaded node") {
			t.Fatalf("denyNew error text changed: %q", err.Error())
		}
		return
	}

	stateDir := t.TempDir()
	policy := `{"prio":{"mode":"on","deny_new_below_weight":5,"default_weight":0,"users":{"low@test.invalid":1}}}`
	if err := os.WriteFile(stateDir+"/policy.json", []byte(policy), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestDefaultDispatcherMarksDenyNewBeforeHandoff$")
	cmd.Env = testEnv(childEnv, "1", "XRAY_PRIO_STATE_DIR", stateDir)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("isolated denyNew test failed: %v\n%s", err, output)
	}
}

func testEnv(kv ...string) []string {
	filtered := make([]string, 0, len(os.Environ())+len(kv)/2)
	for _, entry := range os.Environ() {
		keep := true
		for i := 0; i < len(kv); i += 2 {
			if strings.HasPrefix(entry, kv[i]+"=") {
				keep = false
				break
			}
		}
		if keep {
			filtered = append(filtered, entry)
		}
	}
	for i := 0; i < len(kv); i += 2 {
		filtered = append(filtered, kv[i]+"="+kv[i+1])
	}
	return filtered
}
