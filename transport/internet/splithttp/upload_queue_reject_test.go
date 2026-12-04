package splithttp

import "testing"

func TestUploadQueuePushAcceptedAfterCloseRetainsQueueOwnership(t *testing.T) {
	for attempt := 0; attempt < 64; attempt++ {
		q := NewUploadQueue(1)
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}

		backing := getPayloadBuffer(4096)
		copy(backing, []byte("owned-after-close"))
		err := q.Push(Packet{Payload: backing, Seq: 0, pooled: backing})
		if err == nil {
			t.Fatal("Push after close unexpectedly succeeded")
		}

		if len(q.pushedPackets) == 0 {
			// The close arm won the select and Push returned the rejected buffer.
			continue
		}

		if _, readErr := q.Read(make([]byte, 32)); readErr == nil {
			t.Fatal("closed queue read unexpectedly succeeded")
		}
		if len(q.pushedPackets) != 1 {
			t.Fatalf("queued packets after closed read = %d, want 1", len(q.pushedPackets))
		}

		queued := <-q.pushedPackets
		if len(queued.pooled) == 0 || &queued.pooled[0] != &backing[0] {
			t.Fatal("accepted packet no longer owns its original backing buffer")
		}
		if string(queued.Payload[:len("owned-after-close")]) != "owned-after-close" {
			t.Fatal("accepted packet payload changed")
		}
		putPayloadBuffer(queued.pooled)
		return
	}

	t.Fatal("did not observe the send arm winning against an already closed queue")
}
