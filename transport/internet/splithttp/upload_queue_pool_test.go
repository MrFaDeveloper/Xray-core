package splithttp

import "testing"

func TestPayloadPoolRoundTrip(t *testing.T) {
	for _, n := range []int{1, 4096, 4097, 1 << 20, (1 << 20) + 1, 8 << 20, (8 << 20) + 1} {
		owner := getPayloadBuffer(n)
		b := owner.data
		if len(b) != n {
			t.Fatalf("len %d, want %d", len(b), n)
		}
		putPayloadBuffer(owner)
	}
}

func TestPayloadPoolAdoptsOnlyExistingSizeClasses(t *testing.T) {
	for _, capacity := range []int{0, 7, 4095, 4096, 8192, 9000, 8 << 20, (8 << 20) + 1} {
		b := make([]byte, min(capacity, 7), capacity)
		owner := adoptPayloadBuffer(b)
		valid := capacity >= 1<<minPayloadClass && capacity <= 1<<maxPayloadClass && capacity&(capacity-1) == 0
		if (owner != nil) != valid {
			t.Fatalf("capacity %d adoption changed", capacity)
		}
		if owner != nil {
			if len(owner.data) != len(b) || &owner.data[0] != &b[0] {
				t.Fatal("adoption copied or resized payload")
			}
			putPayloadBuffer(owner)
		}
	}
}

func TestUploadQueueRecyclesPooledPayload(t *testing.T) {
	q := NewUploadQueue(10)
	var want []byte
	for seq := uint64(0); seq < 3; seq++ {
		owner := getPayloadBuffer(10000)
		p := owner.data
		for i := range p {
			p[i] = byte(int(seq) + i)
		}
		want = append(want, p...)
		if err := q.Push(Packet{Payload: p, Seq: 2 - seq, pooled: owner}); err != nil {
			t.Fatal(err)
		}
	}
	// pushed out of order on purpose: seq 2, 1, 0 carry payloads 0, 1, 2
	want = append(append(append([]byte{}, want[20000:]...), want[10000:20000]...), want[:10000]...)
	got := make([]byte, 0, len(want))
	b := make([]byte, 3000)
	for len(got) < len(want) {
		n, err := q.Read(b)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, b[:n]...)
	}
	if string(got) != string(want) {
		t.Fatal("reassembled stream mismatch")
	}
}
