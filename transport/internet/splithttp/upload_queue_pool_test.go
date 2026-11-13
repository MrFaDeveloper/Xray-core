package splithttp

import "testing"

func TestPayloadPoolRoundTrip(t *testing.T) {
	for _, n := range []int{1, 4096, 4097, 1 << 20, (1 << 20) + 1, 8 << 20, (8 << 20) + 1} {
		b := getPayloadBuffer(n)
		if len(b) != n {
			t.Fatalf("len %d, want %d", len(b), n)
		}
		putPayloadBuffer(b)
	}
}

func TestUploadQueueRecyclesPooledPayload(t *testing.T) {
	q := NewUploadQueue(10)
	var want []byte
	for seq := uint64(0); seq < 3; seq++ {
		p := getPayloadBuffer(10000)
		for i := range p {
			p[i] = byte(int(seq) + i)
		}
		want = append(want, p...)
		if err := q.Push(Packet{Payload: p, Seq: 2 - seq, pooled: p}); err != nil {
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
