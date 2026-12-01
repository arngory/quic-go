// Part of package bbr, licensed under the GNU General Public License, version 3;
// see LICENSE.

package bbr

// fork: the heap a fresh sender holds (FORK.md, section 2).

import (
	"runtime"
	"testing"
	"time"

	"github.com/quic-go/quic-go/congestion"
	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/utils"

	"github.com/stretchr/testify/require"
)

// A server makes a sender for every connection, a stranger's handshake
// included, so a sender that has sent nothing should hold little. With the
// sampler's queues made with 256 entries each, as quiche makes them, it was
// 29696 bytes; with the queues allocated on first use, 1008 (Go 1.26, amd64).
func TestSenderHeap(t *testing.T) {
	const n = 1000
	rttStats := utils.NewRTTStats()
	senders := make([]congestion.CongestionControl, n)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := range senders {
		senders[i] = New(rttStats, 1252)
	}
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(senders)
	perSender := (after.TotalAlloc - before.TotalAlloc) / n
	t.Logf("%d bytes per sender", perSender)
	require.LessOrEqual(t, perSender, uint64(2<<10))
}

// A connection keeps its sender for as long as it lives, hours for an h3
// client, so what a download leaves in the sender stays after it. The
// sampler keeps an entry for each packet in flight (88 bytes); 10000 packets
// in flight, quic-go's MaxCongestionWindowPackets, grow its queue to 16384
// entries. Once they are acknowledged the queue gives the memory back. Before
// it shrank, a sender held about 1440000 bytes after this (the queue's
// 16384 × 88 = 1441792 and the sender); now 1008 (Go 1.26, amd64), as a fresh
// sender: the queue lets go of its ring when it empties. The heap is noisy at
// this scale: runs measure from -1700 to 1000, hence the bound of 16 KiB.
func TestSenderHeapAfterDownload(t *testing.T) {
	const (
		n          = 16
		inFlight   = 10000
		packetSize = 1252
		perEvent   = 100
	)
	rttStats := utils.NewRTTStats()
	senders := make([]congestion.CongestionControl, n)
	acked := make([]congestion.AckedPacket, 0, perEvent)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := range senders {
		s := New(rttStats, packetSize)
		senders[i] = s
		now := monotime.Now()
		var bytesInFlight congestion.ByteCount
		for pn := range congestion.PacketNumber(inFlight) {
			s.OnPacketSent(now, bytesInFlight, pn, packetSize, true)
			bytesInFlight += packetSize
			now = now.Add(20 * time.Microsecond)
		}
		now = now.Add(50 * time.Millisecond)
		for first := congestion.PacketNumber(0); first < inFlight; first += perEvent {
			acked = acked[:0]
			for pn := first; pn < first+perEvent; pn++ {
				acked = append(acked, congestion.AckedPacket{PacketNumber: pn, BytesAcked: packetSize})
			}
			prior := bytesInFlight
			bytesInFlight -= perEvent * packetSize
			s.OnCongestionEvent(congestion.CongestionEvent{
				EventTime:     now,
				PriorInFlight: prior,
				BytesInFlight: bytesInFlight,
				Acked:         acked,
				LeastUnacked:  first + perEvent,
			})
			now = now.Add(20 * perEvent * time.Microsecond)
		}
		require.Zero(t, bytesInFlight)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(senders)
	runtime.KeepAlive(acked)
	perSender := (int64(after.HeapAlloc) - int64(before.HeapAlloc)) / n
	t.Logf("%d bytes retained per sender", perSender)
	require.LessOrEqual(t, perSender, int64(16<<10))
	for _, s := range senders {
		sampler := s.(*bbrSender).sampler
		require.Nil(t, sampler.connectionStateMap.entries.ring)
		require.Nil(t, sampler.a0Candidates.ring)
	}
}

// The ring buffer starts empty and grows as it fills, wrapped or not.
func TestRingBufferGrowsFromEmpty(t *testing.T) {
	var r RingBuffer[int]
	require.True(t, r.Empty())
	require.Zero(t, r.Len())
	r.Clear()
	require.True(t, r.Empty())

	r.PushBack(0)
	require.Len(t, r.ring, minRingBufferSize)
	next, head := 1, 0
	for range 1000 {
		// two in, one out: the buffer wraps before each time it grows
		r.PushBack(next)
		r.PushBack(next + 1)
		next += 2
		require.Equal(t, head, r.PopFront())
		head++
		require.Equal(t, next-head, r.Len())
		require.Equal(t, head, *r.Front())
		require.Equal(t, next-1, *r.Back())
		for i := range r.Len() {
			if v := *r.Offset(i); v != head+i {
				t.Fatalf("Offset(%d) = %d, want %d", i, v, head+i)
			}
		}
	}
	require.Len(t, r.ring, 1024)
}

// The ring buffer shrinks as it empties, keeping its elements in order through
// each shrink and wrapping in the smaller rings.
func TestRingBufferShrinks(t *testing.T) {
	var r RingBuffer[int]
	head, next := 0, 0
	push := func() { r.PushBack(next); next++ }
	pop := func() {
		require.Equal(t, head, r.PopFront())
		head++
	}
	check := func(all bool) {
		t.Helper()
		require.Equal(t, next-head, r.Len())
		if r.Empty() {
			return
		}
		require.Equal(t, head, *r.Front())
		require.Equal(t, next-1, *r.Back())
		require.Equal(t, head+r.Len()/2, *r.Offset(r.Len() / 2))
		if all {
			for i := range r.Len() {
				if v := *r.Offset(i); v != head+i {
					t.Fatalf("Offset(%d) = %d, want %d", i, v, head+i)
				}
			}
		}
	}

	// grow to 16384, the head moved off the start so that the elements wrap
	for range 100 {
		push()
	}
	for range 50 {
		pop()
	}
	for r.Len() < 16384 {
		push()
	}
	require.Len(t, r.ring, 16384)
	require.True(t, r.full)
	check(true)

	// two out, one in: each smaller ring wraps before it shrinks again
	sizes := []int{len(r.ring)}
	for r.Len() > 3 {
		pop()
		pop()
		push()
		if size := len(r.ring); size != sizes[len(sizes)-1] {
			sizes = append(sizes, size)
			require.GreaterOrEqual(t, size, 2*r.Len())
			check(true)
		} else {
			check(false)
		}
		require.GreaterOrEqual(t, r.Len(), len(r.ring)/4)
	}
	require.Equal(t, []int{16384, 8192, 4096, 2048, 1024, 512, 256, 128, 64, 32, 16, 8}, sizes)

	// to empty and back: it does not go below minRingBufferSize
	for !r.Empty() {
		pop()
	}
	require.Len(t, r.ring, minRingBufferSize)
	for range 5 {
		push()
	}
	check(true)

	// back and forth across a quarter: one shrink, then none (hysteresis)
	for r.Len() < 1000 {
		push()
	}
	require.Len(t, r.ring, 1024)
	for r.Len() >= 256 {
		pop()
	}
	require.Len(t, r.ring, 512)
	for range 1000 {
		push()
		pop()
		pop()
		push()
		require.Len(t, r.ring, 512)
	}
	check(true)

	// Clear gives the ring back
	r.Clear()
	require.True(t, r.Empty())
	require.Nil(t, r.ring)
	head = next
	push()
	check(true)
}
