// Part of package bbr, licensed under the GNU General Public License, version 3;
// see LICENSE.

package bbr

// fork: the heap a fresh sender holds (FORK.md, section 2).

import (
	"runtime"
	"testing"

	"github.com/quic-go/quic-go/congestion"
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
