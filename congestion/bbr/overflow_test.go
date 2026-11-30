// Part of package bbr, licensed under the GNU General Public License, version 3;
// see LICENSE.

package bbr

// fork: what the review of the port found to overflow (FORK.md, section 2).

import (
	"math"
	"testing"
	"time"

	"github.com/quic-go/quic-go/congestion"
	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/utils"

	"github.com/stretchr/testify/require"
)

// Bytes from a rate and a time: bits per second times nanoseconds overflows an
// int64 from 9.2e18, 1 Gbit/s over 9.2 s. The ack aggregation tracker asks this
// for its epoch, which reaches back to the last ACK before an idle period.
func TestBytesFromBandwidthAndTimeDelta(t *testing.T) {
	require.Equal(t, congestion.ByteCount(125_000), bytesFromBandwidthAndTimeDelta(Bandwidth(1e9), time.Millisecond))
	require.Equal(t, congestion.ByteCount(3_750_000_000), bytesFromBandwidthAndTimeDelta(Bandwidth(1e9), 30*time.Second))
	require.Equal(t, congestion.ByteCount(62_500_000*600), bytesFromBandwidthAndTimeDelta(Bandwidth(500e6), 10*time.Minute))
	require.Zero(t, bytesFromBandwidthAndTimeDelta(0, time.Hour))
}

func TestBDPFromRttAndBandwidth(t *testing.T) {
	require.Equal(t, congestion.ByteCount(3_500_000), bdpFromRttAndBandwidth(56*time.Millisecond, Bandwidth(500e6)))
	require.Equal(t, congestion.ByteCount(12_500_000_000), bdpFromRttAndBandwidth(10*time.Second, Bandwidth(10e9)))
}

// After a long idle period the pacer's budget is a full burst. Bytes per second
// times nanoseconds overflowed after 147 s at 500 Mbit/s, into any value: one
// below a packet left the connection without budget while TimeUntilSend said
// it could send, which spins its run loop until the product wraps past it.
func TestPacerAfterIdle(t *testing.T) {
	const rate = congestion.ByteCount(62_500_000) // 500 Mbit/s
	p := NewPacer(1200, func() congestion.ByteCount { return rate })
	now := monotime.Time(time.Hour)
	p.SentPacket(now, 1<<20) // the budget is used up
	require.Zero(t, p.budgetAtLastSent)
	// 2^64 / 62.5e6 ns, rounded up: the product wraps to 40448384, which is 0 bytes
	const wraps = 295_147_905_180 * time.Nanosecond
	for _, idle := range []time.Duration{time.Second, 3 * time.Minute, wraps, 7 * time.Minute, 10 * time.Hour} {
		require.Equal(t, p.maxBurstSize(), p.Budget(now.Add(idle)), "after %s", idle)
	}
}

// A connection with a 1 Gbit/s estimate goes quiet for 30 s, then an ACK comes:
// the ack aggregation epoch reaches back over the pause. Before the fix the
// expected bytes came out negative and about a gigabyte of "extra acked" went
// into the ack height filter, and from there into the window for 10 rounds.
func TestAckHeightAfterPause(t *testing.T) {
	rttStats := utils.NewRTTStats()
	b := New(rttStats, 1200).(*bbrSender)
	b.maxBandwidth.Update(Bandwidth(1e9), b.roundTripCount)
	b.isAtFullBandwidth = true
	b.enterProbeBandwidthMode(monotime.Time(time.Hour))

	now := monotime.Time(time.Hour)
	var inFlight congestion.ByteCount
	for pn := range congestion.PacketNumber(2) {
		b.OnPacketSent(now, inFlight, pn, 1200, true)
		inFlight += 1200
	}
	ack := func(pn congestion.PacketNumber) {
		rttStats.UpdateRTT(10*time.Millisecond, 0)
		b.OnCongestionEvent(congestion.CongestionEvent{
			EventTime: now, PriorInFlight: inFlight, BytesInFlight: inFlight - 1200, LeastUnacked: pn + 1,
			Acked: []congestion.AckedPacket{{PacketNumber: pn, BytesAcked: 1200}},
		})
		inFlight -= 1200
	}
	now = now.Add(10 * time.Millisecond)
	ack(0)
	now = now.Add(30 * time.Second)
	ack(1)
	require.Less(t, b.sampler.MaxAckHeight(), congestion.ByteCount(10*1200))
	require.Less(t, b.GetCongestionWindow(), congestion.ByteCount(1<<20))
}

func TestMulDiv(t *testing.T) {
	require.Equal(t, uint64(6), mulDiv(3, 4, 2))
	// a*b over 64 bits, the quotient within
	require.Equal(t, uint64(1<<62), mulDiv(1<<62, 1<<40, 1<<40))
	// the quotient over 64 bits (hi >= c): saturated
	require.Equal(t, uint64(math.MaxInt64), mulDiv(math.MaxUint64, math.MaxUint64, 2))
	// within 64 bits but over int64: saturated too
	require.Equal(t, uint64(math.MaxInt64), mulDiv(math.MaxUint64, 1, 1))
}

func TestPacerMaxBurstSize(t *testing.T) {
	// 2 ms at the rate, or 10 packets, whichever is more
	p := NewPacer(1200, func() congestion.ByteCount { return 62_500_000 })
	require.Equal(t, congestion.ByteCount(125_000), p.maxBurstSize())
	p = NewPacer(1200, func() congestion.ByteCount { return 1_000_000 })
	require.Equal(t, congestion.ByteCount(12_000), p.maxBurstSize())
	// a rate that overflowed int64 times nanoseconds
	p = NewPacer(1200, func() congestion.ByteCount { return 1 << 50 })
	require.Equal(t, congestion.ByteCount(1<<50/500), p.maxBurstSize())
}

// An ACK whose time is earlier than the send time of a packet it acknowledges
// (quic-go takes the receive time of the packet that carried it, and sends
// while that packet waits to be processed) gives no RTT sample: a negative one
// would have become the min RTT for 10 s.
func TestNegativeRTTSample(t *testing.T) {
	rttStats := utils.NewRTTStats()
	b := New(rttStats, 1200).(*bbrSender)
	t0 := monotime.Time(time.Hour)
	b.OnPacketSent(t0, 0, 0, 1200, true)
	b.OnPacketSent(t0.Add(5*time.Millisecond), 1200, 1, 1200, true)
	rttStats.UpdateRTT(10*time.Millisecond, 0)
	b.OnCongestionEvent(congestion.CongestionEvent{
		EventTime: t0.Add(10 * time.Millisecond), PriorInFlight: 2400, BytesInFlight: 1200, LeastUnacked: 1,
		Acked: []congestion.AckedPacket{{PacketNumber: 0, BytesAcked: 1200}},
	})
	require.Equal(t, 10*time.Millisecond, b.minRtt)

	// sent at 20 ms, with 1 still in flight; acknowledged by an ACK received at 15 ms
	b.OnPacketSent(t0.Add(20*time.Millisecond), 1200, 2, 1200, true)
	b.OnCongestionEvent(congestion.CongestionEvent{
		EventTime: t0.Add(15 * time.Millisecond), PriorInFlight: 2400, BytesInFlight: 1200, LeastUnacked: 1,
		Acked: []congestion.AckedPacket{{PacketNumber: 2, BytesAcked: 1200}},
	})
	require.Equal(t, 10*time.Millisecond, b.minRtt)
	require.Positive(t, b.getMinRtt())
}
