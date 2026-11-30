package bbr

// fork: what the review of the port found to overflow (FORK.md, section 2).

import (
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
