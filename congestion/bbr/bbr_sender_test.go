// The two SetMaxDatagramSize tests are from Hysteria (github.com/apernet/hysteria,
// core/internal/congestion/bbr/bbr_sender_test.go, at 383bf22f), under its
// license:
//
// Copyright 2023 Toby
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.
//
// sing-quic, where this BBR is from, has no tests. The others are the fork's
// (FORK.md, section 2); as the rest of the file, they are part of package bbr,
// licensed under the GNU General Public License, version 3 (see LICENSE).

package bbr

import (
	"testing"
	"time"

	"github.com/quic-go/quic-go/congestion"
	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/utils"

	"github.com/stretchr/testify/require"
)

func TestSetMaxDatagramSizeRescalesPacketSizedWindows(t *testing.T) {
	const oldMaxDatagramSize = congestion.ByteCount(1000)
	const newMaxDatagramSize = congestion.ByteCount(1400)
	const initialCongestionWindowPackets = congestion.ByteCount(20)
	const maxCongestionWindowPackets = congestion.ByteCount(80)

	b := newBbrSender(
		utils.NewRTTStats(),
		oldMaxDatagramSize,
		initialCongestionWindowPackets*oldMaxDatagramSize,
		maxCongestionWindowPackets*oldMaxDatagramSize,
	)
	b.congestionWindow = b.initialCongestionWindow

	b.SetMaxDatagramSize(newMaxDatagramSize)

	require.Equal(t, initialCongestionWindowPackets*newMaxDatagramSize, b.initialCongestionWindow)
	require.Equal(t, maxCongestionWindowPackets*newMaxDatagramSize, b.maxCongestionWindow)
	require.Equal(t, minCongestionWindowPackets*newMaxDatagramSize, b.minCongestionWindow)
	require.Equal(t, initialCongestionWindowPackets*newMaxDatagramSize, b.congestionWindow)
}

func TestSetMaxDatagramSizeClampsCongestionWindow(t *testing.T) {
	const oldMaxDatagramSize = congestion.ByteCount(1000)
	const newMaxDatagramSize = congestion.ByteCount(1400)

	b := New(utils.NewRTTStats(), oldMaxDatagramSize).(*bbrSender)
	b.congestionWindow = b.minCongestionWindow + oldMaxDatagramSize
	b.recoveryWindow = b.minCongestionWindow + oldMaxDatagramSize

	b.SetMaxDatagramSize(newMaxDatagramSize)

	require.Equal(t, b.minCongestionWindow, b.congestionWindow)
	require.Equal(t, b.minCongestionWindow, b.recoveryWindow)
}

// New starts with quiche's defaults, which sing-quic calls its standard profile.
func TestNewQuicheDefaults(t *testing.T) {
	b := New(utils.NewRTTStats(), 1200).(*bbrSender)
	require.Equal(t, bbrMode(bbrModeStartup), b.mode)
	// quiche: kDefaultHighGain = 2.885 (2/ln 2), kDerivedHighCWNDGain = 2,
	// kRoundTripsWithoutGrowthBeforeExitingStartup = 3, drain gain 1/high gain
	require.Equal(t, 2.885, b.highGain)
	require.Equal(t, 2.885, b.pacingGain)
	require.Equal(t, 2.0, b.highCwndGain)
	require.Equal(t, 2.0, b.congestionWindowGain)
	require.Equal(t, 1/2.885, b.drainGain)
	require.Equal(t, 2.0, b.congestionWindowGainConstant)
	require.Equal(t, int64(3), b.numStartupRtts)
	require.Equal(t, [8]float64{1.25, 0.75, 1, 1, 1, 1, 1, 1}, pacingGain)
	require.False(t, b.drainToTarget)
	require.False(t, b.detectOvershooting)
	require.False(t, b.enableAckAggregationDuringStartup)
	require.False(t, b.expireAckAggregationInStartup)
	require.False(t, b.sampler.IsOverestimateAvoidanceEnabled())
	require.Equal(t, congestion.ByteCount(32*1200), b.GetCongestionWindow())
	require.Equal(t, congestion.ByteCount(4*1200), b.minCongestionWindow)
}

// Samples of packets sent while the application had nothing to send are
// app-limited, and do not lower the bandwidth estimate; the phase ends with the
// ACK of a packet sent after it.
func TestAppLimitedSamples(t *testing.T) {
	rttStats := utils.NewRTTStats()
	b := New(rttStats, 1000).(*bbrSender)
	now := monotime.Time(time.Hour)
	var pn congestion.PacketNumber
	var inFlight congestion.ByteCount
	send := func() congestion.PacketNumber {
		b.OnPacketSent(now, inFlight, pn, 1000, true)
		inFlight += 1000
		pn++
		return pn - 1
	}
	ack := func(pns ...congestion.PacketNumber) {
		var acked []congestion.AckedPacket
		for _, p := range pns {
			acked = append(acked, congestion.AckedPacket{PacketNumber: p, BytesAcked: 1000})
		}
		prior := inFlight
		inFlight -= congestion.ByteCount(len(pns)) * 1000
		rttStats.UpdateRTT(10*time.Millisecond, 0)
		b.OnCongestionEvent(congestion.CongestionEvent{
			EventTime: now, PriorInFlight: prior, BytesInFlight: inFlight, Acked: acked, LeastUnacked: pn,
		})
	}

	// 10 packets a millisecond apart, acknowledged 10 ms later: 8 Mbit/s
	var first []congestion.PacketNumber
	for range 10 {
		first = append(first, send())
		now = now.Add(time.Millisecond)
	}
	now = now.Add(10 * time.Millisecond)
	ack(first...)
	bw := b.bandwidthEstimate()
	require.NotZero(t, bw)
	require.False(t, b.lastSampleIsAppLimited)

	// the application runs out of data before each packet: a packet every 10 ms,
	// much less than before
	for range 5 {
		b.OnAppLimited(inFlight)
		require.True(t, b.sampler.IsAppLimited())
		p := send()
		now = now.Add(10 * time.Millisecond)
		ack(p)
		require.True(t, b.lastSampleIsAppLimited)
		require.Equal(t, bw, b.bandwidthEstimate())
		// the ACK of a packet sent after OnAppLimited ends the phase
		require.False(t, b.sampler.IsAppLimited())
	}

	// OnAppLimited is ignored while the window is full
	b.OnAppLimited(b.GetCongestionWindow())
	require.False(t, b.sampler.IsAppLimited())
}
