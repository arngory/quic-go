// Part of package bbr, licensed under the GNU General Public License, version 3;
// see LICENSE.

package bbr

// fork: BBR, and quic-go's NewReno beside it, on a simulated bottleneck link with
// random loss (FORK.md, section 2). Virtual time: a 30-second transfer takes
// about a second.

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/quic-go/quic-go/congestion"
	internalcongestion "github.com/quic-go/quic-go/internal/congestion"
	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/utils"

	"github.com/stretchr/testify/require"
)

// simSender is what the simulation needs of a controller: BBR through the
// fork's interface, NewReno through quic-go's per-packet one.
type simSender interface {
	canSend(bytesInFlight congestion.ByteCount) bool
	hasPacingBudget(now monotime.Time) bool
	timeUntilSend(bytesInFlight congestion.ByteCount) monotime.Time
	sent(now monotime.Time, priorInFlight congestion.ByteCount, pn congestion.PacketNumber, size congestion.ByteCount)
	event(ev congestion.CongestionEvent)
}

type simBBR struct{ *bbrSender }

func (s simBBR) canSend(b congestion.ByteCount) bool                { return s.CanSend(b) }
func (s simBBR) hasPacingBudget(now monotime.Time) bool             { return s.HasPacingBudget(now) }
func (s simBBR) timeUntilSend(b congestion.ByteCount) monotime.Time { return s.TimeUntilSend(b) }
func (s simBBR) sent(now monotime.Time, prior congestion.ByteCount, pn congestion.PacketNumber, size congestion.ByteCount) {
	s.OnPacketSent(now, prior, pn, size, true)
}
func (s simBBR) event(ev congestion.CongestionEvent) { s.OnCongestionEvent(ev) }

type simClock struct{ now *monotime.Time }

func (c simClock) Now() monotime.Time { return *c.now }

// simReno drives quic-go's NewReno as its sentPacketHandler does: losses first,
// then the acknowledged packets.
type simReno struct {
	internalcongestion.SendAlgorithmWithDebugInfos
}

func (s simReno) canSend(b congestion.ByteCount) bool                { return s.CanSend(b) }
func (s simReno) hasPacingBudget(now monotime.Time) bool             { return s.HasPacingBudget(now) }
func (s simReno) timeUntilSend(b congestion.ByteCount) monotime.Time { return s.TimeUntilSend(b) }
func (s simReno) sent(now monotime.Time, prior congestion.ByteCount, pn congestion.PacketNumber, size congestion.ByteCount) {
	s.OnPacketSent(now, prior+size, pn, size, true)
}

func (s simReno) event(ev congestion.CongestionEvent) {
	if len(ev.Acked) > 0 {
		s.MaybeExitSlowStart()
	}
	for _, p := range ev.Lost {
		s.OnCongestionEvent(p.PacketNumber, p.BytesLost, ev.PriorInFlight)
	}
	for _, p := range ev.Acked {
		s.OnPacketAcked(p.PacketNumber, p.BytesAcked, ev.PriorInFlight, ev.EventTime)
	}
}

type simConfig struct {
	rate     float64 // of the bottleneck, in bits per second
	rtt      time.Duration
	loss     float64 // random, of each packet, before the bottleneck
	duration time.Duration
	// buffer of the bottleneck, as a time to drain it; packets beyond it are dropped
	buffer time.Duration
}

type simResult struct {
	// goodput in bits per second, over the second half of the transfer
	goodput   float64
	maxSRTT   time.Duration
	modes     map[bbrMode]bool
	gains     map[float64]bool
	lost      int
	maxQueued time.Duration
}

const simPacketSize = congestion.ByteCount(1252)

type simPacket struct {
	size     congestion.ByteCount
	sentTime monotime.Time
}

type simAck struct {
	at monotime.Time
	pn congestion.PacketNumber
}

// simulate sends as much as the sender lets it, for cfg.duration, over a link
// that delivers in order: a bottleneck of cfg.rate with a drop-tail buffer, half
// the RTT each way, every packet acknowledged at once.
func simulate(t *testing.T, cfg simConfig, newSender func(*utils.RTTStats, *monotime.Time) simSender, observe func(simSender, *simResult)) simResult {
	t.Helper()
	rng := rand.New(rand.NewPCG(1, 2))
	rttStats := utils.NewRTTStats()
	now := monotime.Time(time.Hour)
	start := now
	sender := newSender(rttStats, &now)
	bytesPerSecond := cfg.rate / 8

	res := simResult{modes: map[bbrMode]bool{}, gains: map[float64]bool{}}
	outstanding := map[congestion.PacketNumber]*simPacket{}
	var acks []simAck
	var dropped []congestion.PacketNumber // in order
	var nextPN, largestAcked congestion.PacketNumber
	var bytesInFlight congestion.ByteCount
	bottleneckFree := now
	var ackedInWindow congestion.ByteCount
	half := start.Add(cfg.duration / 2)
	end := start.Add(cfg.duration)

	for now.Before(end) {
		// send what the sender lets out now
		for sender.canSend(bytesInFlight) && sender.hasPacingBudget(now) {
			pn := nextPN
			nextPN++
			p := &simPacket{size: simPacketSize, sentTime: now}
			outstanding[pn] = p
			sender.sent(now, bytesInFlight, pn, p.size)
			bytesInFlight += p.size
			if rng.Float64() < cfg.loss {
				dropped = append(dropped, pn)
				continue
			}
			departure := max(now, bottleneckFree).Add(time.Duration(float64(p.size) / bytesPerSecond * float64(time.Second)))
			if queued := departure.Sub(now); queued > cfg.buffer {
				dropped = append(dropped, pn)
				continue
			} else {
				res.maxQueued = max(res.maxQueued, queued)
			}
			bottleneckFree = departure
			acks = append(acks, simAck{at: departure.Add(cfg.rtt), pn: pn})
		}

		// the next thing to happen: an ACK, or the pacer letting the next packet out
		next := end
		if len(acks) > 0 && acks[0].at.Before(next) {
			next = acks[0].at
		}
		if sender.canSend(bytesInFlight) {
			if ts := sender.timeUntilSend(bytesInFlight); ts.After(now) && ts.Before(next) {
				next = ts
			} else if !ts.After(now) && now.Add(10*time.Microsecond).Before(next) {
				next = now.Add(10 * time.Microsecond)
			}
		}
		now = next

		// ACKs that arrived
		var acked []congestion.AckedPacket
		for len(acks) > 0 && !acks[0].at.After(now) {
			a := acks[0]
			acks = acks[1:]
			p := outstanding[a.pn]
			rttStats.UpdateRTT(now.Sub(p.sentTime), 0)
			acked = append(acked, congestion.AckedPacket{PacketNumber: a.pn, BytesAcked: p.size})
			largestAcked = max(largestAcked, a.pn)
		}
		if len(acked) == 0 {
			continue
		}
		prior := bytesInFlight
		// losses, by the packet threshold
		var lost []congestion.LostPacket
		for len(dropped) > 0 && dropped[0]+3 <= largestAcked {
			pn := dropped[0]
			dropped = dropped[1:]
			p := outstanding[pn]
			lost = append(lost, congestion.LostPacket{PacketNumber: pn, BytesLost: p.size})
			delete(outstanding, pn)
			bytesInFlight -= p.size
			res.lost++
		}
		for _, a := range acked {
			delete(outstanding, a.PacketNumber)
			bytesInFlight -= a.BytesAcked
			if now.After(half) {
				ackedInWindow += a.BytesAcked
			}
		}
		leastUnacked := nextPN
		if len(dropped) > 0 {
			leastUnacked = min(leastUnacked, dropped[0])
		}
		if len(acks) > 0 {
			leastUnacked = min(leastUnacked, acks[0].pn)
		}
		sender.event(congestion.CongestionEvent{
			EventTime:     now,
			PriorInFlight: prior,
			BytesInFlight: bytesInFlight,
			Acked:         acked,
			Lost:          lost,
			LeastUnacked:  leastUnacked,
		})
		if now.Sub(start) > 2*time.Second {
			res.maxSRTT = max(res.maxSRTT, rttStats.SmoothedRTT())
		}
		if observe != nil {
			observe(sender, &res)
		}
	}
	res.goodput = float64(ackedInWindow) * 8 / (cfg.duration / 2).Seconds()
	return res
}

func newSimBBR(rttStats *utils.RTTStats, _ *monotime.Time) simSender {
	b := New(rttStats, simPacketSize).(*bbrSender)
	b.randIntN = rand.New(rand.NewPCG(3, 4)).IntN // deterministic, as the link
	return simBBR{b}
}

func newSimReno(rttStats *utils.RTTStats, now *monotime.Time) simSender {
	return simReno{internalcongestion.NewCubicSender(simClock{now}, rttStats, &utils.ConnectionStats{}, simPacketSize, true, nil)}
}

func observeBBR(s simSender, res *simResult) {
	b := s.(simBBR)
	res.modes[b.mode] = true
	if b.mode == bbrModeProbeBw {
		res.gains[b.pacingGain] = true
	}
}

// Without loss BBR fills the link, goes through all its modes (PROBE_RTT every
// 10 s), cycles its pacing gain, and keeps the queue short.
func TestSimBBRNoLoss(t *testing.T) {
	cfg := simConfig{rate: 100e6, rtt: 40 * time.Millisecond, duration: 30 * time.Second, buffer: 100 * time.Millisecond}
	res := simulate(t, cfg, newSimBBR, observeBBR)
	t.Logf("goodput %.1f Mbit/s, max smoothed RTT %s, max queue %s", res.goodput/1e6, res.maxSRTT, res.maxQueued)
	require.Greater(t, res.goodput, 0.9*cfg.rate)
	for _, m := range []bbrMode{bbrModeStartup, bbrModeDrain, bbrModeProbeBw, bbrModeProbeRtt} {
		require.True(t, res.modes[m], "mode %d", m)
	}
	require.True(t, res.gains[1.25])
	require.True(t, res.gains[0.75])
	require.True(t, res.gains[1.0])
	// BBR's in flight is about twice the BDP (its window gain): the queue holds about one RTT
	require.Less(t, res.maxSRTT, 2*cfg.rtt+cfg.rtt/2)
}

// The case of raycontrol's speed-v1.md, 2.2: random loss of a few in ten
// thousand. NewReno, quic-go's own, collapses; BBR keeps the link full.
func TestSimBBRRandomLoss(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  simConfig
		// how many times NewReno's goodput BBR has at least
		overReno float64
	}{
		{"56ms 0.05%", simConfig{rate: 100e6, rtt: 56 * time.Millisecond, loss: 0.0005, duration: 30 * time.Second, buffer: 100 * time.Millisecond}, 3},
		{"20ms 0.01%", simConfig{rate: 100e6, rtt: 20 * time.Millisecond, loss: 0.0001, duration: 30 * time.Second, buffer: 100 * time.Millisecond}, 1},
		{"56ms 1%", simConfig{rate: 100e6, rtt: 56 * time.Millisecond, loss: 0.01, duration: 30 * time.Second, buffer: 100 * time.Millisecond}, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bbr := simulate(t, tc.cfg, newSimBBR, nil)
			reno := simulate(t, tc.cfg, newSimReno, nil)
			t.Logf("BBR %.1f Mbit/s (%d lost), NewReno %.1f Mbit/s (%d lost)", bbr.goodput/1e6, bbr.lost, reno.goodput/1e6, reno.lost)
			require.Greater(t, bbr.goodput, 0.9*tc.cfg.rate)
			require.Greater(t, bbr.goodput, tc.overReno*reno.goodput)
		})
	}
}
