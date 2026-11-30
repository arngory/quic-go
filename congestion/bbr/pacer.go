// Ported from sing-quic (github.com/sagernet/sing-quic, congestion_meta2, at
// ffca1ff8aeb0dd69d056e7dafd71dd6f1948bc02), Copyright (C) 2022 by nekohasekai
// <contact-sagernet@sekai.icu>, which took it from Clash.Meta
// (github.com/MetaCubeX/mihomo, transport/tuic/congestion_v2), a port of
// Google's quiche (BSD-3-Clause, LICENSE.quiche). Licensed under the GNU
// General Public License, version 3 (Clash.Meta's "GPL-3.0"; sing-quic's own
// terms add "or any later version"); see LICENSE. FORK.md, section 2, lists
// what was changed in the port.

package bbr

import (
	"math"
	"time"

	"github.com/quic-go/quic-go/congestion"
	"github.com/quic-go/quic-go/internal/monotime"
)

const (
	maxBurstPackets = 10
)

// Pacer implements a token bucket pacing algorithm.
type Pacer struct {
	budgetAtLastSent congestion.ByteCount
	maxDatagramSize  congestion.ByteCount
	lastSentTime     monotime.Time
	getBandwidth     func() congestion.ByteCount // in bytes/s
}

func NewPacer(initialMaxDatagramSize congestion.ByteCount, getBandwidth func() congestion.ByteCount) *Pacer {
	p := &Pacer{
		budgetAtLastSent: maxBurstPackets * initialMaxDatagramSize,
		maxDatagramSize:  initialMaxDatagramSize,
		getBandwidth:     getBandwidth,
	}
	return p
}

func (p *Pacer) SentPacket(sendTime monotime.Time, size congestion.ByteCount) {
	budget := p.Budget(sendTime)
	if size > budget {
		p.budgetAtLastSent = 0
	} else {
		p.budgetAtLastSent = budget - size
	}
	p.lastSentTime = sendTime
}

func (p *Pacer) Budget(now monotime.Time) congestion.ByteCount {
	if p.lastSentTime.IsZero() {
		return p.maxBurstSize()
	}
	// fork: in 128 bits; bytes per second times nanoseconds overflowed 64 after
	// 147 s at 500 Mbit/s, into any value (FORK.md, section 2)
	delta := now.Sub(p.lastSentTime)
	if delta <= 0 {
		return min(p.maxBurstSize(), p.budgetAtLastSent)
	}
	added := congestion.ByteCount(mulDiv(uint64(p.getBandwidth()), uint64(delta), 1e9))
	maxBurst := p.maxBurstSize()
	if added >= maxBurst {
		return maxBurst
	}
	return min(maxBurst, p.budgetAtLastSent+added)
}

func (p *Pacer) maxBurstSize() congestion.ByteCount {
	return max(
		// fork: in 128 bits, as Budget
		congestion.ByteCount(mulDiv(uint64(congestion.MinPacingDelay+time.Millisecond), uint64(p.getBandwidth()), 1e9)),
		maxBurstPackets*p.maxDatagramSize,
	)
}

// TimeUntilSend returns when the next packet should be sent.
// It returns the zero value of time.Time if a packet can be sent immediately.
func (p *Pacer) TimeUntilSend() monotime.Time {
	if p.budgetAtLastSent >= p.maxDatagramSize {
		return monotime.Time(0)
	}
	return p.lastSentTime.Add(max(
		congestion.MinPacingDelay,
		time.Duration(math.Ceil(float64(p.maxDatagramSize-p.budgetAtLastSent)*1e9/
			float64(p.getBandwidth())))*time.Nanosecond,
	))
}

func (p *Pacer) SetMaxDatagramSize(s congestion.ByteCount) {
	p.maxDatagramSize = s
}
