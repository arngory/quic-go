package ackhandler

// fork: a congestion controller of the application's (Config.CongestionControl)
// in place of quic-go's own; FORK.md, section 1.

import (
	"github.com/quic-go/quic-go/congestion"
	internalcongestion "github.com/quic-go/quic-go/internal/congestion"
	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/protocol"
	"github.com/quic-go/quic-go/internal/utils"
)

// appLimitedThreshold is how long the connection has to have had nothing to
// send, while the controller and the pacer would have let it, before that
// counts as application-limited. Below it, the gap is the application not
// keeping up with the pacer between two writes (a SendStream hands the framer
// one Write at a time), which is not the path being underused. It is the burst
// quic-go's pacer allows. Taken from sagernet/quic-go.
const appLimitedThreshold = congestion.MinPacingDelay + protocol.TimerGranularity

// pluggedCongestion puts a congestion.CongestionControl where the
// sentPacketHandler keeps its internal controller. The sentPacketHandler calls
// it as it calls NewReno, a call per packet; pluggedCongestion gathers what an
// ACK or the loss timer decides into one congestion.CongestionEvent, which the
// sentPacketHandler ends with endEvent.
type pluggedCongestion struct {
	cc        congestion.CongestionControl
	newCC     congestion.NewFunc
	rttStats  *utils.RTTStats
	connStats *utils.ConnectionStats

	// firstPacketNumber is the first packet number reported to cc. Packets sent
	// before (to the controller this one replaced on a path migration) are not
	// reported to it.
	firstPacketNumber protocol.PacketNumber
	// nextPacketNumber is the packet number after the last one reported to cc.
	nextPacketNumber protocol.PacketNumber
	// maxDatagramSize is the largest datagram size cc was given: it is only
	// ever raised.
	maxDatagramSize protocol.ByteCount
	// acknowledged is set once a packet was reported acknowledged to cc.
	acknowledged bool
	// appLimitedSince is when the connection ran out of data to send while the
	// controller and the pacer allowed sending, zero while it has data pending,
	// or once it was reported.
	appLimitedSince monotime.Time

	acked []congestion.AckedPacket
	lost  []congestion.LostPacket
}

var _ internalcongestion.SendAlgorithmWithDebugInfos = &pluggedCongestion{}

func newPluggedCongestion(
	newCC congestion.NewFunc,
	rttStats *utils.RTTStats,
	connStats *utils.ConnectionStats,
	initialMaxDatagramSize protocol.ByteCount,
	firstPacketNumber protocol.PacketNumber,
) *pluggedCongestion {
	p := &pluggedCongestion{
		cc:                newCC(rttStats, initialMaxDatagramSize),
		newCC:             newCC,
		rttStats:          rttStats,
		connStats:         connStats,
		firstPacketNumber: firstPacketNumber,
		nextPacketNumber:  firstPacketNumber,
		maxDatagramSize:   initialMaxDatagramSize,
	}
	p.connStats.CongestionWindow.Store(uint64(p.cc.GetCongestionWindow()))
	return p
}

func (p *pluggedCongestion) reports(pn protocol.PacketNumber) bool {
	return pn >= p.firstPacketNumber
}

func (p *pluggedCongestion) TimeUntilSend(bytesInFlight protocol.ByteCount) monotime.Time {
	return p.cc.TimeUntilSend(bytesInFlight)
}

func (p *pluggedCongestion) HasPacingBudget(now monotime.Time) bool {
	return p.cc.HasPacingBudget(now)
}

func (p *pluggedCongestion) CanSend(bytesInFlight protocol.ByteCount) bool {
	return p.cc.CanSend(bytesInFlight)
}

func (p *pluggedCongestion) GetCongestionWindow() protocol.ByteCount {
	return p.cc.GetCongestionWindow()
}

// OnPacketSent is given the bytes in flight with the packet, as NewReno is;
// the controller is given them without it.
func (p *pluggedCongestion) OnPacketSent(
	sentTime monotime.Time,
	bytesInFlight protocol.ByteCount,
	pn protocol.PacketNumber,
	bytes protocol.ByteCount,
	isRetransmittable bool,
) {
	priorInFlight := bytesInFlight
	if isRetransmittable {
		priorInFlight -= bytes
	}
	// The application can run out of data again before this: appLimitedSince
	// stays until the connection has data pending (UpdateAppLimited).
	if !p.appLimitedSince.IsZero() && sentTime.Sub(p.appLimitedSince) >= appLimitedThreshold {
		p.cc.OnAppLimited(priorInFlight)
		p.appLimitedSince = 0
	}
	p.cc.OnPacketSent(sentTime, priorInFlight, pn, bytes, isRetransmittable)
	p.nextPacketNumber = pn + 1
}

func (p *pluggedCongestion) OnPacketAcked(pn protocol.PacketNumber, ackedBytes, _ protocol.ByteCount, _ monotime.Time) {
	if !p.reports(pn) {
		return
	}
	p.acked = append(p.acked, congestion.AckedPacket{PacketNumber: pn, BytesAcked: ackedBytes})
}

// OnCongestionEvent is called for a lost packet, and with no bytes for an
// ECN-CE mark, which does not happen: a connection with a plugged controller
// sends no ECN marks.
func (p *pluggedCongestion) OnCongestionEvent(pn protocol.PacketNumber, lostBytes, _ protocol.ByteCount) {
	if lostBytes == 0 {
		return
	}
	// as NewReno counts them
	p.connStats.PacketsLost.Add(1)
	p.connStats.BytesLost.Add(uint64(lostBytes))
	if !p.reports(pn) {
		return
	}
	p.lost = append(p.lost, congestion.LostPacket{PacketNumber: pn, BytesLost: lostBytes})
}

func (p *pluggedCongestion) OnPacketNeutered(pn protocol.PacketNumber) {
	if p.reports(pn) {
		p.cc.OnPacketNeutered(pn)
	}
}

// hasEvent reports whether there is an event for endEvent to report.
func (p *pluggedCongestion) hasEvent() bool {
	return len(p.acked) > 0 || len(p.lost) > 0
}

// endEvent reports what was acknowledged and lost since the last call, if
// anything was.
func (p *pluggedCongestion) endEvent(eventTime monotime.Time, priorInFlight, bytesInFlight protocol.ByteCount, leastUnacked protocol.PacketNumber) {
	if !p.hasEvent() {
		return
	}
	p.cc.OnCongestionEvent(congestion.CongestionEvent{
		EventTime:     eventTime,
		PriorInFlight: priorInFlight,
		BytesInFlight: bytesInFlight,
		Acked:         p.acked,
		Lost:          p.lost,
		LeastUnacked:  leastUnacked,
	})
	if len(p.acked) > 0 {
		p.acknowledged = true
	}
	clear(p.acked)
	clear(p.lost)
	p.acked = p.acked[:0]
	p.lost = p.lost[:0]
	p.connStats.CongestionWindow.Store(uint64(p.cc.GetCongestionWindow()))
}

// SetMaxDatagramSize passes a larger size on. A smaller one comes from a client
// whose first Initial was too large for its socket (quic-go then falls back to
// 1200 bytes), before anything was acknowledged: the controller, which has
// learned nothing yet, is made anew with the smaller size and told about the
// packets from here on. A smaller size after an acknowledgement does not come
// from quic-go; it would be ignored, so that a controller is never given a
// smaller size than before.
func (p *pluggedCongestion) SetMaxDatagramSize(s protocol.ByteCount) {
	switch {
	case s > p.maxDatagramSize:
		p.maxDatagramSize = s
		p.cc.SetMaxDatagramSize(s)
	case s < p.maxDatagramSize && !p.acknowledged:
		p.maxDatagramSize = s
		p.cc = p.newCC(p.rttStats, s)
		p.firstPacketNumber = p.nextPacketNumber
		clear(p.acked)
		clear(p.lost)
		p.acked = p.acked[:0]
		p.lost = p.lost[:0]
	default:
		return
	}
	p.connStats.CongestionWindow.Store(uint64(p.cc.GetCongestionWindow()))
}

// What NewReno does here, a controller of this interface does by itself from
// the events, or not at all.
func (p *pluggedCongestion) MaybeExitSlowStart()                  {}
func (p *pluggedCongestion) OnSpuriousLoss(protocol.PacketNumber) {}
func (p *pluggedCongestion) OnRetransmissionTimeout(bool)         {}
func (p *pluggedCongestion) InSlowStart() bool                    { return false }
func (p *pluggedCongestion) InRecovery() bool                     { return false }
