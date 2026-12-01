// Package congestion is the interface of a congestion controller that replaces
// quic-go's own (NewReno) on a connection, set by Config.CongestionControl.
//
// It is a change of the arngory/quic-go fork, not upstream's: FORK.md, section 1.
// The model is quiche's SendAlgorithmInterface, which the BBR of package
// congestion/bbr was written against: one event for everything an ACK (or the
// loss timer) decides, with the packets acknowledged and lost in it, instead of
// a call per packet.
package congestion

import (
	"time"

	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/protocol"
)

type (
	// ByteCount is a number of bytes.
	ByteCount = protocol.ByteCount
	// PacketNumber is a QUIC packet number. quic-go numbers the packets of a
	// connection once over all packet number spaces, so a packet number names
	// one packet of the connection. Numbers can be skipped (RFC 9000, 21.4).
	PacketNumber = protocol.PacketNumber
	// Time is a point in time on quic-go's monotonic clock.
	Time = monotime.Time
)

const (
	// MaxPacketBufferSize is the largest packet quic-go sends.
	MaxPacketBufferSize = protocol.MaxPacketBufferSize
	// MaxCongestionWindowPackets bounds quic-go's own congestion window, in packets.
	MaxCongestionWindowPackets = protocol.MaxCongestionWindowPackets
	// MinPacingDelay is the shortest delay quic-go's own pacer waits for: below
	// it, packets go out in bursts of that much.
	MinPacingDelay = time.Millisecond
	// TimerGranularity is the granularity of quic-go's timers.
	TimerGranularity = protocol.TimerGranularity
)

// AckedPacket is a packet newly acknowledged in a CongestionEvent.
type AckedPacket struct {
	PacketNumber PacketNumber
	BytesAcked   ByteCount
}

// LostPacket is a packet newly declared lost in a CongestionEvent.
type LostPacket struct {
	PacketNumber PacketNumber
	BytesLost    ByteCount
}

// CongestionEvent is what one ACK frame, or one firing of the loss detection
// timer, tells the controller. The slices are only valid during the call.
type CongestionEvent struct {
	// EventTime is when the ACK was received, or the timer fired.
	EventTime Time
	// PriorInFlight are the bytes in flight before this event, with a lost Path
	// MTU probe that OnPacketNeutered reported during it.
	PriorInFlight ByteCount
	// BytesInFlight are the bytes in flight after it.
	BytesInFlight ByteCount
	// Acked are the packets newly acknowledged, in ascending packet number order.
	Acked []AckedPacket
	// Lost are the packets newly declared lost, in ascending packet number order.
	// The loss of a Path MTU probe is not a congestion signal and is reported
	// through OnPacketNeutered instead.
	Lost []LostPacket
	// LeastUnacked is the smallest packet number reported to the controller that
	// is still in flight, or the next packet number if none is: a controller can
	// forget what it keeps about packets below it.
	LeastUnacked PacketNumber
}

// RTTStats are the connection's RTT measurements. quic-go updates them before
// it reports an ACK to the controller.
type RTTStats interface {
	MinRTT() time.Duration
	LatestRTT() time.Duration
	SmoothedRTT() time.Duration
	MeanDeviation() time.Duration
	MaxAckDelay() time.Duration
	PTO(includeMaxAckDelay bool) time.Duration
}

// A CongestionControl decides when the connection may send: how many bytes it
// may have in flight (the congestion window) and how fast it may send them (the
// pacer). quic-go calls it from the connection's run loop only, never
// concurrently, so it needs no locking.
//
// A connection with a CongestionControl sends no ECN marks: the interface has
// no signal for ECN-CE, and a sender that marks its packets ECT has to react to
// CE (RFC 9002, 7.1). quiche does the same for its BBRv1.
type CongestionControl interface {
	// TimeUntilSend returns when the pacer allows the next packet, the zero
	// Time if it allows one now.
	TimeUntilSend(bytesInFlight ByteCount) Time
	// HasPacingBudget reports whether the pacer allows a full-sized packet now.
	HasPacingBudget(now Time) bool
	// CanSend reports whether the congestion window allows another packet.
	CanSend(bytesInFlight ByteCount) bool
	// GetCongestionWindow returns the congestion window, for the connection's
	// statistics and qlog.
	GetCongestionWindow() ByteCount

	// OnPacketSent is called for every packet sent, but path probes. priorInFlight
	// are the bytes in flight before it; isRetransmittable is false for a packet
	// that is not ack-eliciting, which does not count towards the bytes in flight.
	OnPacketSent(sentTime Time, priorInFlight ByteCount, packetNumber PacketNumber, bytes ByteCount, isRetransmittable bool)
	// OnCongestionEvent reports the packets that an ACK, or the loss detection
	// timer, newly acknowledged or declared lost. It is called only if there is
	// at least one of them.
	OnCongestionEvent(event CongestionEvent)
	// OnPacketNeutered reports a packet, reported to OnPacketSent as
	// retransmittable, that stopped counting towards the bytes in flight without
	// being acknowledged or lost: its packet number space was dropped (or a Retry
	// discarded it), a probe timeout took its frames for a probe packet, or it
	// was a Path MTU probe that was lost. A later ACK of it is not reported.
	OnPacketNeutered(packetNumber PacketNumber)
	// OnAppLimited is called before a packet is sent if the connection had
	// nothing to send although the controller and the pacer allowed it, so that
	// the controller can tell samples of the application's rate from samples of
	// the path's.
	OnAppLimited(bytesInFlight ByteCount)
	// SetMaxDatagramSize is called when Path MTU discovery raises the packet
	// size. It is never called with a smaller size than before: if a client's
	// first Initial is too large for its socket, before anything was
	// acknowledged, quic-go makes a new controller with the smaller size instead.
	SetMaxDatagramSize(size ByteCount)
}

// NewFunc makes the controller of a connection: initialMaxDatagramSize is the
// size of the connection's packets until Path MTU discovery raises it.
// quic-go calls it once when the connection is made and again when the
// connection migrates to a new path, as it resets its own controller then
// (RFC 9000, 9.4).
type NewFunc func(rttStats RTTStats, initialMaxDatagramSize ByteCount) CongestionControl
