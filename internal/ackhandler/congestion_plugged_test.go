package ackhandler

// fork: the tests of Config.CongestionControl's hook (FORK.md, section 1).

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/quic-go/quic-go/congestion"
	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/protocol"
	"github.com/quic-go/quic-go/internal/utils"
	"github.com/quic-go/quic-go/internal/wire"

	"github.com/stretchr/testify/require"
)

// accountingCC is a controller that keeps the account a controller can keep
// from the interface: every retransmittable packet it was told about is
// acknowledged, lost or neutered once, or still in flight.
type accountingCC struct {
	t *testing.T
	// strict: the controller was told about every packet in flight (not so for one
	// made anew while packets were in flight)
	strict bool

	rttStats        congestion.RTTStats
	maxDatagramSize congestion.ByteCount
	cwnd            congestion.ByteCount

	inFlight map[congestion.PacketNumber]congestion.ByteCount
	sent     []congestion.PacketNumber
	events   []congestion.CongestionEvent
	neutered []congestion.PacketNumber
	// neuteredBytes were neutered since the last packet sent or event: a Path MTU
	// probe lost in an event is neutered within it, and counts in its PriorInFlight
	neuteredBytes congestion.ByteCount
	appLimits     []congestion.ByteCount
	sizes         []congestion.ByteCount
}

func newAccountingCC(t *testing.T, rttStats congestion.RTTStats, size congestion.ByteCount) *accountingCC {
	return &accountingCC{
		t:               t,
		strict:          true,
		rttStats:        rttStats,
		maxDatagramSize: size,
		cwnd:            1 << 20,
		inFlight:        make(map[congestion.PacketNumber]congestion.ByteCount),
	}
}

func (c *accountingCC) bytesInFlight() congestion.ByteCount {
	var n congestion.ByteCount
	for _, b := range c.inFlight {
		n += b
	}
	return n
}

func (c *accountingCC) TimeUntilSend(congestion.ByteCount) congestion.Time { return 0 }
func (c *accountingCC) HasPacingBudget(congestion.Time) bool               { return true }
func (c *accountingCC) CanSend(b congestion.ByteCount) bool                { return b < c.cwnd }
func (c *accountingCC) GetCongestionWindow() congestion.ByteCount          { return c.cwnd }

func (c *accountingCC) OnPacketSent(_ congestion.Time, priorInFlight congestion.ByteCount, pn congestion.PacketNumber, bytes congestion.ByteCount, isRetransmittable bool) {
	if c.strict {
		require.Equal(c.t, c.bytesInFlight(), priorInFlight, "prior in flight of packet %d", pn)
	}
	c.neuteredBytes = 0
	c.sent = append(c.sent, pn)
	if isRetransmittable {
		c.inFlight[pn] = bytes
	}
}

func (c *accountingCC) take(pn congestion.PacketNumber, bytes congestion.ByteCount) {
	b, ok := c.inFlight[pn]
	require.True(c.t, ok, "packet %d is not in flight", pn)
	require.Equal(c.t, b, bytes)
	delete(c.inFlight, pn)
}

func (c *accountingCC) OnCongestionEvent(ev congestion.CongestionEvent) {
	require.NotZero(c.t, len(ev.Acked)+len(ev.Lost), "an empty event")
	if c.strict {
		require.Equal(c.t, c.bytesInFlight()+c.neuteredBytes, ev.PriorInFlight)
	}
	for _, p := range ev.Acked {
		c.take(p.PacketNumber, p.BytesAcked)
	}
	for _, p := range ev.Lost {
		c.take(p.PacketNumber, p.BytesLost)
	}
	if c.strict {
		require.Equal(c.t, c.bytesInFlight(), ev.BytesInFlight)
	}
	for pn := range c.inFlight {
		require.GreaterOrEqual(c.t, pn, ev.LeastUnacked)
	}
	// keep a copy: the slices are only valid during the call
	ev.Acked = append([]congestion.AckedPacket(nil), ev.Acked...)
	ev.Lost = append([]congestion.LostPacket(nil), ev.Lost...)
	c.events = append(c.events, ev)
	c.neuteredBytes = 0
}

func (c *accountingCC) OnPacketNeutered(pn congestion.PacketNumber) {
	b, ok := c.inFlight[pn]
	require.True(c.t, ok, "neutered packet %d is not in flight", pn)
	delete(c.inFlight, pn)
	c.neuteredBytes += b
	c.neutered = append(c.neutered, pn)
}

func (c *accountingCC) OnAppLimited(b congestion.ByteCount) { c.appLimits = append(c.appLimits, b) }

func (c *accountingCC) SetMaxDatagramSize(s congestion.ByteCount) {
	require.Greater(c.t, s, c.maxDatagramSize)
	c.maxDatagramSize = s
	c.sizes = append(c.sizes, s)
}

// pluggedHandler makes a server's sentPacketHandler with an accountingCC; ccs
// has every controller the factory made.
func pluggedHandler(t *testing.T, enableECN bool) (*sentPacketHandler, *[]*accountingCC, *utils.RTTStats, *utils.ConnectionStats) {
	return pluggedHandlerFor(t, protocol.PerspectiveServer, enableECN)
}

func pluggedHandlerFor(t *testing.T, pers protocol.Perspective, enableECN bool) (*sentPacketHandler, *[]*accountingCC, *utils.RTTStats, *utils.ConnectionStats) {
	var ccs []*accountingCC
	rttStats := utils.NewRTTStats()
	connStats := &utils.ConnectionStats{}
	h := NewSentPacketHandler(
		0,
		1200,
		rttStats,
		connStats,
		true,
		enableECN,
		nil,
		pers,
		func(r congestion.RTTStats, size congestion.ByteCount) congestion.CongestionControl {
			require.Same(t, rttStats, r)
			cc := newAccountingCC(t, r, size)
			ccs = append(ccs, cc)
			return cc
		},
		nil,
		utils.DefaultLogger,
	).(*sentPacketHandler)
	return h, &ccs, rttStats, connStats
}

func sendPing(h *sentPacketHandler, now monotime.Time, encLevel protocol.EncryptionLevel, size protocol.ByteCount) protocol.PacketNumber {
	pn := h.PopPacketNumber(encLevel.PacketNumberSpace())
	h.SentPacket(now, pn, protocol.InvalidPacketNumber, nil, []Frame{{Frame: &wire.PingFrame{}}}, encLevel, protocol.ECNNon, size, false, false)
	return pn
}

func TestCongestionControlDefaultIsNewReno(t *testing.T) {
	h := NewSentPacketHandler(0, 1200, utils.NewRTTStats(), &utils.ConnectionStats{}, true, true, nil,
		protocol.PerspectiveServer, nil, nil, utils.DefaultLogger).(*sentPacketHandler)
	require.Nil(t, h.plugged)
	require.Equal(t, "*congestion.renoSender", fmt.Sprintf("%T", h.congestion))
	h.DropPackets(protocol.EncryptionInitial, monotime.Now())
	h.DropPackets(protocol.EncryptionHandshake, monotime.Now())
	require.Equal(t, protocol.ECT0, h.ECNMode(true))
	// a no-op without a plugged controller
	h.UpdateAppLimited(monotime.Now(), false)
}

func TestCongestionControlSelected(t *testing.T) {
	h, ccs, _, connStats := pluggedHandler(t, true)
	require.Len(t, *ccs, 1)
	require.Equal(t, congestion.ByteCount(1200), (*ccs)[0].maxDatagramSize)
	require.Same(t, h.plugged, h.congestion)
	require.Equal(t, uint64(1<<20), connStats.CongestionWindow.Load())
	// no ECN marks without a CE signal
	h.DropPackets(protocol.EncryptionInitial, monotime.Now())
	h.DropPackets(protocol.EncryptionHandshake, monotime.Now())
	require.Equal(t, protocol.ECNUnsupported, h.ECNMode(true))
}

func TestCongestionControlEvents(t *testing.T) {
	h, ccs, _, connStats := pluggedHandler(t, false)
	cc := (*ccs)[0]
	now := monotime.Now()

	// Initial packets, dropped with their keys: neutered
	i1 := sendPing(h, now, protocol.EncryptionInitial, 1200)
	h.DropPackets(protocol.EncryptionInitial, now)
	require.Equal(t, []congestion.PacketNumber{i1}, cc.neutered)
	h.DropPackets(protocol.EncryptionHandshake, now)

	var pns []protocol.PacketNumber
	for range 10 {
		now = now.Add(time.Millisecond)
		pns = append(pns, sendPing(h, now, protocol.Encryption1RTT, 1000))
	}
	require.Equal(t, protocol.ByteCount(10000), h.bytesInFlight)

	// 2 to 4 acknowledged, 0 and 1 lost by the packet threshold: one event
	now = now.Add(50 * time.Millisecond)
	_, err := h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(slices.Clone(pns[2:5])...)}, protocol.Encryption1RTT, now)
	require.NoError(t, err)
	require.Len(t, cc.events, 1)
	ev := cc.events[0]
	require.Equal(t, now, ev.EventTime)
	require.Equal(t, protocol.ByteCount(10000), ev.PriorInFlight)
	require.Equal(t, protocol.ByteCount(5000), ev.BytesInFlight)
	require.Equal(t, []congestion.LostPacket{{PacketNumber: pns[0], BytesLost: 1000}, {PacketNumber: pns[1], BytesLost: 1000}}, ev.Lost)
	require.Equal(t, []congestion.AckedPacket{
		{PacketNumber: pns[2], BytesAcked: 1000}, {PacketNumber: pns[3], BytesAcked: 1000}, {PacketNumber: pns[4], BytesAcked: 1000},
	}, ev.Acked)
	require.Equal(t, pns[5], ev.LeastUnacked)
	require.Equal(t, int64(2), connStats.PacketsLost.Load())
	require.Equal(t, int64(2000), connStats.BytesLost.Load())

	// 7 acknowledged; 5 and 6 are too recent to be lost, the loss timer is set
	now = now.Add(time.Millisecond)
	_, err = h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(pns[2], pns[3], pns[4], pns[7])}, protocol.Encryption1RTT, now)
	require.NoError(t, err)
	require.Len(t, cc.events, 2)
	require.Empty(t, cc.events[1].Lost)
	require.Equal(t, pns[5], cc.events[1].LeastUnacked)

	// the loss timer declares 5, then 6 lost: loss-only events
	require.NoError(t, h.OnLossDetectionTimeout(h.GetLossDetectionTimeout()))
	require.Len(t, cc.events, 3)
	ev = cc.events[2]
	require.Empty(t, ev.Acked)
	require.Equal(t, []congestion.LostPacket{{PacketNumber: pns[5], BytesLost: 1000}}, ev.Lost)
	require.Equal(t, protocol.ByteCount(4000), ev.PriorInFlight)
	require.Equal(t, protocol.ByteCount(3000), ev.BytesInFlight)
	require.Equal(t, pns[6], ev.LeastUnacked)
	require.NoError(t, h.OnLossDetectionTimeout(h.GetLossDetectionTimeout()))
	require.Len(t, cc.events, 4)
	require.Equal(t, []congestion.LostPacket{{PacketNumber: pns[6], BytesLost: 1000}}, cc.events[3].Lost)
	require.Equal(t, pns[8], cc.events[3].LeastUnacked)
	require.Equal(t, int64(4), connStats.PacketsLost.Load())
	require.Equal(t, h.bytesInFlight, cc.bytesInFlight())
}

// A probe timeout takes the frames of the oldest packets for its probes and
// drops them from the bytes in flight: the controller hears they were neutered,
// and its account still matches the connection's.
func TestCongestionControlProbeTimeout(t *testing.T) {
	h, ccs, rttStats, _ := pluggedHandler(t, false)
	cc := (*ccs)[0]
	rttStats.UpdateRTT(100*time.Millisecond, 0)
	now := monotime.Now()
	h.DropPackets(protocol.EncryptionInitial, now)
	h.DropPackets(protocol.EncryptionHandshake, now)

	var pns []protocol.PacketNumber
	for range 3 {
		pns = append(pns, sendPing(h, now, protocol.Encryption1RTT, 1000))
	}
	require.NoError(t, h.OnLossDetectionTimeout(h.GetLossDetectionTimeout()))
	require.Equal(t, SendPTOAppData, h.SendMode(now))
	require.True(t, h.QueueProbePacket(protocol.PacketNumberSpaceAppData))
	require.True(t, h.QueueProbePacket(protocol.PacketNumberSpaceAppData))
	require.Equal(t, pns[:2], cc.neutered)
	require.Equal(t, h.bytesInFlight, cc.bytesInFlight())

	now = now.Add(time.Second)
	probe := sendPing(h, now, protocol.Encryption1RTT, 1000)
	require.Equal(t, h.bytesInFlight, cc.bytesInFlight())
	// the ACK of a neutered packet is not reported
	now = now.Add(100 * time.Millisecond)
	_, err := h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(pns[0], pns[2], probe)}, protocol.Encryption1RTT, now)
	require.NoError(t, err)
	require.Len(t, cc.events, 1)
	require.Equal(t, []congestion.AckedPacket{{PacketNumber: pns[2], BytesAcked: 1000}, {PacketNumber: probe, BytesAcked: 1000}}, cc.events[0].Acked)
	require.Empty(t, cc.inFlight)
	require.Zero(t, h.bytesInFlight)
}

// A lost Path MTU probe is no congestion signal: neutered, not lost.
func TestCongestionControlMTUProbeLoss(t *testing.T) {
	h, ccs, _, connStats := pluggedHandler(t, false)
	cc := (*ccs)[0]
	now := monotime.Now()
	h.DropPackets(protocol.EncryptionInitial, now)
	h.DropPackets(protocol.EncryptionHandshake, now)

	probe := h.PopPacketNumber(protocol.PacketNumberSpaceAppData)
	h.SentPacket(now, probe, protocol.InvalidPacketNumber, nil, []Frame{{Frame: &wire.PingFrame{}}}, protocol.Encryption1RTT, protocol.ECNNon, 1400, true, false)
	var pns []protocol.PacketNumber
	for range 4 {
		pns = append(pns, sendPing(h, now, protocol.Encryption1RTT, 1000))
	}
	_, err := h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(slices.Clone(pns)...)}, protocol.Encryption1RTT, now.Add(50*time.Millisecond))
	require.NoError(t, err)
	require.Equal(t, []congestion.PacketNumber{probe}, cc.neutered)
	require.Len(t, cc.events, 1)
	require.Empty(t, cc.events[0].Lost)
	require.Zero(t, connStats.PacketsLost.Load())
	require.Empty(t, cc.inFlight)
}

// A path migration makes a new controller, which hears nothing of the packets
// sent before it.
func TestCongestionControlMigration(t *testing.T) {
	h, ccs, _, _ := pluggedHandler(t, false)
	now := monotime.Now()
	h.DropPackets(protocol.EncryptionInitial, now)
	h.DropPackets(protocol.EncryptionHandshake, now)
	old := sendPing(h, now, protocol.Encryption1RTT, 1000)

	h.MigratedPath(now, 1200)
	require.Len(t, *ccs, 2)
	cc := (*ccs)[1]
	require.Same(t, h.plugged, h.congestion)

	pn := sendPing(h, now, protocol.Encryption1RTT, 1000)
	require.Equal(t, []congestion.PacketNumber{pn}, cc.sent)
	_, err := h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(old, pn)}, protocol.Encryption1RTT, now.Add(10*time.Millisecond))
	require.NoError(t, err)
	require.Len(t, cc.events, 1)
	require.Equal(t, []congestion.AckedPacket{{PacketNumber: pn, BytesAcked: 1000}}, cc.events[0].Acked)
	require.Empty(t, (*ccs)[0].events)
}

func TestCongestionControlMaxDatagramSize(t *testing.T) {
	t.Run("raised", func(t *testing.T) {
		h, ccs, _, _ := pluggedHandler(t, false)
		h.SetMaxDatagramSize(1300)
		h.SetMaxDatagramSize(1300)
		require.Equal(t, []congestion.ByteCount{1300}, (*ccs)[0].sizes)
	})

	// A client whose first Initial was too large falls back to 1200 bytes
	// before anything was acknowledged: a new controller with that size.
	t.Run("lowered before an ACK", func(t *testing.T) {
		h, ccs, _, _ := pluggedHandler(t, false)
		h.SetMaxDatagramSize(1300)
		now := monotime.Now()
		first := sendPing(h, now, protocol.EncryptionInitial, 1300)
		h.SetMaxDatagramSize(1200)
		require.Len(t, *ccs, 2)
		cc := (*ccs)[1]
		cc.strict = false // the first packet is in flight, but not its
		require.Equal(t, congestion.ByteCount(1200), cc.maxDatagramSize)
		pn := sendPing(h, now, protocol.EncryptionInitial, 1200)
		require.Equal(t, []congestion.PacketNumber{pn}, cc.sent)
		_, err := h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(first, pn)}, protocol.EncryptionInitial, now.Add(10*time.Millisecond))
		require.NoError(t, err)
		require.Equal(t, []congestion.AckedPacket{{PacketNumber: pn, BytesAcked: 1200}}, cc.events[0].Acked)
	})

	t.Run("lowered after an ACK", func(t *testing.T) {
		h, ccs, _, _ := pluggedHandler(t, false)
		h.SetMaxDatagramSize(1300)
		now := monotime.Now()
		pn := sendPing(h, now, protocol.EncryptionInitial, 1300)
		_, err := h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(pn)}, protocol.EncryptionInitial, now.Add(10*time.Millisecond))
		require.NoError(t, err)
		h.SetMaxDatagramSize(1200)
		require.Len(t, *ccs, 1)
		require.Equal(t, congestion.ByteCount(1300), (*ccs)[0].maxDatagramSize)
	})
}

func TestCongestionControlAppLimited(t *testing.T) {
	h, ccs, _, _ := pluggedHandler(t, false)
	cc := (*ccs)[0]
	now := monotime.Now()
	h.DropPackets(protocol.EncryptionInitial, now)
	h.DropPackets(protocol.EncryptionHandshake, now)

	sendPing(h, now, protocol.Encryption1RTT, 1000)
	// data pending: not application-limited
	h.UpdateAppLimited(now, true)
	sendPing(h, now.Add(10*time.Millisecond), protocol.Encryption1RTT, 1000)
	require.Empty(t, cc.appLimits)

	// nothing to send for less than the pacer's burst: not reported
	now = now.Add(20 * time.Millisecond)
	h.UpdateAppLimited(now, false)
	sendPing(h, now.Add(appLimitedThreshold/2), protocol.Encryption1RTT, 1000)
	require.Empty(t, cc.appLimits)

	// still nothing after it: reported once, before the packet, with the bytes in flight before it
	sendPing(h, now.Add(appLimitedThreshold), protocol.Encryption1RTT, 1000)
	require.Equal(t, []congestion.ByteCount{3000}, cc.appLimits)
	sendPing(h, now.Add(2*appLimitedThreshold), protocol.Encryption1RTT, 1000)
	require.Len(t, cc.appLimits, 1)

	// congestion-limited is not application-limited
	cc.cwnd = 1000
	now = now.Add(time.Second)
	h.UpdateAppLimited(now, false)
	cc.cwnd = 1 << 20
	sendPing(h, now.Add(time.Second), protocol.Encryption1RTT, 1000)
	require.Len(t, cc.appLimits, 1)
}

// An ACK that acknowledges nothing new, only a packet declared lost before (a
// spurious loss), raises the time threshold, and the losses that then follow
// are a loss-only event.
func TestCongestionControlLossAfterSpuriousLoss(t *testing.T) {
	h, ccs, _, connStats := pluggedHandler(t, false)
	cc := (*ccs)[0]
	t0 := monotime.Now()
	h.DropPackets(protocol.EncryptionInitial, t0)
	h.DropPackets(protocol.EncryptionHandshake, t0)

	var pns []protocol.PacketNumber
	for range 5 {
		pns = append(pns, sendPing(h, t0, protocol.Encryption1RTT, 1000))
	}
	// 4 acknowledged after 40 ms: 0 and 1 lost by the packet threshold, 2 and 3
	// not yet (9/8 of 40 ms is 45 ms)
	_, err := h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(pns[4])}, protocol.Encryption1RTT, t0.Add(40*time.Millisecond))
	require.NoError(t, err)
	require.Len(t, cc.events, 1)
	require.Equal(t, []congestion.LostPacket{{PacketNumber: pns[0], BytesLost: 1000}, {PacketNumber: pns[1], BytesLost: 1000}}, cc.events[0].Lost)

	// 0 arrives after all, 50 ms after it was sent: the packet threshold is off,
	// the time threshold goes to 10/8, and 2 and 3, sent 50 ms ago, are lost
	_, err = h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(pns[0], pns[4])}, protocol.Encryption1RTT, t0.Add(50*time.Millisecond))
	require.NoError(t, err)
	require.True(t, h.packetThresholdDisabled)
	require.Len(t, cc.events, 2)
	ev := cc.events[1]
	require.Empty(t, ev.Acked)
	require.Equal(t, []congestion.LostPacket{{PacketNumber: pns[2], BytesLost: 1000}, {PacketNumber: pns[3], BytesLost: 1000}}, ev.Lost)
	require.Equal(t, protocol.ByteCount(2000), ev.PriorInFlight)
	require.Zero(t, ev.BytesInFlight)
	require.Equal(t, pns[4]+1, ev.LeastUnacked)
	// 4 declared lost, 0 of them spurious: the statistics count 3 since quic-go v0.66.0,
	// while the controller heard of 4 losses, as before
	require.Equal(t, int64(3), connStats.PacketsLost.Load())
	require.Equal(t, int64(3000), connStats.BytesLost.Load())
	require.Empty(t, cc.inFlight)
}

// A Retry discards the client's Initial packets: neutered.
func TestCongestionControlRetry(t *testing.T) {
	h, ccs, _, _ := pluggedHandlerFor(t, protocol.PerspectiveClient, false)
	cc := (*ccs)[0]
	now := monotime.Now()
	p1 := sendPing(h, now, protocol.EncryptionInitial, 1200)
	p2 := sendPing(h, now, protocol.EncryptionInitial, 1200)
	h.ResetForRetry(now.Add(10 * time.Millisecond))
	require.Equal(t, []congestion.PacketNumber{p1, p2}, cc.neutered)
	require.Empty(t, cc.inFlight)
	require.Zero(t, h.bytesInFlight)

	// the Initial sent again after the Retry is reported as before
	p3 := sendPing(h, now.Add(10*time.Millisecond), protocol.EncryptionInitial, 1200)
	_, err := h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(p3)}, protocol.EncryptionInitial, now.Add(20*time.Millisecond))
	require.NoError(t, err)
	require.Equal(t, []congestion.AckedPacket{{PacketNumber: p3, BytesAcked: 1200}}, cc.events[0].Acked)
}
