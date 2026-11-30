package self_test

// fork: Config.CongestionControl end to end (FORK.md, section 1).

import (
	"context"
	"io"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/congestion"
	"github.com/quic-go/quic-go/congestion/bbr"
	"github.com/quic-go/quic-go/testutils/simnet"

	"github.com/stretchr/testify/require"
)

// windowCC is the simplest working controller: a fixed window, no pacing. It
// counts what it is told.
type windowCC struct {
	mu                     sync.Mutex
	sent, acked, lost      int
	events                 int
	neutered, appLimited   int
	inFlight               congestion.ByteCount
	initialMaxDatagramSize congestion.ByteCount
	hasRTTStats            bool
}

func (c *windowCC) TimeUntilSend(congestion.ByteCount) congestion.Time { return 0 }
func (c *windowCC) HasPacingBudget(congestion.Time) bool               { return true }
func (c *windowCC) CanSend(b congestion.ByteCount) bool                { return b < 64*1200 }
func (c *windowCC) GetCongestionWindow() congestion.ByteCount          { return 64 * 1200 }
func (c *windowCC) SetMaxDatagramSize(congestion.ByteCount)            {}

func (c *windowCC) OnPacketSent(_ congestion.Time, _ congestion.ByteCount, _ congestion.PacketNumber, _ congestion.ByteCount, isRetransmittable bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if isRetransmittable {
		c.sent++
	}
}

func (c *windowCC) OnCongestionEvent(ev congestion.CongestionEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events++
	c.acked += len(ev.Acked)
	c.lost += len(ev.Lost)
	c.inFlight = ev.BytesInFlight
}

func (c *windowCC) OnPacketNeutered(congestion.PacketNumber) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.neutered++
}

func (c *windowCC) OnAppLimited(congestion.ByteCount) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.appLimited++
}

func TestCongestionControlConfig(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rtt = 20 * time.Millisecond
		var dropped atomic.Int32 // both links send
		router := &droppingRouter{Drop: func(simnet.Packet) bool {
			if rand.IntN(100) == 0 { // 1 %
				dropped.Add(1)
				return true
			}
			return false
		}}
		clientConn, serverConn, closeFn := newSimnetLinkWithRouter(t, rtt, router)
		defer closeFn(t)

		var ccs []*windowCC
		serverConf := getQuicConfig(&quic.Config{
			// called on the connection's goroutine: it records, the test asserts
			CongestionControl: func(rttStats congestion.RTTStats, size congestion.ByteCount) congestion.CongestionControl {
				cc := &windowCC{initialMaxDatagramSize: size, hasRTTStats: rttStats != nil}
				ccs = append(ccs, cc)
				return cc
			},
		})
		ln, err := quic.Listen(serverConn, getTLSConfig(), serverConf)
		require.NoError(t, err)
		defer ln.Close()

		data := GeneratePRData(4 << 20)
		sconnChan := make(chan *quic.Conn, 1)
		go func() {
			conn, err := ln.Accept(context.Background())
			if err != nil {
				return
			}
			sconnChan <- conn
			str, err := conn.OpenStream()
			if err != nil {
				return
			}
			str.Write(data)
			str.Close()
		}()

		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		conn, err := quic.Dial(ctx, clientConn, serverConn.LocalAddr(), getTLSClientConfig(), getQuicConfig(nil))
		require.NoError(t, err)
		defer conn.CloseWithError(0, "")
		str, err := conn.AcceptStream(ctx)
		require.NoError(t, err)
		got, err := io.ReadAll(str)
		require.NoError(t, err)
		require.Equal(t, data, got)
		sconn := <-sconnChan
		// a CONNECTION_CLOSE can be dropped: close both ends
		defer sconn.CloseWithError(0, "")

		// one controller, for the server's connection; the client's has NewReno
		require.Len(t, ccs, 1)
		cc := ccs[0]

		cc.mu.Lock()
		defer cc.mu.Unlock()
		require.Equal(t, congestion.ByteCount(1280), cc.initialMaxDatagramSize)
		require.True(t, cc.hasRTTStats)
		require.Greater(t, cc.sent, (4<<20)/1500)
		require.NotZero(t, cc.events)
		require.NotZero(t, dropped.Load())
		require.NotZero(t, cc.lost)
		// a packet is acknowledged, lost or neutered once
		require.LessOrEqual(t, cc.acked+cc.lost+cc.neutered, cc.sent)
		require.Greater(t, cc.acked, cc.sent*9/10)
	})
}

// fork: BBR (congestion/bbr) on the server, over a lossy simulated link.
func TestCongestionControlBBR(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rtt = 50 * time.Millisecond
		router := &droppingRouter{Drop: func(simnet.Packet) bool { return rand.IntN(100) == 0 }} // 1 %
		clientConn, serverConn, closeFn := newSimnetLinkWithRouter(t, rtt, router)
		defer closeFn(t)

		ln, err := quic.Listen(serverConn, getTLSConfig(), getQuicConfig(&quic.Config{CongestionControl: bbr.New}))
		require.NoError(t, err)
		defer ln.Close()

		data := GeneratePRData(8 << 20)
		sconnChan := make(chan *quic.Conn, 1)
		go func() {
			conn, err := ln.Accept(context.Background())
			if err != nil {
				return
			}
			sconnChan <- conn
			str, err := conn.OpenStream()
			if err != nil {
				return
			}
			str.Write(data)
			str.Close()
		}()

		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		conn, err := quic.Dial(ctx, clientConn, serverConn.LocalAddr(), getTLSClientConfig(), getQuicConfig(nil))
		require.NoError(t, err)
		defer conn.CloseWithError(0, "")
		str, err := conn.AcceptStream(ctx)
		require.NoError(t, err)
		got, err := io.ReadAll(str)
		require.NoError(t, err)
		require.Equal(t, data, got)
		sconn := <-sconnChan
		defer sconn.CloseWithError(0, "")

		stats := sconn.ConnectionStats()
		require.NotZero(t, stats.PacketsLost)
		require.NotZero(t, stats.CongestionWindow)
	})
}
