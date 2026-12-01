package quic

// fork: Config.CongestionControl (FORK.md, section 1).

import (
	"context"
	"testing"

	"github.com/quic-go/quic-go/congestion"
	"github.com/quic-go/quic-go/internal/protocol"
	"github.com/quic-go/quic-go/internal/wire"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestConfigCongestionControl(t *testing.T) {
	var called int
	newCC := func(congestion.RTTStats, congestion.ByteCount) congestion.CongestionControl {
		called++
		return nil
	}
	c := &Config{CongestionControl: newCC}
	for _, conf := range []*Config{c.Clone(), populateConfig(c)} {
		require.NotNil(t, conf.CongestionControl)
		conf.CongestionControl(nil, 0)
	}
	require.Equal(t, 2, called)
	// unset by default: NewReno
	require.Nil(t, populateConfig(&Config{}).CongestionControl)
}

// A stream blocked by its own flow control leaves the framer's queue, so that
// hasPendingData does not count it: after its STREAM_DATA_BLOCKED, and again
// when a later Write queues it while its window is still exhausted (it gets no
// frame and no new BLOCKED then).
func TestFramerStreamBlockedNoStreamData(t *testing.T) {
	const id protocol.StreamID = 4
	framer := newTestFramer()
	sender := NewMockStreamSender(gomock.NewController(t))
	str := newSendStream(context.Background(), id, sender, newTestStreamFlowControllerWithSendWindow(id, 3), false)
	sender.EXPECT().onHasStreamData(id, str).Do(func(protocol.StreamID, *SendStream) { framer.AddActiveStream(id, str) }).Times(2)

	_, err := str.Write([]byte("foobar"))
	require.NoError(t, err)
	require.True(t, framer.hasStreamData())
	frames, streamFrames, _ := framer.AppendStreamFrames(nil, nil, 1000, protocol.Version1)
	require.Len(t, streamFrames, 1)
	require.Equal(t, []byte("foo"), streamFrames[0].Frame.Data)
	require.Len(t, frames, 1)
	require.IsType(t, &wire.StreamDataBlockedFrame{}, frames[0].Frame)
	require.False(t, framer.hasStreamData())

	// queued again with the window still at 3
	_, err = str.Write([]byte("baz"))
	require.NoError(t, err)
	require.True(t, framer.hasStreamData())
	frames, streamFrames, _ = framer.AppendStreamFrames(nil, nil, 1000, protocol.Version1)
	require.Empty(t, frames)
	require.Empty(t, streamFrames)
	require.False(t, framer.hasStreamData())
}
