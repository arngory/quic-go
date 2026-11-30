package quic

// fork: Config.CongestionControl (FORK.md, section 1).

import (
	"testing"

	"github.com/quic-go/quic-go/congestion"

	"github.com/stretchr/testify/require"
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
