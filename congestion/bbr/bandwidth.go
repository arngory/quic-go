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
	"math/bits"
	"time"

	"github.com/quic-go/quic-go/congestion"
)

const (
	infBandwidth = Bandwidth(math.MaxUint64)
)

// Bandwidth of a connection
type Bandwidth uint64

const (
	// BitsPerSecond is 1 bit per second
	BitsPerSecond Bandwidth = 1
	// BytesPerSecond is 1 byte per second
	BytesPerSecond = 8 * BitsPerSecond
)

// mulDiv returns a*b/c without overflowing in between, at most math.MaxInt64
// (fork: FORK.md, section 2).
func mulDiv(a, b, c uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi >= c {
		return math.MaxInt64
	}
	q, _ := bits.Div64(hi, lo, c)
	return min(q, math.MaxInt64)
}

// BandwidthFromDelta calculates the bandwidth from a number of bytes and a time delta
func BandwidthFromDelta(bytes congestion.ByteCount, delta time.Duration) Bandwidth {
	return Bandwidth(bytes) * Bandwidth(time.Second) / Bandwidth(delta) * BytesPerSecond
}
