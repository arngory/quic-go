// Package bbr is BBR (version 1) congestion control for quic-go's
// Config.CongestionControl:
//
//	conf := &quic.Config{CongestionControl: bbr.New}
//
// It is quiche's BbrSender and BandwidthSampler (bbr_sender.cc,
// bandwidth_sampler.cc), as Clash.Meta ported them to Go and sing-quic
// (congestion_meta2) took them on, adapted to the interface of package
// congestion. It is a part of the arngory/quic-go fork, not upstream's: FORK.md,
// section 2, has what was changed in the port and what its review found.
//
// Unlike the rest of quic-go (MIT), this package is licensed under the GNU
// General Public License, version 3 or later (LICENSE; quiche's own notice is in
// LICENSE.quiche): a program that imports it is bound by the GPL.
package bbr
