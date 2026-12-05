# What this fork carries

The fork is upstream [quic-go/quic-go](https://github.com/quic-go/quic-go) **v0.66.0** (`d08d866`) plus the changes
below (branch `raycontrol/v0.66.0`), for raycontrol's naive HTTP/3 server (`internal/h3serve`). The changes were first
made on v0.64.1 (branch `raycontrol/v0.64.1`, which stays: raycontrol's releases before this one are built from its
pins) and ported here in arngory/quic-go#5; "The port to v0.66.0" below says what the port changed. The module path stays
`github.com/quic-go/quic-go`, so that a `replace` swaps the fork in for everything in a build that imports quic-go.
Each change is written to be rebased: new files where it could be, and in upstream's files only the narrow hooks
listed here. A hook is marked `// fork` in the code.

After a rebase, run what "Tests" names for each change.

## 1. A congestion controller of the application's: `Config.CongestionControl`

Why: upstream quic-go has one congestion controller, NewReno (`renoSender`; `cubicSender` with `reno` set up to
v0.64.1), and it collapses on
a lossy path. In raycontrol's lab (500 Mbit/s, RTT 56 ms, 0.05 % loss) a download over quic-go fell from 334 to
20–30 Mbit/s within seconds and stayed there, while TCP with BBR on the same link held 452 (raycontrol
`docs/spec/speed-v1.md`, §2.2). The fork lets the application put another controller in its place.

### The hook

- `congestion/interface.go` (new, public): `congestion.CongestionControl`, the interface; `congestion.NewFunc`, which
  makes one for a connection from its RTT statistics and its initial packet size. The model is quiche's
  `SendAlgorithmInterface`, which quiche's BBR is written against: one `OnCongestionEvent` for everything an ACK (or
  the loss timer) decides, with the packets acknowledged and lost in it, rather than NewReno's call per packet. The
  types are aliases of quic-go's own (`ByteCount`, `PacketNumber`, `Time`), as `quic.StreamID` is, so nothing is
  converted on the way.
- `Config.CongestionControl` (`interface.go`, copied in `populateConfig`, `config.go`): a `congestion.NewFunc`.
  Unset, nothing changes: NewReno, as upstream, with ECN as upstream.
- `internal/ackhandler/congestion_plugged.go` (new): `pluggedCongestion` sits where the `sentPacketHandler` keeps
  NewReno and takes the same per-packet calls, so the handler's ACK, loss and pacing paths stay upstream's. It
  gathers what one ACK or one firing of the loss timer decides into one `CongestionEvent`, and the handler ends the
  event (`endCongestionEvent`). The internal interface (`internal/congestion.SendAlgorithm`) passes no bytes since
  v0.66.0: `pluggedCongestion` reads the handler's bytes in flight through a pointer (`OnPacketSent`,
  `TimeUntilSend`), and an acknowledged or lost packet reaches it with its size through the handler's
  `congestionAcked` and `congestionLost`, which call upstream's `OnPacketAcked` and `OnCongestionEvent` for NewReno.
- Hooks in `internal/ackhandler/sent_packet_handler.go`: `NewSentPacketHandler` takes the `congestion.NewFunc`
  (nil: NewReno), and makes the controller in `setCongestion`, also used by `MigratedPath`; `congestionAcked` and
  `congestionLost` in place of the two calls of NewReno for an acknowledged and a lost packet; `endCongestionEvent`
  at the end of `ReceivedAck` and of the loss timer in `OnLossDetectionTimeout`; `neuterPacket` where a packet leaves the
  bytes in flight neither acknowledged nor lost (`DropPackets`, `QueueProbePacket`, `ResetForRetry`) and for a lost
  Path MTU probe; `UpdateAppLimited`. `internal/ackhandler/interfaces.go` has `UpdateAppLimited`, and the mock in
  `internal/mocks/ackhandler` is regenerated for it.
- Hooks in `connection.go`: both `NewSentPacketHandler` calls pass `Config.CongestionControl`; after each
  `triggerSending` of the run loop, if a controller is set, `UpdateAppLimited` with `hasPendingData`
  (`congestion_fork.go`, new: packets waiting for the socket, DATAGRAM frames, or stream data that the connection's
  flow control lets out).

### What the controller sees, and why

- **Packet numbers:** quic-go numbers a connection's packets once over all packet number spaces, so a packet number
  names one packet, and the controller sees Initial and Handshake packets too, as NewReno does. Numbers can be
  skipped.
- **Bytes in flight:** `OnPacketSent` gets the bytes in flight *before* the packet (quiche's convention; NewReno gets
  them after it); each event has the bytes before (`PriorInFlight`) and after (`BytesInFlight`) it, so the controller
  need not keep its own count, which a neutered packet would throw off.
- **Neutered packets:** a packet that leaves the bytes in flight without being acknowledged or lost is reported by
  `OnPacketNeutered`: its packet number space dropped with its keys, a Retry, a probe timeout that took its frames for
  a probe packet (`QueueProbePacket`, which upstream does by declaring the packet lost without telling NewReno: quiche
  likewise neuters the crypto packets it retransmits), a lost Path MTU probe (which NewReno is not told about either:
  it is no congestion signal). A later ACK of a neutered packet is not reported.
- **Least unacked:** each event says the smallest packet number reported to the controller that is still in flight,
  so it can forget older state, as quiche's BBR does with `RemoveObsoletePackets(GetLeastUnacked())`.
- **Application-limited:** after every attempt to send, the connection tells the handler whether it still has data
  to send. If it had none while the controller and the pacer would have let it send, and still had none 2 ms later
  (the burst quic-go's pacer allows), `OnAppLimited` is called before the next packet. Below 2 ms the gap is the
  application not keeping up with the pacer between two `Write`s (a stream hands the framer one `Write` at a time),
  not an underused path. A stream blocked by flow control does not count as having data: once its own window is
  used up it leaves the framer's queue (`sendStateIdle`) until a MAX_STREAM_DATA, or a later `Write` or `Close`,
  queues it again, and the next attempt to send takes it out again if the window is still used up; one blocked by
  the connection's window waits outside the queues (`connBlockedStreams`), and the connection's window is checked
  besides. So the samples of a sender limited by the peer's flow control are application-limited, as they should be
  for BBR. (v0.64.1 had an exception: a stream queued again by a `Write` with its window still 0 stayed in the queue,
  counting as having data until the window opened. v0.66.0's framer has none; `TestFramerStreamBlockedNoStreamData`.)
- **Pacing:** the controller paces (`TimeUntilSend`, `HasPacingBudget`), as NewReno does with its pacer; the handler's
  `SendMode` and `TimeUntilSend` ask it, unchanged.
- **ECN:** a connection with a controller of the application's sends no ECN marks (`ECNMode` returns
  `ECNUnsupported`). The interface has no signal for ECN-CE, and a sender that marks ECT has to react to CE (RFC
  9002, 7.1); quiche's BBRv1 likewise turns ECT off (`EnableECT0` returns false). It has no ECN tracker either, so
  v0.66.0's ECN validation changes (revalidation after a migration, CE marks of the old path ignored, lost ACK-only
  packets counted) do not reach it.
- **Packet size:** `SetMaxDatagramSize` only ever raises the size. The one decrease quic-go makes, a client whose
  first Initial was too large for its socket falling back to 1200 bytes, comes before anything was acknowledged: the
  controller is made anew with the smaller size then.
- **RTT:** the controller reads the connection's RTT statistics (`congestion.RTTStats`, read-only), which quic-go
  updates before it reports an ACK.
- **Path migration:** as upstream resets NewReno (RFC 9000, 9.4), the controller is made anew with
  `Config.CongestionControl`, and hears nothing of the packets sent before.
- **Statistics:** `ConnectionStats.CongestionWindow`, `PacketsLost` and `BytesLost` are the `sentPacketHandler`'s since
  v0.66.0, for NewReno and a plugged controller alike: the window is read from the controller after each ACK, loss
  timer, size change and migration. Since v0.66.0 `PacketsLost` and `BytesLost` leave out spurious losses (a packet
  declared lost and then acknowledged) and ECN-CE marks. The controller still hears of every declared loss in the
  event and of none of the spurious ones afterwards (`OnSpuriousLoss` is not passed on, as before), so what BBR sees
  of losses (its recovery, its sampler's bytes lost) is what it saw on v0.64.1; only the statistics differ. NewReno's qlog `congestion_state_updated` events have no counterpart.
- **Threads:** the controller is called from the connection's run loop only.

### Why a `Config` option, not sagernet's `Conn.SetCongestionControl`

sagernet/quic-go (and apernet/quic-go before it) install a controller on a live connection with
`Conn.SetCongestionControl`. A field of `Config` fits quic-go's style (`Tracer`, `AllowConnectionWindowIncrease`
are functions there too), is set once for a server (raycontrol's h3serve builds one `quic.Config`), gives the
controller every packet from the first, and is called from the run loop only, where `SetCongestionControl` needs a
lock on every send and ACK and a cut-over (packets sent before it are not reported). As a function rather than an
enum it keeps the controller out of the `quic` package: only a program that imports one links it.

### What was taken from sagernet/quic-go, and how it differs

From sagernet's `dev` branch (`65dfae75`): the idea of an interface beside NewReno, with the quiche-style event
(`453c1059` "feat: custom congestion control interface", by Toby of apernet; `573612a7`, `f57bfedb`: neutered
packets, least unacked, bytes in flight before the packet), application-limited detection (`b5ddb033`, `af607096`:
after each send attempt, held for the pacer's burst), and `aa1e9b2d` (the controller seeded with the connection's
initial packet size: here `NewFunc` is given it). Written anew against v0.64.1, which numbers packets once per
connection and has `OnSpuriousLoss`; differences, besides the `Config` option:

- one interface instead of `CongestionControl` plus `CongestionControlEx`, without the per-packet methods
  (`OnPacketAcked`, `OnCongestionEvent` per packet, `MaybeExitSlowStart`, `OnRetransmissionTimeout`), which the
  quiche-style controller left empty, and without `SetRTTStatsProvider` and the RTT setters;
- `LeastUnacked` and `BytesInFlight` in the event instead of a separate `OnPacketsLost(leastUnacked)` and the
  controller's own count;
- no ECN marks with a plugged controller (sagernet reports CE as a loss of zero bytes, which its BBR ignores, while
  its packets stay ECT-marked);
- `QueueProbePacket` and `ResetForRetry` neuter their packets, and a lost Path MTU probe is neutered (sagernet
  reports none of the three);
- the controller is made anew on a path migration (sagernet keeps it: it could not make another);
- `AckedPacket` has no `SentTime`, which nothing of sagernet's uses.

### Tests

- `internal/ackhandler/congestion_plugged_test.go` (`go test ./internal/ackhandler/ -run TestCongestionControl`):
  NewReno and ECN without the option; the option selects the controller and turns ECN marks off; events (ACK with
  losses, ACK only, loss timer) with their bytes in flight and least unacked; a controller's own account of
  sent = acknowledged + lost + neutered + in flight holds over Initial keys dropped, a probe timeout with
  `QueueProbePacket`, a lost Path MTU probe, a Retry, and an ACK that acknowledges nothing new but a spurious loss,
  whose raised time threshold declares packets lost (a loss-only event); a new controller after a migration; packet
  size raised, lowered before an ACK, lowered after one; application-limited reporting.
- `congestion_fork_test.go` (`go test . -run 'TestConfigCongestionControl|TestFramerStreamBlockedNoStreamData'`): the
  option survives `Clone` and `populateConfig`; a stream blocked by its own flow control is not counted as having
  data.
- `integrationtests/self/congestion_control_test.go` (`go test ./integrationtests/self/ -run TestCongestionControl`):
  a 4 MB download over a simulated link with 1 % loss, the server with a controller of the test's.
- Upstream's tests: `NewSentPacketHandler` takes one argument more in `sent_packet_handler_test.go` (nil), and
  `config_test.go` skips the new function field as it skips the others.

## 2. BBR: `congestion/bbr`

Why: section 1's reason. `bbr.New` is a `congestion.NewFunc`; raycontrol's h3serve sets
`quic.Config{CongestionControl: bbr.New}`.

### Where it is from

quiche's BBRv1 (`bbr_sender.cc`, `bandwidth_sampler.cc` and their helpers; BSD-3-Clause, The Chromium Authors), ported
to Go by Clash.Meta (MetaCubeX/mihomo, `transport/tuic/congestion_v2`; GPL-3.0), taken on and fixed by sing-quic
(SagerNet/sing-quic, `congestion_meta2`; GPL-3.0-or-later, nekohasekai), which is what sing-box and niko-server's
Hysteria2 run on sagernet/quic-go. Ported from sing-quic at `ffca1ff8` (2026-11-30), which has
`5253224` "Fix ACK-only packets consuming pacing budget" (the copy niko-server vendors in
`third_party/sing-quic` does not yet). Hysteria (apernet/hysteria, MIT) carries a sibling of the same code, from which
sing-quic synced its last fixes; sing-quic's copy is the one wired to the event model of section 1, so it is the base.

**License:** `congestion/bbr` is GPL-3.0 (`congestion/bbr/LICENSE`, with quiche's notice in
`congestion/bbr/LICENSE.quiche`); the rest of the fork stays MIT. Version 3, not "3 or later": sing-quic offers its
code under 3 or any later version, but Clash.Meta, which the code comes from, says "released under the GPL-3.0
license" (its README; its LICENSE is the GPL's text, and the files of `congestion_v2` carry no notice), with no "or
later". 3 only is the safer reading of the two. A program that imports `congestion/bbr` is bound
by the GPL. raycontrol is GPL-3.0, so it may; anything else that would take the fork has to know. Each file says
where it is from.

### Files

`congestion/bbr/`: `bbr_sender.go` (quiche's `BbrSender`), `bandwidth_sampler.go` (`BandwidthSampler`,
`MaxAckHeightTracker`), `windowed_filter.go`, `packet_number_indexed_queue.go`, `ringbuffer.go` (quic-go's own ring
buffer with the indexing the queue needs), `pacer.go` (quic-go's token-bucket pacer as it was, driven by BBR's pacing
rate), `bandwidth.go`, `doc.go`.

### What the port changed, and what it left out

- Wired to section 1's interface: `New(rttStats, initialMaxDatagramSize)`; one `OnCongestionEvent(CongestionEvent)`
  instead of `OnCongestionEventEx`; the bytes in flight taken from the event (`BytesInFlight`), not counted down from
  `PriorInFlight`, which a neutered packet in the same event would throw off; `RemoveObsoletePackets(LeastUnacked)`
  where quiche calls it, at the end of the event, instead of sing-quic's separate `OnPacketsLost`; the empty
  per-packet methods (`OnPacketAcked`, `OnPacketLost`, `MaybeExitSlowStart`, `OnRetransmissionTimeout`,
  `SetRTTStatsProvider`) gone.
- **Left out:** sing-quic's BBR profiles (`conservative`, `aggressive`, `ParseProfile`, synced from Hysteria). They are
  Hysteria's tuning, not quiche's; `New` has quiche's defaults, which sing-quic calls `standard` (startup gain 2.885,
  startup window gain 2, window gain 2 in PROBE_BW, 3 rounds without growth to leave STARTUP, no drain-to-target, no
  overshoot detection, no ack aggregation in STARTUP, no overestimate avoidance). The flags they set stay, as quiche
  has them.
- `math/rand` to `math/rand/v2` (the repository's lint): the PROBE_BW start offset is `rand.IntN(7)` (then 1 skipped,
  as quiche), where sing-quic took `rand.Int31n(10000) % 7`, a 10000-sided die folded onto 7 (barely uneven). It is
  drawn through the sender's `randIntN`, so that the tests can seed it.
- The Go 1.20 `Min`/`Max` shims and `golang.org/x/exp/constraints` replaced by the builtins and a local constraint;
  sing's error package gone with `ParseProfile`.
- Dead code dropped for the lint (`unused`): the fields quiche has and the port never set (`isAppLimitedRecovery`,
  `slowerStartup`, `rateBasedStartup`, `maxTrackedPackets`), `setHighCwndGain`, `max_ack_height`,
  `timeDeltaFromBytesAndBandwidth`; `enterStartupMode` without its unused argument. A `switch` on the window keeps a
  `nolint:exhaustive` (a window is no enum). One loop as `go fix` writes it.
- The sampler's queues (the connection state map and the a0 candidates) start empty and grow by doubling from
  8 entries, where quiche and the port made them with 256 each: a fresh sender held 29696 bytes, now 1008, and a
  stranger's handshake that ends before its accept holds as much with BBR as with NewReno (raycontrol's
  `TestPreAcceptHold`: 77 KiB a connection before, 40–41 after; NewReno 39–41). `TestSenderHeap` in
  `congestion/bbr/memory_test.go`.
- And they shrink as they empty (`RingBuffer.PopFront`: below a quarter full, to the smallest power of two at least
  twice the length, not below 8 entries), and let go of their array once empty (the connection state map when nothing
  is left in flight, `clearup`; `Clear`, which the a0 candidates use), where they only grew. An entry of the
  connection state map is 88 bytes, one for each packet in flight: a download with 10000 packets in flight (quic-go's
  `MaxCongestionWindowPackets`) grew it to 16384 entries, and the sender kept 1440000 bytes of it for as long as the
  connection lived, hours for an h3 client, outside raycontrol's memory budget for naive. Now, once the packets are
  acknowledged, it keeps what a fresh sender does (1008). Growing at full and shrinking below a quarter keep both
  amortized O(1); a connection that goes idle and sends again allocates 8 entries again (704 bytes). `TestSenderHeapAfterDownload` and `TestRingBufferShrinks` in `congestion/bbr/memory_test.go`.
  quic-go's own sent packet history (`internal/ackhandler/sent_packet_history.go`, upstream's) also keeps its array
  after such a download: 8 bytes a packet (about 88 KB after 10000), until the connection sends about as many
  packets as the array has left at its end (1265 there); left as upstream has it.

### Review

Read against quiche's `bbr_sender.cc` and `bandwidth_sampler.cc` (the revision sing-quic names,
`e7872fc9`). What it checks, and holds:

- **Pacing gain cycle:** PROBE_BW cycles 1.25, 0.75, then six of 1.0, one phase a min RTT, starting at a random phase
  but the 0.75 one; the 1.25 phase lasts until the bytes in flight reach 1.25 × BDP unless there is loss, the 0.75
  phase ends early once they are down to the BDP. As quiche.
- **Min RTT probing:** the min RTT expires after 10 s without a lower sample; then PROBE_RTT holds the window at 4
  packets until the bytes in flight are below it plus a packet, then for 200 ms and a round trip, and goes back to
  STARTUP or PROBE_BW; not entered when the connection is just leaving quiescence. As quiche. The min RTT is the
  sampler's (ACK time minus send time, with the peer's ACK delay in it), as quiche's.
- **Application-limited:** `OnAppLimited` (ignored while the window is full) starts the sampler's app-limited phase:
  packets sent in it give app-limited samples, which only raise the bandwidth filter, never lower it, and do not count
  for leaving STARTUP; the phase ends with the ACK of a packet sent after it. PROBE_RTT marks its own packets so.
  When the connection calls `OnAppLimited` is section 1's part.
- **Bandwidth sampler:** each acknowledged packet gives min(send rate, ack rate) against the last packet acknowledged
  before it was sent, an infinite send rate when there was none in flight; the estimate is the maximum over 10 round
  trips; ack aggregation (the max ack height, also over 10 rounds) is added to the window once the bandwidth is
  found. Entries are kept until the least unacked packet passes them, as quiche (`RemoveObsoletePackets`).
- **Recovery:** after STARTUP, a loss starts a round of packet conservation (window = bytes in flight + acknowledged),
  then growth, until a round without loss: as quiche's BBRv1. Losses do not lower the bandwidth estimate, which is
  why BBR keeps a lossy link full where NewReno does not.

What it found, fixed here, each with a test in `congestion/bbr/overflow_test.go` that fails without the fix. All
three are bugs of Clash.Meta's port, which sing-quic and Hysteria carry as they are:

- `bytesFromBandwidthAndTimeDelta` multiplied bits per second by nanoseconds in an int64, which overflows from
  1 Gbit/s × 9.2 s (500 Mbit/s × 18 s). The ack aggregation tracker asks it for its epoch, which reaches back to the
  last ACK before an idle period. h3serve sends no keep-alives (`KeepAlivePeriod` 0) and a client pings only while
  it has streams open, so a download, 20–36 s without an ACK, then more is ordinary: the product came out negative,
  about a gigabyte of "extra acked" went into the ack height filter, and the window to its maximum for 10 rounds (a
  queue of megabytes, inflated RTT, losses). `TestAckHeightAfterPause`: 1 Gbit/s, an ACK after 30 s, ack height
  861688418 bytes before the fix, 0 after. quiche computes in microseconds, 1000 times further from it. Now in
  128 bits (`mulDiv`).
- `bdpFromRttAndBandwidth`: the same product, overflowing from 1 Gbit/s × 9.2 s of min RTT; same fix.
- The pacer's budget: bytes per second times nanoseconds since the last packet, which overflows after 147 s idle at
  500 Mbit/s into any value; sing-quic's guard caught only negative ones. One that came out below a packet left the
  connection without budget while `TimeUntilSend` said it could send, so its run loop spun until the product wrapped
  past it. Now in 128 bits, and a full burst after a long idle, as quic-go's own pacer (`timeScaledBandwidth`). Its
  burst size (2 ms at the rate) is the same product, overflowing only from 4.6 TB/s; in 128 bits as well.

And one of the wiring, not of the arithmetic:

- A negative RTT sample. The sampler took `ackTime - sentTime` of each acknowledged packet as an RTT sample, and
  quic-go gives the event the receive time of the packet that carried the ACK. A packet sent while that packet
  waited to be processed has a later send time than the ACK's receive time; if the ACK acknowledges it, the sample
  is negative, and `maybeUpdateMinRtt` keeps it as the min RTT for 10 s (a negative BDP: the window at its minimum).
  Now only a positive sample counts, as quic-go's `RTTStats` drops a non-positive one. `TestNegativeRTTSample`: the
  min RTT was -5 ms before the fix.

What it found and left as it is:

- The window is capped at quic-go's `MaxCongestionWindowPackets` (10000 packets: 12.5 MB at h3serve's 1250 bytes).
  BBR's window in PROBE_BW is 2 × BDP plus the ack height, so a path holds its rate up to RTT ≈ 100 ms at
  500 Mbit/s, 200 ms at 250. quiche caps BBR lower (2000 packets).
- `BandwidthFromDelta` multiplies bytes by 1e9 in a uint64: it overflows from 18 GB in one sample, which does not
  happen.
- The modes are untyped constants (`bbrModeStartup = iota`), harmless.
- PROBE_RTT costs about 2 % of the rate (200 ms at 4 packets every 10 s), as BBRv1 does; BBRv1 is known to take more
  than its share next to loss-based flows (Cubic, Reno) on shallow buffers. Next to TCP BBR it shares the link (the
  lab below).
- ECN: BBRv1 does not react to CE; section 1 turns ECN off for it.

### Tests

- `congestion/bbr/bbr_sender_test.go` (`go test ./congestion/bbr/`): Hysteria's two `SetMaxDatagramSize` tests (MIT,
  attributed in the file; sing-quic has no tests); `New` has quiche's defaults; app-limited samples do not lower the
  estimate.
- `congestion/bbr/sim_test.go`: BBR, and quic-go's NewReno beside it, on a simulated bottleneck (100 Mbit/s, a
  100 ms drop-tail buffer, random loss) in virtual time. Without loss BBR fills the link, passes through STARTUP,
  DRAIN, PROBE_BW (gains 1.25, 0.75, 1) and PROBE_RTT, and keeps the smoothed RTT under 2.5 RTT. With random loss
  (56 ms 0.05 %, 20 ms 0.01 %, 56 ms 1 %) it keeps over 90 % of the link, while NewReno falls to 15.9, 82.3 and
  2.9 Mbit/s. The link's losses and BBR's gain cycle are seeded, so the test is deterministic. Over 20 other seeds
  BBR had 98.4 (no loss), 98.1, 98.6 and 97.2–97.3 Mbit/s, the smoothed RTT without loss at most 52.4 ms (the bound
  is 100), and NewReno 9.7–17.4, 72.7–96.6 and 2.5–3.5: the thresholds are BBR over 90 Mbit/s, and over 3 times,
  1 time and 10 times NewReno's. On v0.66.0 NewReno is upstream's `renoSender`, driven through its new calls; the
  seeded run gives the same numbers as on v0.64.1, BBR's and NewReno's.
- `congestion/bbr/overflow_test.go`: what the review found, below: the overflows (with `mulDiv`'s saturation and the
  pacer's burst), the ack height after a pause, a negative RTT sample.
- The test files carry the package's license; `bbr_sender_test.go` also carries Hysteria's MIT notice in full for
  its two tests.
- `integrationtests/self/congestion_control_test.go`, `TestCongestionControlBBR`: an 8 MB download from a server with
  `bbr.New` over a simulated link with 1 % loss.

### Lab

The decisive test, as raycontrol's speed-v1.md, 2.2 measured the collapse: 2026-11-30, on raycontrol's test node CZ
(1 vCPU), two network namespaces joined by a veth, netem on both ends (half the RTT each way, the loss each way,
500 Mbit/s, `limit 100000`), TCP with the kernel's BBR in the namespaces. One download from a server in one namespace
to a client in the other, 30 s, Mbit/s each second: the bench is a one-file program (TCP, or QUIC set as h3serve is
but for 2 bytes: 1252-byte packets, where h3serve has 1250 over IPv4 and 1230 over IPv6; no PMTUD; windows up to
6/15 MiB; `-cc reno|bbr` sets `Config.CongestionControl` on the server), built against this branch at `8b893f08`.
QUIC NewReno is upstream's behaviour (the option unset).

| RTT, loss | TCP BBR | QUIC NewReno (upstream) | QUIC BBR (this fork) |
|---|---|---|---|
| 20 ms, 0 % | 463.8 | 471.7 | 464.5 |
| 20 ms, 0.01 % | 464.6 | 318.7 (474 until 4 s, then 151–449, falling) | 464.4 |
| 20 ms, 0.05 % | 462.3 | 158.0 (474 until 3 s, then 289, 256, 51–152) | 464.4 |
| 56 ms, 0 % | 456.1 | 467.5 | 457.7 |
| 56 ms, 0.01 % | 455.4 | 139.1 (432 at 2 s, down to 54–76 from 20 s) | 450.8 |
| 56 ms, 0.05 % (as ru↔CZ) | 440.7 | 58.4 (335 at 2 s, 14–33 from 11 s) | 428.3 |

QUIC BBR holds the link where NewReno collapses, as TCP BBR does. Its one dip every 10 s (340–370 Mbit/s for a
second) is PROBE_RTT. At 56 ms 0.05 % its seconds after the start are 410–485, but for the PROBE_RTT ones.

Fairness, one QUIC BBR download and one TCP BBR download at once on the same link, 40 s, average Mbit/s:

| RTT, loss | QUIC BBR | TCP BBR |
|---|---|---|
| 56 ms, 0.05 % | 216.4 | 249.1 |
| 20 ms, 0 % | 211.9 | 259.7 |
| 56 ms, 0 % | 239.6 | 226.6 |

Neither starves the other; the sum is the link. At 20 ms without loss QUIC starts ahead (about 270 to 190 in the
first 5 s) and ends behind (about 160 to 320 in the last 5): two BBRv1 flows drift like this as their bandwidth probes
and PROBE_RTTs interleave; 40 s does not show where it settles.

## 3. How much of a stream was read: `ReceiveStream.ReadOffset`

Why: a plain RESET_STREAM (no RESET_STREAM_AT) discards what was received and not read yet: `Read` returns the
reset at once (`isRemoteCancellationEffective`). Niko up to 1.69.1 ends every upload with STOP_SENDING and
RESET_STREAM, a close as well as a reset, and raycontrol's naive node passes such an end on to the destination as a
FIN only when nothing was dropped; a tail the reset dropped is a RST (arngory/raycontrol#192). The final size was
known (`SetReceiveFinalSizeCallback`); how much the application had read was not.

### The hook

- `receive_stream.go`: `ReceiveStream.ReadOffset`, `readPos` under the stream's lock. `stream.go`:
  `Stream.ReadOffset`, its receive side's. Both marked `// fork`.

### Tests

`go test -run TestReceiveStreamReadOffset .`: 2 bytes of 6 read, a Peek moves nothing, a reset of final size 6 leaves
the offset at 2 against a final size of 6.

## The port to v0.66.0

2026-12-01, from `raycontrol/v0.64.1` at `b917f11` onto upstream's tag v0.66.0 (`d08d866`, 239 commits after v0.64.1),
one commit for each of the old branch's, with the same titles but for "on v0.66.0":

- **deps** (arngory/quic-go#2): v0.66.0 still requires golang.org/x/net v0.56.0; v0.57.0 as before.
- **congestion: a pluggable controller and BBR** (arngory/quic-go#1): two conflicts, both in
  `sent_packet_handler.go` and its test, from upstream's rework of `internal/congestion`: Cubic is gone, NewReno is
  `renoSender`, and `SendAlgorithm` lost the bytes of `OnPacketSent`, `OnPacketAcked`, `OnCongestionEvent` and
  `TimeUntilSend` and the debug interface; the connection's statistics moved to the `sentPacketHandler`. Section 1's
  hook now hands `pluggedCongestion` what the interface no longer carries (the bytes in flight by pointer, a packet's
  size through `congestionAcked` and `congestionLost`) and leaves the statistics to the handler. What the controller
  hears is unchanged, call by call; `congestion/bbr` is byte for byte the old branch's but `sim_test.go`'s NewReno
  adapter.
- **the sampler's queues allocated on first use** (arngory/quic-go#3) and **shrink as they empty**
  (arngory/quic-go#4): no conflicts. `congestion_fork.go`'s comment follows v0.66.0's framer (section 1,
  application-limited), with `TestFramerStreamBlockedNoStreamData`.
- This file.

Upstream changes that meet the fork's, and what they do to it:

- `internal/congestion`'s interface and the statistics: above. `PacketsLost` and `BytesLost` no longer count
  spurious losses (quic-go/quic-go#6169); BBR hears of losses as before (section 1, statistics).
- ECN: revalidated after a migration, CE marks for the old path ignored (quic-go/quic-go#6206,
  quic-go/quic-go#6219), and validation fixes (quic-go/quic-go#6149 and others): none of it runs with a plugged
  controller, which has no ECN.
- The framer: streams blocked by flow control leave the send queues (quic-go/quic-go#6357), and DATA_BLOCKED goes
  out only when a stream has data: section 1's application-limited detection has no exception left.
- DATAGRAM frames packed several to a packet and sent after control frames and retransmissions
  (quic-go/quic-go#5961, quic-go/quic-go#5970): `hasPendingData` still counts a queued DATAGRAM as data.
- The run loop no longer stalls when the send queue frees up between two checks (quic-go/quic-go#6223): the
  `UpdateAppLimited` hook stays after `triggerSending`, where it was.
- NewReno's pacer now starts at the connection's packet size rather than 1280 bytes; BBR's own pacer always did.
- `MaxCongestionWindowPackets` is still 10000 (section 2, review).

Tests on the port: `go test -race ./...` in the root module, all packages passing; `go generate` up to date
(`.github/workflows/go-generate.sh`); the BBR simulation and memory tests as on the old branch
(`TestSenderHeap` 1008 bytes a sender).

Lab, old branch against this one (2026-12-01, a 48-core workstation, not CZ): the bench of section 2's lab, built
once against `b917f11` and once against this branch; two network namespaces of an unprivileged user namespace joined
by a veth, netem on both ends as in section 2 (500 Mbit/s, `limit 100000`); QUIC BBR only, one 30 s download a run,
the two builds in turn, three runs each. Average Mbit/s:

| RTT, loss | `b917f11` (v0.64.1) | this branch (v0.66.0) |
|---|---|---|
| 56 ms, 0.05 % | 416.4, 424.1, 428.2 | 422.0, 424.2, 410.2 |
| 20 ms, 0.01 % | 464.5, 464.3, 464.3 | 464.5, 464.4, 463.8 |
| 56 ms, 0 % | 452.3, 457.9, 458.0 | 456.0, 458.0, 457.1 |

The same within a run's spread, PROBE_RTT's dip every 10 s in both. CZ's 1-vCPU lab is the one section 2 reports.

## CI

- **Checks** (`.github/workflows/checks.yml`, new, as raycontrol's, niko-server's and arngory/Xray-core's): "Commit
  messages" (`.github/scripts/bare-refs.py`: no bare `#N` in the commits, the title or the description of a pull
  request; in a fork GitHub links a bare `#N` to upstream's issues, so write `arngory/quic-go#N`) and "Secrets"
  (gitleaks, rules in `.gitleaks.toml`, findings that are no secret in `.gitleaksignore`). Both take the pull
  request's own commits (its first parents), not upstream's, whose `(#NNNN)` are upstream's own links. A pull request
  that changes the checks themselves is merged by the owner.
- **Kept as upstream has them**, on every push and pull request, but without macOS: `unit.yml` (Linux and Windows;
  Go 1.26 and 1.27; race on Linux), `integration.yml` (Linux and Windows). macOS is deferred (raycontrol's owner,
  2026-11-30): its runners keep not showing up for these repositories, and a job left queued or cancelled marks pull
  requests red with nothing failing; put `macos` back in both matrices when they are reliable. Then `lint.yml`
  (golangci-lint, `go mod tidy`, `go fix`, the code generators, gcassert, govulncheck on pull requests),
  `cross-compile.yml`, and `govulncheck.yml` (scheduled: GitHub runs no schedule in a fork until it is turned on).
  Their Codecov uploads are off (`if: false`): the fork has no Codecov token.
- **Off, by hand only** (their triggers commented out, `workflow_dispatch` left; put the triggers back to turn one
  on): `build-interop-docker.yml` (pushes quic-go's interop image to Docker Hub), `clusterfuzz-coverage.yml`,
  `clusterfuzz-lite-batch.yml`, `clusterfuzz-lite-pr.yml`, `clusterfuzz-lite-prune.yml` (upstream's OSS-Fuzz and
  Codecov credentials, and their corpus in quic-go/clusterfuzzlite-storage), `codspeed.yml` (CodSpeed's own
  runners). Each says why at its `on:`.
- **New in v0.66.0, kept on as upstream has it:** `bsd.yml` (pull requests and pushes to `master`/`release-*`): the
  tests of `internal/udp`, cross-compiled and run in FreeBSD 15.1 and OpenBSD 8.0 VMs on GitHub's Linux runners
  (`cross-platform-actions/action`, pinned by commit), no secrets. raycontrol runs on Linux only; turn it off like the
  ones above if its VMs prove unreliable. The Go build cache actions upstream added (`.github/actions/go-cache-*`)
  save and prune caches only on pushes to `master`, which the fork's branches are not.

## Who pins it

raycontrol takes the fork by a `replace` of upstream's module in its `go.mod`, by commit (a pseudo-version of this
branch), so that its naive h3 server (`internal/h3serve`) can set `CongestionControl: bbr.New`. raycontrol
v0.37.1, the first release with the fork, pins `raycontrol/v0.64.1` at `b917f11` (arngory/raycontrol#153); the
releases after it pin this branch, at its head once pushed. A release is rebuilt from its pin, so the branches that
hold pins are never rewritten or deleted.

## Working on it

- `raycontrol/<upstream version>` is the fork's branch. A change goes there by a pull request from a branch of its
  own, with its tests and its section in this file.
- A new upstream version is a new branch: upstream's tag with the fork's commits on it, one by one
  (`git switch -c raycontrol/vX.Y.Z vX.Y.Z`, then `git cherry-pick` each of the previous branch's commits after its
  base, as was done for v0.66.0). Conflicts to expect: the arguments of `NewSentPacketHandler` (here and in its
  tests), the places in `sent_packet_handler.go` that call the controller, `internal/congestion`'s interface, which
  `pluggedCongestion` implements, and the run loop in `connection.go`. Then `go generate ./...` (the mock of
  `SentPacketHandler`; `.github/workflows/go-generate.sh` checks it as lint does), and the tests named in each
  section. The old branch stays: raycontrol's releases are built from their pins.
