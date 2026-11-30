# What this fork carries

The fork is upstream [quic-go/quic-go](https://github.com/quic-go/quic-go) **v0.64.1** (`ed90516`) plus the changes
below (branch `raycontrol/v0.64.1`), for raycontrol's naive HTTP/3 server (`internal/h3serve`). The module path stays
`github.com/quic-go/quic-go`, so that a `replace` swaps the fork in for everything in a build that imports quic-go.
Each change is written to be rebased: new files where it could be, and in upstream's files only the narrow hooks
listed here. A hook is marked `// fork` in the code.

After a rebase, run what "Tests" names for each change.

## 1. A congestion controller of the application's: `Config.CongestionControl`

Why: upstream quic-go has one congestion controller, NewReno (its `cubicSender` with `reno` set), and it collapses on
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
  event (`endCongestionEvent`).
- Hooks in `internal/ackhandler/sent_packet_handler.go`: `NewSentPacketHandler` takes the `congestion.NewFunc`
  (nil: NewReno), and makes the controller in `setCongestion`, also used by `MigratedPath`; `endCongestionEvent` at
  the end of `ReceivedAck` and of the loss timer in `OnLossDetectionTimeout`; `neuterPacket` where a packet leaves the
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
  not an underused path. Not seen: a stream blocked by its own flow control still counts as having data (telling it
  apart would mean asking every stream); one blocked by the connection's does not.
- **Pacing:** the controller paces (`TimeUntilSend`, `HasPacingBudget`), as NewReno does with its pacer; the handler's
  `SendMode` and `TimeUntilSend` ask it, unchanged.
- **ECN:** a connection with a controller of the application's sends no ECN marks (`ECNMode` returns
  `ECNUnsupported`). The interface has no signal for ECN-CE, and a sender that marks ECT has to react to CE (RFC
  9002, 7.1); quiche's BBRv1 likewise turns ECT off (`EnableECT0` returns false).
- **Packet size:** `SetMaxDatagramSize` only ever raises the size. The one decrease quic-go makes, a client whose
  first Initial was too large for its socket falling back to 1200 bytes, comes before anything was acknowledged: the
  controller is made anew with the smaller size then.
- **RTT:** the controller reads the connection's RTT statistics (`congestion.RTTStats`, read-only), which quic-go
  updates before it reports an ACK.
- **Path migration:** as upstream resets NewReno (RFC 9000, 9.4), the controller is made anew with
  `Config.CongestionControl`, and hears nothing of the packets sent before.
- **Statistics:** `ConnectionStats.CongestionWindow`, `PacketsLost` and `BytesLost` are kept as NewReno keeps them.
  NewReno's qlog `congestion_state_updated` events have no counterpart.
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
  `QueueProbePacket` and a lost Path MTU probe; a new controller after a migration; packet size raised, lowered
  before an ACK, lowered after one; application-limited reporting.
- `congestion_fork_test.go` (`go test . -run TestConfigCongestionControl`): the option survives `Clone` and
  `populateConfig`.
- `integrationtests/self/congestion_control_test.go` (`go test ./integrationtests/self/ -run TestCongestionControl`):
  a 4 MB download over a simulated link with 1 % loss, the server with a controller of the test's.
- Upstream's tests: `NewSentPacketHandler` takes one argument more in `sent_packet_handler_test.go` (nil), and
  `config_test.go` skips the new function field as it skips the others.

## Working on it

- `raycontrol/<upstream version>` is the fork's branch. A change goes there by a pull request from a branch of its
  own, with its tests and its section in this file.
- A new upstream version is a new branch: upstream's tag with the fork's commits rebased onto it
  (`git switch -c raycontrol/vX.Y.Z raycontrol/v0.64.1 && git rebase --onto vX.Y.Z v0.64.1`). Conflicts to expect:
  the arguments of `NewSentPacketHandler` (here and in its tests), the places in `sent_packet_handler.go` that call
  the controller, and the run loop in `connection.go`. Then `go generate ./...` (the mock of `SentPacketHandler`), and
  the tests named in each section. The old branch stays: raycontrol's releases are built from their pins.
