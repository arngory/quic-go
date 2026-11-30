package quic

// fork: what a congestion controller of the application's (Config.CongestionControl)
// needs from the connection; FORK.md, section 1.

// hasPendingData reports whether the connection has data it would send if the
// congestion controller and the pacer let it: packets waiting for the socket,
// DATAGRAM frames, or stream data the connection's flow control allows. Without
// any, the connection is application-limited. A stream blocked by its own flow
// control does not count: the STREAM_DATA_BLOCKED it sends takes it out of the
// framer's queue until a MAX_STREAM_DATA puts it back. Except one queued again
// by a later Write or Close while its window is still 0: it gets no frame and
// no new BLOCKED (maxDataLen == 0 in popNewStreamFrameForPacket), and stays in
// the queue, counting as having data until the window opens.
func (c *Conn) hasPendingData() bool {
	return c.sendQueue.WouldBlock() ||
		c.datagramQueue.Peek() != nil ||
		(c.framer.hasStreamData() && c.connFlowController.SendWindowSize() > 0)
}

// hasStreamData reports whether a stream has data queued to send, new or to
// retransmit. Unlike HasData, control frames do not count.
func (f *framer) hasStreamData() bool {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	for urgency := range f.incrementalStreams {
		if !f.incrementalStreams[urgency].Empty() || !f.nonIncrementalStreams[urgency].Empty() ||
			!f.retransmissionQueue[urgency].Empty() {
			return true
		}
	}
	return false
}
