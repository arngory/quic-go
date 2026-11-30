// Ported from sing-quic (github.com/sagernet/sing-quic, congestion_meta2, at
// ffca1ff8aeb0dd69d056e7dafd71dd6f1948bc02), Copyright (C) 2022 by nekohasekai
// <contact-sagernet@sekai.icu>, which took it from Clash.Meta
// (github.com/MetaCubeX/mihomo, transport/tuic/congestion_v2), a port of
// Google's quiche (BSD-3-Clause, LICENSE.quiche). Licensed under the GNU
// General Public License, version 3 (Clash.Meta's "GPL-3.0"; sing-quic's own
// terms add "or any later version"); see LICENSE. FORK.md, section 2, lists
// what was changed in the port.

package bbr

// minRingBufferSize is the capacity of a ring buffer's first allocation.
const minRingBufferSize = 8

// A RingBuffer is a ring buffer.
// It allocates on its first PushBack, then only when it is full, doubling its
// capacity: a connection that sends a few packets holds a few entries.
// It shrinks as it empties: when a PopFront leaves it less than a quarter
// full, to the smallest power of two that is at least twice its length (half
// its capacity), but not below minRingBufferSize; Clear makes it that small.
// A connection keeps what a download made it hold only while the download
// lasts (fork: FORK.md, section 2). Between growing when full and shrinking
// below a quarter there is room for half a capacity of pushes and a quarter
// of pops, so each copy is paid for by as many operations as it copies, and
// both stay amortized O(1).
//
// Growing and shrinking move the elements: a pointer from Front, Back or
// Offset is valid until the next PushBack, PopFront or Clear.
type RingBuffer[T any] struct {
	ring             []T
	headPos, tailPos int
	full             bool
}

// Len returns the number of elements in the ring buffer.
func (r *RingBuffer[T]) Len() int {
	if r.full {
		return len(r.ring)
	}
	if r.tailPos >= r.headPos {
		return r.tailPos - r.headPos
	}
	return r.tailPos - r.headPos + len(r.ring)
}

// Empty says if the ring buffer is empty.
func (r *RingBuffer[T]) Empty() bool {
	return !r.full && r.headPos == r.tailPos
}

// PushBack adds a new element.
// If the ring buffer is full, its capacity is increased first.
func (r *RingBuffer[T]) PushBack(t T) {
	if r.full || len(r.ring) == 0 {
		r.grow()
	}
	r.ring[r.tailPos] = t
	r.tailPos++
	if r.tailPos == len(r.ring) {
		r.tailPos = 0
	}
	if r.tailPos == r.headPos {
		r.full = true
	}
}

// PopFront returns the next element.
// It must not be called when the buffer is empty, that means that
// callers might need to check if there are elements in the buffer first.
func (r *RingBuffer[T]) PopFront() T {
	if r.Empty() {
		panic("github.com/quic-go/quic-go/internal/utils/ringbuffer: pop from an empty queue")
	}
	r.full = false
	t := r.ring[r.headPos]
	r.ring[r.headPos] = *new(T)
	r.headPos++
	if r.headPos == len(r.ring) {
		r.headPos = 0
	}
	// fork: shrink when less than a quarter full (FORK.md, section 2)
	if n := r.Len(); len(r.ring) > minRingBufferSize && n < len(r.ring)/4 {
		newSize := minRingBufferSize
		for newSize < 2*n {
			newSize *= 2
		}
		r.resize(newSize)
	}
	return t
}

// Offset returns the offset element.
// It must not be called when the buffer is empty, that means that
// callers might need to check if there are elements in the buffer first
// and check if the index larger than buffer length.
func (r *RingBuffer[T]) Offset(index int) *T {
	if r.Empty() || index >= r.Len() {
		panic("github.com/quic-go/quic-go/internal/utils/ringbuffer: offset from invalid index")
	}
	offset := (r.headPos + index) % len(r.ring)
	return &r.ring[offset]
}

// Front returns the front element.
// It must not be called when the buffer is empty, that means that
// callers might need to check if there are elements in the buffer first.
func (r *RingBuffer[T]) Front() *T {
	if r.Empty() {
		panic("github.com/quic-go/quic-go/internal/utils/ringbuffer: front from an empty queue")
	}
	return &r.ring[r.headPos]
}

// Back returns the back element.
// It must not be called when the buffer is empty, that means that
// callers might need to check if there are elements in the buffer first.
func (r *RingBuffer[T]) Back() *T {
	if r.Empty() {
		panic("github.com/quic-go/quic-go/internal/utils/ringbuffer: back from an empty queue")
	}
	return r.Offset(r.Len() - 1)
}

// Grow the maximum size of the queue.
// This method assume the queue is full.
func (r *RingBuffer[T]) grow() {
	newSize := len(r.ring) * 2
	if newSize == 0 {
		newSize = minRingBufferSize // fork: allocated on first use (FORK.md, section 2)
	}
	r.resize(newSize)
}

// resize moves the elements, in order, to the start of a new ring of newSize,
// which must hold them (fork: shared by grow and PopFront's shrinking).
func (r *RingBuffer[T]) resize(newSize int) {
	n := r.Len()
	ring := make([]T, newSize)
	if n > 0 {
		if r.headPos < r.tailPos {
			copy(ring, r.ring[r.headPos:r.tailPos])
		} else {
			headLen := copy(ring, r.ring[r.headPos:])
			copy(ring[headLen:], r.ring[:r.tailPos])
		}
	}
	r.ring = ring
	r.headPos, r.tailPos, r.full = 0, n%newSize, n == newSize
}

// Clear removes all elements.
// fork: and gives back a ring larger than minRingBufferSize, as PopFront
// would when it empties the buffer (FORK.md, section 2).
func (r *RingBuffer[T]) Clear() {
	if len(r.ring) > minRingBufferSize {
		r.ring = make([]T, minRingBufferSize)
	} else {
		clear(r.ring)
	}
	r.headPos, r.tailPos, r.full = 0, 0, false
}
