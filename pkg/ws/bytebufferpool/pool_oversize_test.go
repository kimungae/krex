package bytebufferpool

import (
	"runtime"
	"testing"
)

func TestPoolPutSkipsOverMaxBufferPutSize(t *testing.T) {
	for _, tt := range []struct {
		name     string
		length   int
		capacity int
	}{
		{"just_over_limit_small_len", 200, maxBufferPutSize + 1},
		{"16MiB", 16 << 20, 16 << 20},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := Pool{}
			b := &ByteBuffer{B: make([]byte, tt.length, tt.capacity)}
			b.B[0] = 'x'
			p.Put(b)
			if p.calls != ([steps]uint64{}) {
				t.Fatalf("oversized Put recorded histogram: %v", p.calls)
			}
			if p.defaultSize != 0 || p.maxSize != 0 {
				t.Fatalf("defaultSize/maxSize=%d/%d; want 0/0", p.defaultSize, p.maxSize)
			}
			if len(b.B) != tt.length || cap(b.B) != tt.capacity || b.B[0] != 'x' {
				t.Fatalf("oversized buffer mutated: len=%d cap=%d byte=%q", len(b.B), cap(b.B), b.B[:1][0])
			}
			if got := p.Get(); cap(got.B) != 0 {
				t.Fatalf("oversized buffer was retained: Get cap=%d; want 0", cap(got.B))
			}
		})
	}
}

func TestPoolPutRepeatedOversizedDoesNotCalibrateOrPool(t *testing.T) {
	p := Pool{}
	big := &ByteBuffer{B: make([]byte, 16<<20)}
	for i := 0; i <= calibrateCallsThreshold; i++ {
		p.Put(big)
	}
	if p.calls != ([steps]uint64{}) {
		t.Fatalf("oversized Puts recorded histogram: %v", p.calls)
	}
	if p.defaultSize != 0 || p.maxSize != 0 {
		t.Fatalf("defaultSize/maxSize=%d/%d; want 0/0", p.defaultSize, p.maxSize)
	}
	if len(big.B) != 16<<20 || cap(big.B) != 16<<20 {
		t.Fatalf("oversized buffer mutated: len=%d cap=%d", len(big.B), cap(big.B))
	}
	if got := p.Get(); cap(got.B) != 0 {
		t.Fatalf("oversized buffer was retained: Get cap=%d; want 0", cap(got.B))
	}
}

func TestPoolPutOversizedIgnoredAlongsideSmall(t *testing.T) {
	p := Pool{}
	big := &ByteBuffer{B: make([]byte, 16<<20)}
	p.Put(big)
	small := &ByteBuffer{B: make([]byte, 200)}
	for i := 0; i <= calibrateCallsThreshold; i++ {
		small.B = small.B[:200]
		p.Put(small)
	}
	if p.defaultSize != 256 || p.maxSize != 256 {
		t.Fatalf("defaultSize/maxSize=%d/%d; want 256/256", p.defaultSize, p.maxSize)
	}
	if p.calls != ([steps]uint64{}) {
		t.Fatalf("calibration did not drain calls: %v", p.calls)
	}
	if big.Len() != 16<<20 {
		t.Fatalf("oversized buffer mutated: len=%d", big.Len())
	}
}

func TestPoolPutCalibrationParityAtMostMaxBufferPutSize(t *testing.T) {
	for _, size := range []int{200, 4 << 10, 64 << 10, 512 << 10, maxBufferPutSize} {
		name := map[int]string{
			200:              "200B",
			4 << 10:          "4KB",
			64 << 10:         "64KB",
			512 << 10:        "512KB",
			maxBufferPutSize: "1MiB",
		}[size]
		t.Run(name, func(t *testing.T) {
			p := Pool{}
			b := &ByteBuffer{B: make([]byte, size)}
			for i := 0; i <= calibrateCallsThreshold; i++ {
				b.B = b.B[:size]
				p.Put(b)
			}
			want := uint64(minSize) << index(size)
			if p.defaultSize != want || p.maxSize != want {
				t.Fatalf("defaultSize/maxSize=%d/%d; want %d/%d", p.defaultSize, p.maxSize, want, want)
			}
			if p.calls != ([steps]uint64{}) {
				t.Fatalf("calibration did not drain calls: %v", p.calls)
			}
			if b.Len() != 0 {
				t.Fatalf("admitted buffer len=%d; want 0", b.Len())
			}
			runtime.GC()
			runtime.GC()
			if got := p.Get(); uint64(cap(got.B)) != p.defaultSize {
				t.Fatalf("Get from drained pool cap=%d; want defaultSize=%d", cap(got.B), p.defaultSize)
			}
		})
	}
}

func TestPoolPut200BTo4KBGrowthParity(t *testing.T) {
	p := Pool{}
	small := &ByteBuffer{B: make([]byte, 200)}
	for i := 0; i <= calibrateCallsThreshold; i++ {
		small.B = small.B[:200]
		p.Put(small)
	}
	if p.defaultSize != 256 || p.maxSize != 256 {
		t.Fatalf("after 200B: defaultSize/maxSize=%d/%d; want 256/256", p.defaultSize, p.maxSize)
	}
	big := &ByteBuffer{B: make([]byte, 4096)}
	for i := 0; i <= calibrateCallsThreshold; i++ {
		big.B = big.B[:4096]
		p.Put(big)
	}
	if p.defaultSize != 4096 || p.maxSize != 4096 {
		t.Fatalf("after 4KB growth: defaultSize/maxSize=%d/%d; want 4096/4096", p.defaultSize, p.maxSize)
	}
	if p.calls != ([steps]uint64{}) {
		t.Fatalf("calibration did not drain calls: %v", p.calls)
	}
	if big.Len() != 0 {
		t.Fatalf("admitted 4KB buffer len=%d; want 0", big.Len())
	}
}

func TestPoolPutOverLimitAfterCalibratedAtMost1MiB(t *testing.T) {
	p := Pool{}
	atLimit := &ByteBuffer{B: make([]byte, maxBufferPutSize)}
	for i := 0; i <= calibrateCallsThreshold; i++ {
		atLimit.B = atLimit.B[:maxBufferPutSize]
		p.Put(atLimit)
	}
	if p.defaultSize != maxBufferPutSize || p.maxSize != maxBufferPutSize {
		t.Fatalf("defaultSize/maxSize=%d/%d; want %d/%d", p.defaultSize, p.maxSize, maxBufferPutSize, maxBufferPutSize)
	}
	over := &ByteBuffer{B: make([]byte, 200, maxBufferPutSize+1)}
	over.B[0] = 'x'
	p.Put(over)
	if p.calls != ([steps]uint64{}) {
		t.Fatalf("over-limit Put recorded histogram: %v", p.calls)
	}
	if over.Len() != 200 || over.B[0] != 'x' {
		t.Fatalf("over-limit buffer mutated: len=%d byte=%q", over.Len(), over.B[:1][0])
	}
	runtime.GC()
	runtime.GC()
	if got := p.Get(); uint64(cap(got.B)) != maxBufferPutSize {
		t.Fatalf("Get after over-limit Put cap=%d; want %d", cap(got.B), maxBufferPutSize)
	}
}
