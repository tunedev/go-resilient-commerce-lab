package mockpay

import (
	"sync"
	"testing"
	"time"
)

// TestRecordConcurrentCallsMintExactlyOneChargeID calls the unexported
// record directly rather than through HTTP: the race it targets is a window
// of a few hundred nanoseconds around a single map write, far shorter than
// an HTTP round trip even on loopback, so driving it through Register and an
// httptest.Server never manages to hit that window. It would pass if the
// check for an existing charge and the write that creates one were not under
// the same lock hold, since two callers released at the same instant could
// then both see no existing charge and each store their own.
func TestRecordConcurrentCallsMintExactlyOneChargeID(t *testing.T) {
	p := New(time.Now)
	const n = 50

	ids := make([]string, n)

	var ready, release sync.WaitGroup
	ready.Add(n)
	release.Add(1)

	var wg sync.WaitGroup
	wg.Add(n)
	for i := range n {
		go func(i int) {
			defer wg.Done()
			ready.Done()
			release.Wait()
			ids[i] = p.record("key_concurrent", statusSucceeded).id
		}(i)
	}
	ready.Wait()
	release.Done()
	wg.Wait()

	first := ids[0]
	for i, id := range ids {
		if id != first {
			t.Errorf("charge_id[%d] = %q, want %q: concurrent calls minted more than one id", i, id, first)
		}
	}
}
