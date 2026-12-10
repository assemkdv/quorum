package sandbox

import "bytes"

// limitedBuffer collects output up to max bytes and throws away the rest.
// The first time it overflows, it calls onFull (we use that to stop the
// container, so a program printing forever can't fill our memory or burn CPU).
//
// It implements io.Writer, the standard Go interface for "something you can
// write bytes to": any type with a Write([]byte) (int, error) method.
type limitedBuffer struct {
	buf       bytes.Buffer
	max       int    // 0 means no limit
	onFull    func() // called once, when the limit is first exceeded
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if b.max > 0 {
		room := b.max - b.buf.Len()
		if len(p) > room {
			b.buf.Write(p[:room]) // keep what fits
			if !b.truncated {
				b.truncated = true
				if b.onFull != nil {
					b.onFull()
				}
			}
			// Report that we "wrote" everything, so the copier doesn't treat
			// this as an error; the extra bytes are simply dropped.
			return len(p), nil
		}
	}
	return b.buf.Write(p)
}
