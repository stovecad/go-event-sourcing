package eventsourcing

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

// The v1 preimage starts with a namespace. Each field is encoded as its
// decimal byte length, ':', raw bytes, and '/'. The decimal sequence follows.
func lengthDelimitedV1ID(namespace, prefix string, sequence int64, fields ...string) string {
	// Common inputs and the bounded timer identity fit on the stack.
	// append can grow the buffer for longer reactor tenant IDs.
	var scratch [512]byte
	preimage := append(scratch[:0], namespace...)
	for _, field := range fields {
		preimage = strconv.AppendInt(preimage, int64(len(field)), 10)
		preimage = append(preimage, ':')
		preimage = append(preimage, field...)
		preimage = append(preimage, '/')
	}
	preimage = strconv.AppendInt(preimage, sequence, 10)
	digest := sha256.Sum256(preimage)
	var output [16 + 2*sha256.Size]byte // Both v1 prefixes fit in 16 bytes.
	return string(hex.AppendEncode(append(output[:0], prefix...), digest[:]))
}
