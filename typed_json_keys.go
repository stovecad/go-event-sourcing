package eventsourcing

import (
	"bytes"
	"unicode/utf8"
)

type jsonKeyCheck uint8

const (
	jsonKeysUnique jsonKeyCheck = iota
	jsonKeysDuplicate
	jsonKeysNeedDecoder
)

// checkUnescapedJSONKeys requires input already accepted by json.Valid. It
// compares UTF-8 keys as slices of the input, without decoding member values.
// Escapes, invalid UTF-8 keys and larger objects use the standard token walk.
func checkUnescapedJSONKeys(payload []byte) jsonKeyCheck {
	if bytes.IndexByte(payload, '\\') >= 0 {
		return jsonKeysNeedDecoder
	}
	walk := unescapedJSONKeyWalk{payload: payload}
	return walk.value()
}

type unescapedJSONKeyWalk struct {
	payload []byte
	offset  int
}

func (w *unescapedJSONKeyWalk) value() jsonKeyCheck {
	w.skipSpace()
	switch w.payload[w.offset] {
	case '{':
		return w.object()
	case '[':
		w.offset++
		w.skipSpace()
		if w.payload[w.offset] == ']' {
			w.offset++
			return jsonKeysUnique
		}
		for {
			if check := w.value(); check != jsonKeysUnique {
				return check
			}
			if w.afterValue(']') {
				return jsonKeysUnique
			}
		}
	case '"':
		w.quoted()
	default:
		for w.offset < len(w.payload) {
			switch w.payload[w.offset] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return jsonKeysUnique
			}
			w.offset++
		}
	}
	return jsonKeysUnique
}

func (w *unescapedJSONKeyWalk) object() jsonKeyCheck {
	w.offset++
	w.skipSpace()
	if w.payload[w.offset] == '}' {
		w.offset++
		return jsonKeysUnique
	}

	var keys [8][]byte
	for i := range keys {
		key := w.quoted()
		if !utf8.Valid(key) {
			return jsonKeysNeedDecoder
		}
		for _, previous := range keys[:i] {
			if bytes.Equal(key, previous) {
				return jsonKeysDuplicate
			}
		}
		keys[i] = key
		w.skipSpace()
		w.offset++ // colon
		if check := w.value(); check != jsonKeysUnique {
			return check
		}
		if w.afterValue('}') {
			return jsonKeysUnique
		}
		w.skipSpace()
	}
	return jsonKeysNeedDecoder
}

func (w *unescapedJSONKeyWalk) quoted() []byte {
	start := w.offset + 1
	end := start + bytes.IndexByte(w.payload[start:], '"')
	w.offset = end + 1
	return w.payload[start:end]
}

// In valid input, a member or array element is followed by a comma or end.
func (w *unescapedJSONKeyWalk) afterValue(end byte) bool {
	w.skipSpace()
	done := w.payload[w.offset] == end
	w.offset++
	return done
}

func (w *unescapedJSONKeyWalk) skipSpace() {
	for w.offset < len(w.payload) {
		switch w.payload[w.offset] {
		case ' ', '\t', '\n', '\r':
			w.offset++
		default:
			return
		}
	}
}
