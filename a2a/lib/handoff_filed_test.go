package lib

import (
	"encoding/json"
	"testing"
)

func TestHandoffFiledOfReadsThePositiveCountAlone(t *testing.T) {
	data, _ := json.Marshal(HandoffFiled{Cards: 4})
	zero, _ := json.Marshal(HandoffFiled{Cards: 0})
	for name, tc := range map[string]struct {
		parts []Part
		n     int
		ok    bool
	}{
		"text alone, an older executor's": {[]Part{{Kind: "text", Text: HandoffCards}}, 0, false},
		"text and count":                  {[]Part{{Kind: "text", Text: HandoffCards}, {Kind: "data", Data: data}}, 4, true},
		"a zero count":                    {[]Part{{Kind: "text", Text: HandoffCards}, {Kind: "data", Data: zero}}, 0, false},
		"a data part that is not a count": {[]Part{{Kind: "data", Data: json.RawMessage(`"x"`)}}, 0, false},
	} {
		if n, ok := HandoffFiledOf(tc.parts); n != tc.n || ok != tc.ok {
			t.Errorf("%s: got %d %v, want %d %v", name, n, ok, tc.n, tc.ok)
		}
	}
}
