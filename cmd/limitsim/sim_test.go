package main

import (
	"testing"
)

func TestSimulation(t *testing.T) {
	one := setup{"memory", 1, false}
	for sc, s := range scenarios {
		for st, name := range strategies {
			r, err := runCell(nil, "", cell{sc, st, one}, 1)
			if err != nil {
				t.Fatalf("%s, %s: %v", s.name, name, err)
			}
			if r.Offered == 0 || r.Offered != r.Finished+r.Rejected+r.Cut+r.Crashed {
				t.Errorf("%s, %s: calls do not add up: %+v", s.name, name, r)
			}
			if r.FalseRejects > r.Rejected {
				t.Errorf("%s, %s: more false rejects than rejects: %+v", s.name, name, r)
			}
			if name == "strict" && (r.Cut > 0 || r.PeakLevel > quota) {
				t.Errorf("%s: strict cut a call off or broke the limit: %+v", s.name, r)
			}
			// One chunk per cut off call can land past the overdraft.
			if (name == "balanced" || name == "balanced + typical") && r.PeakLevel > quota*11/10+int64(r.Cut*chunk) {
				t.Errorf("%s: balanced went past its overdraft: %+v", s.name, r)
			}
			if again, _ := runCell(nil, "", cell{sc, st, one}, 1); again != r {
				t.Errorf("%s, %s: the same seed gave %+v, then %+v", s.name, name, r, again)
			}
		}
	}
}
