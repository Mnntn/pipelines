package dataset

import "testing"

func TestEventAtIsDeterministic(t *testing.T) {
	first := EventAt(42)
	if first != EventAt(42) {
		t.Fatal("EventAt returned different values for the same index")
	}
	if first == EventAt(43) {
		t.Fatal("EventAt returned the same value for different indexes")
	}
}
