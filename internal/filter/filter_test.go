package filter

import "testing"

func TestParsePostgRESTFilters(t *testing.T) {
	expressions, err := Parse("id=gt.0,id=not.lt.100,name=in.(one,two),value=isdistinct.other")
	if err != nil {
		t.Fatal(err)
	}
	if len(expressions) != 4 || expressions[1].Operator != "lt" || !expressions[1].Negate || expressions[2].Value != "one,two" || expressions[3].Operator != "isdistinct" {
		t.Fatalf("unexpected expressions: %#v", expressions)
	}
}

func TestRejectInvalidFilters(t *testing.T) {
	for _, raw := range []string{"undefined", "id=wat.1", "id=in.1,2", "id=eq.1,,name=eq.x"} {
		if _, err := Parse(raw); err == nil {
			t.Errorf("expected %q to fail", raw)
		}
	}
}
