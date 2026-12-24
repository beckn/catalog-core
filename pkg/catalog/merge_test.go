package catalog

import (
	"encoding/json"
	"reflect"
	"testing"
)

// fieldsOf decodes a catalog into its top-level fields.
func fieldsOf(t *testing.T, doc []byte) map[string]json.RawMessage {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(doc, &m); err != nil {
		t.Fatalf("parsing catalog: %v", err)
	}
	return m
}

// idsOf returns the ids of doc's field array, in order.
func idsOf(t *testing.T, doc []byte, field string) []string {
	t.Helper()
	var items []json.RawMessage
	if raw, ok := fieldsOf(t, doc)[field]; ok {
		if err := json.Unmarshal(raw, &items); err != nil {
			t.Fatalf("parsing %s: %v", field, err)
		}
	}
	ids := make([]string, 0, len(items))
	for _, item := range items {
		id, err := ItemID(item)
		if err != nil {
			t.Fatalf("%s item: %v", field, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// itemOf returns the item with id from doc's field array, or nil.
func itemOf(t *testing.T, doc []byte, field, id string) json.RawMessage {
	t.Helper()
	var items []json.RawMessage
	if err := json.Unmarshal(fieldsOf(t, doc)[field], &items); err != nil {
		t.Fatalf("parsing %s: %v", field, err)
	}
	for _, item := range items {
		if got, _ := ItemID(item); got == id {
			return item
		}
	}
	return nil
}

// TestMerge_KeepsPriorItemsAndAppendsNew is the issue #1 scenario: a
// submission naming only new items must keep every prior one.
func TestMerge_KeepsPriorItemsAndAppendsNew(t *testing.T) {
	prior := []byte(`{"id":"CAT-1","descriptor":{"name":"Shop"},"resources":[{"id":"r-001"}],"offers":[{"id":"o-001","price":50}]}`)
	submitted := []byte(`{"id":"CAT-1","descriptor":{"name":"Shop"},"resources":[{"id":"r-002"}],"offers":[{"id":"o-002","price":40}]}`)

	merged, err := Merge(prior, submitted)
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if got, want := idsOf(t, merged, "resources"), []string{"r-001", "r-002"}; !reflect.DeepEqual(got, want) {
		t.Errorf("resources = %v, want %v", got, want)
	}
	if got, want := idsOf(t, merged, "offers"), []string{"o-001", "o-002"}; !reflect.DeepEqual(got, want) {
		t.Errorf("offers = %v, want %v", got, want)
	}
}

func TestMerge_ResubmittedIDReplacesWholeItemInPlace(t *testing.T) {
	prior := []byte(`{"id":"CAT-1","descriptor":{"name":"Shop"},"resources":[{"id":"r-001","name":"Rice","stock":5},{"id":"r-002","name":"Wheat"}],"offers":[{"id":"o-001","price":50,"currency":"INR"}]}`)
	submitted := []byte(`{"id":"CAT-1","descriptor":{"name":"Shop"},"resources":[{"id":"r-001","name":"Brown Rice"}],"offers":[{"id":"o-001","price":45}]}`)

	merged, err := Merge(prior, submitted)
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if got, want := idsOf(t, merged, "resources"), []string{"r-001", "r-002"}; !reflect.DeepEqual(got, want) {
		t.Errorf("resources = %v, want %v (r-001 replaced in place)", got, want)
	}
	// Whole-item replacement: fields the resubmitted item leaves out are gone.
	if got := itemOf(t, merged, "resources", "r-001"); !jsonEqual(got, json.RawMessage(`{"id":"r-001","name":"Brown Rice"}`)) {
		t.Errorf("r-001 = %s, want the resubmitted item exactly", got)
	}
	if got := itemOf(t, merged, "offers", "o-001"); !jsonEqual(got, json.RawMessage(`{"id":"o-001","price":45}`)) {
		t.Errorf("o-001 = %s, want the resubmitted offer exactly", got)
	}
}

func TestMerge_OverlaysSubmittedAttributesKeepsTheRest(t *testing.T) {
	prior := []byte(`{"id":"CAT-1","descriptor":{"name":"Shop"},"isActive":false,"validity":{"end":"2027-01-01"},"resources":[{"id":"r-001"}]}`)
	submitted := []byte(`{"id":"CAT-OTHER","descriptor":{"name":"Shop 2"},"resources":[]}`)

	merged, err := Merge(prior, submitted)
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	fields := fieldsOf(t, merged)
	checks := map[string]string{
		"descriptor": `{"name":"Shop 2"}`,    // submitted: replaced
		"isActive":   `false`,                // not submitted: kept
		"validity":   `{"end":"2027-01-01"}`, // not submitted: kept
		"id":         `"CAT-1"`,              // identity: never overlaid
		"resources":  `[{"id":"r-001"}]`,     // empty submission keeps prior items
	}
	for field, want := range checks {
		if !jsonEqual(fields[field], json.RawMessage(want)) {
			t.Errorf("%s = %s, want %s", field, fields[field], want)
		}
	}
}

func TestMerge_NoOffersOnEitherSideAddsNoOffersField(t *testing.T) {
	prior := []byte(`{"id":"CAT-1","descriptor":{"name":"Master"},"resources":[{"id":"r-001"}]}`)
	submitted := []byte(`{"id":"CAT-1","descriptor":{"name":"Master"},"resources":[{"id":"r-002"}]}`)

	merged, err := Merge(prior, submitted)
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if _, ok := fieldsOf(t, merged)["offers"]; ok {
		t.Errorf("merged catalog gained an offers field: %s", merged)
	}
}

// TestMerge_DuplicateSubmittedIDLastWins matches Diff's rule for a
// submission repeating an id, so MERGE and FULL agree on which copy counts.
func TestMerge_DuplicateSubmittedIDLastWins(t *testing.T) {
	prior := []byte(`{"id":"CAT-1","descriptor":{"name":"Shop"},"resources":[]}`)
	submitted := []byte(`{"id":"CAT-1","descriptor":{"name":"Shop"},"resources":[{"id":"r-001","v":1},{"id":"r-001","v":2}]}`)

	merged, err := Merge(prior, submitted)
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if got, want := idsOf(t, merged, "resources"), []string{"r-001"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("resources = %v, want %v", got, want)
	}
	if got := itemOf(t, merged, "resources", "r-001"); !jsonEqual(got, json.RawMessage(`{"id":"r-001","v":2}`)) {
		t.Errorf("r-001 = %s, want the last submitted copy", got)
	}
}

func TestMerge_Errors(t *testing.T) {
	valid := []byte(`{"id":"CAT-1","descriptor":{"name":"Shop"},"resources":[]}`)
	cases := map[string]struct{ prior, submitted []byte }{
		"invalid submitted JSON":     {valid, []byte(`{`)},
		"invalid prior JSON":         {[]byte(`{`), valid},
		"submitted item missing id":  {valid, []byte(`{"id":"CAT-1","resources":[{"name":"no id"}]}`)},
		"submitted resources not []": {valid, []byte(`{"id":"CAT-1","resources":{}}`)},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Merge(c.prior, c.submitted); err == nil {
				t.Error("expected an error")
			}
		})
	}
}
