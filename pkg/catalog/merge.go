package catalog

// merge.go — the MERGE update mode's content rule: fold a partial
// submission into a catalog's prior content. Pure content logic, like
// diff.go -- pkg/catalog/publisher calls this to build the catalog it then
// diffs, signs and publishes; nothing here knows what a publisher is.

import (
	"encoding/json"
	"fmt"
)

// Merge folds submitted into prior the way beckn.yaml's MERGE update mode
// describes ("upserts resources by id; existing resources not in this
// request are retained"), returning the resulting full catalog:
//
//   - resources and offers are upserted by id: a submitted item replaces
//     the prior item with the same id whole (no per-field patching), a new
//     id is appended, and every prior item not submitted is kept;
//   - every other top-level field submitted (anything but id/resources/
//     offers) replaces the prior value; fields not submitted are kept.
//
// Merge never removes anything -- deleting an item takes a FULL publish.
// It is exactly Apply with a change that upserts everything submitted and
// removes nothing, so it shares Apply's folding rules (order, the optional
// offers field) rather than restating them.
func Merge(prior, submitted json.RawMessage) (json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(submitted, &fields); err != nil {
		return nil, fmt.Errorf("catalog: parsing submitted catalog: %w", err)
	}

	resources, err := upsertsOf(fields, "resources")
	if err != nil {
		return nil, fmt.Errorf("catalog: submitted catalog: %w", err)
	}
	offers, err := upsertsOf(fields, "offers")
	if err != nil {
		return nil, fmt.Errorf("catalog: submitted catalog: %w", err)
	}

	attrs := make(map[string]json.RawMessage, len(fields))
	for field, v := range fields {
		if !catalogAttributeFieldsToSkip[field] {
			attrs[field] = v
		}
	}
	change := ChangeFileDoc{
		Resources: DiffBlock{Upserts: resources},
		Offers:    DiffBlock{Upserts: offers},
	}
	if len(attrs) > 0 {
		// attrs only holds json.RawMessage values from a successful
		// Unmarshal above, so this marshal cannot fail.
		change.Catalog, _ = json.Marshal(attrs)
	}

	merged, err := applyChange(prior, change)
	if err != nil {
		return nil, fmt.Errorf("catalog: merging into prior catalog: %w", err)
	}
	return merged, nil
}

// upsertsOf reads fields[field] as items keyed by id, in submission order,
// with a repeated id resolved last-write-wins -- the same rule Diff applies
// to a submission, so MERGE and FULL agree on which copy of a duplicate
// counts.
func upsertsOf(fields map[string]json.RawMessage, field string) ([]json.RawMessage, error) {
	byID, ids, err := itemsByIDOrdered(fields, field)
	if err != nil {
		return nil, err
	}
	items := make([]json.RawMessage, 0, len(ids))
	for _, id := range ids {
		items = append(items, byID[id])
	}
	return items, nil
}
