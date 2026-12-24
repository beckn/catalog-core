package publisher

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/beckn/catalog-core/pkg/catalog"
	"github.com/beckn/catalog-core/pkg/catalog/store"
)

func testSigningKey(t *testing.T) (ed25519.PrivateKey, string) {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("generating key: %v", err)
	}
	return priv, "test-key-1"
}

func validCatalogJSON(id string) json.RawMessage {
	return json.RawMessage(`{"id":"` + id + `","descriptor":{"name":"Test Provider"},"provider":{},"resources":[]}`)
}

func mustCatalogWithItems(id string, items ...string) json.RawMessage {
	resources := "["
	for i, itemID := range items {
		if i > 0 {
			resources += ","
		}
		resources += `{"id":"` + itemID + `","descriptor":{"name":"` + itemID + `"}}`
	}
	resources += "]"
	return json.RawMessage(`{"id":"` + id + `","descriptor":{"name":"Test"},"provider":{},"resources":` + resources + `}`)
}

func TestPublish_SingleCatalog_ProducesIndex(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs: []Submission{{
			CatalogID:   "example.test/CAT-1",
			SchemaTypes: []string{"retail"},
			Catalog:     validCatalogJSON("CAT-1"),
		}},
		NextUpdateIn:  14 * 24 * time.Hour,
		PublicBaseURL: "https://cdn.example.test",
		SigningKey:    priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(result.Errors) != 0 {
		t.Fatalf("expected no errors, got %+v", result.Errors)
	}
	if len(result.Reports) != 1 || !result.Reports[0].Changed || result.Reports[0].Version != 1 || result.Reports[0].EntryVersion != 1 {
		t.Fatalf("unexpected reports: %+v", result.Reports)
	}
	if result.Publish.NodeID != "example.test" {
		t.Errorf("result.Publish.NodeID = %q, want example.test", result.Publish.NodeID)
	}
	if result.Publish.NextUpdate == nil {
		t.Error("expected result.Publish.NextUpdate to be set")
	}
	if len(result.Publish.Updates) != 1 || len(result.Publish.Updates[0].SignedEntry) == 0 {
		t.Fatal("expected a non-empty signed entry")
	}

	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Updates[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing catalog entry: %v", err)
	}
	if entry.CatalogID != "example.test/CAT-1" || entry.CatalogType != "REGULAR" {
		t.Fatalf("unexpected catalog entry: %+v", entry)
	}
	if entry.EntryVersion != 1 {
		t.Errorf("entry.EntryVersion = %d, want 1", entry.EntryVersion)
	}
	if entry.IsActive == nil || !*entry.IsActive {
		t.Errorf("expected entry.IsActive = true (default), got %+v", entry.IsActive)
	}
	if entry.Baseline.URL == "" {
		t.Fatal("expected a baseline file entry")
	}
	if entry.Baseline.Version != 1 {
		t.Errorf("baseline.Version = %d, want 1", entry.Baseline.Version)
	}
	if entry.Baseline.URL != "https://cdn.example.test/catalogs/CAT-1.v1.json" {
		t.Errorf("unexpected baseline URL: %q", entry.Baseline.URL)
	}
	if len(entry.Changes) != 0 {
		t.Errorf("expected no changes on a fresh baseline, got %+v", entry.Changes)
	}
	if entry.Signature.KeyID != keyID || entry.Signature.Value == "" {
		t.Errorf("unexpected catalog-entry signature: %+v", entry.Signature)
	}

	// The baseline file itself is self-signed (file spec v2): its published
	// content wraps the submitted catalog with its own {keyId,
	// canonicalization, value} signature, and digest/size are computed over
	// that final, already-signed content -- not the bare submitted catalog.
	content := result.Publish.Updates[0].Baseline.Content
	wantDigest := "sha-256:" + digestOf(content)
	if entry.Baseline.Digest != wantDigest {
		t.Errorf("baseline.Digest = %q, want sha-256 of the actual published (signed) content %q", entry.Baseline.Digest, wantDigest)
	}
	if entry.Baseline.Size != int64(len(content)) {
		t.Errorf("baseline.Size = %d, want %d", entry.Baseline.Size, len(content))
	}
	var file catalog.CatalogFileDoc
	if err := json.Unmarshal(content, &file); err != nil {
		t.Fatalf("parsing baseline file content: %v", err)
	}
	if string(file.Catalog) != string(validCatalogJSON("CAT-1")) {
		t.Errorf("baseline file's wrapped catalog = %s, want %s", file.Catalog, validCatalogJSON("CAT-1"))
	}
	if file.Signature.KeyID != keyID || file.Signature.Canonicalization != "JCS" || file.Signature.Value == "" {
		t.Errorf("unexpected baseline file self-signature: %+v", file.Signature)
	}
	if file.CatalogID == "" || file.Version != 1 || file.NextUpdate.IsZero() {
		t.Errorf("baseline file missing required identity/freshness fields: %+v", file)
	}
}

// TestPublish_Dependencies_IncludesMasterVersion proves
// dependencies.masters[] carries the caller-supplied Version through to
// the wire (NFH-014: "the MASTER's baseline.version last validated
// against").
func TestPublish_Dependencies_IncludesMasterVersion(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs: []Submission{{
			CatalogID: "CAT-1", Catalog: validCatalogJSON("CAT-1"),
			Dependencies: []catalog.MasterDependency{
				{CatalogID: "CAT-MASTER", Version: 12, IndexURL: "https://cdn.test/catalog-index.json"},
			},
		}},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Updates[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing entry: %v", err)
	}
	if entry.Dependencies == nil || len(entry.Dependencies.Masters) != 1 {
		t.Fatalf("expected 1 master dependency, got %+v", entry.Dependencies)
	}
	m := entry.Dependencies.Masters[0]
	if m.CatalogID != "CAT-MASTER" || m.Version != 12 || m.IndexURL != "https://cdn.test/catalog-index.json" {
		t.Errorf("unexpected master dependency: %+v", m)
	}
}

// TestPublish_PublishLatest_AddsOverwrittenPointer proves the NFH-014
// "latest" pointer: when PublishLatest is on, every publishOne call --
// including ones that don't produce a new baseline/change file --
// regenerates a full, self-signed CatalogFileDoc at a fixed,
// non-versioned URL, and stamps entry.Latest.Version with the catalog's
// current content-lineage version.
func TestPublish_PublishLatest_AddsOverwrittenPointer(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs:      []Submission{{CatalogID: "CAT-1", Catalog: validCatalogJSON("CAT-1")}},
		PublicBaseURL: "https://cdn.test", PublishLatest: true,
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	got := result.Reports[0]
	if got.LatestContent == nil || got.LatestDigest == "" {
		t.Fatalf("expected LatestContent/LatestDigest to be set, got %+v", got)
	}

	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Updates[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing entry: %v", err)
	}
	if entry.Latest == nil || entry.Latest.Version != 1 {
		t.Fatalf("expected entry.Latest at version 1, got %+v", entry.Latest)
	}
	if entry.Latest.URL != "https://cdn.test/catalogs/CAT-1.latest.json" {
		t.Errorf("unexpected latest URL: %q", entry.Latest.URL)
	}
	if entry.Latest.Digest != got.LatestDigest {
		t.Errorf("entry.Latest.Digest = %q, want %q", entry.Latest.Digest, got.LatestDigest)
	}

	var file catalog.CatalogFileDoc
	if err := json.Unmarshal(got.LatestContent, &file); err != nil {
		t.Fatalf("parsing latest content: %v", err)
	}
	if file.Signature.Value == "" {
		t.Error("expected latest content to carry a self-signature")
	}
}

// TestPublish_PublishLatestDisabled_OmitsPointer proves latest is opt-in.
func TestPublish_PublishLatestDisabled_OmitsPointer(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs:   []Submission{{CatalogID: "CAT-1", Catalog: validCatalogJSON("CAT-1")}},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if result.Reports[0].LatestContent != nil {
		t.Error("expected no LatestContent when PublishLatest is off")
	}
	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Updates[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing entry: %v", err)
	}
	if entry.Latest != nil {
		t.Errorf("expected no latest field, got %+v", entry.Latest)
	}
}

// TestPublish_Gzip_CompressesServedContentAndURL proves NFH-014 §10.1
// compression: when Gzip is on, the baseline's URL/filename carry a
// ".json.gz" extension, ServedContent is gzip-compressed relative to
// Content, and -- critically -- the digest and Content itself stay the
// canonical, decompressed bytes (CON-TBD-29: never compute digest/
// signature against compressed bytes).
func TestPublish_Gzip_CompressesServedContentAndURL(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs:      []Submission{{CatalogID: "CAT-1", Catalog: validCatalogJSON("CAT-1")}},
		PublicBaseURL: "https://cdn.test", Gzip: true,
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	upd := result.Publish.Updates[0]
	if !upd.Baseline.Compressed {
		t.Fatal("expected Compressed = true")
	}
	if upd.Baseline.ServedContent == nil || string(upd.Baseline.ServedContent) == string(upd.Baseline.Content) {
		t.Fatalf("expected ServedContent to be compressed and differ from Content")
	}
	gr, err := gzip.NewReader(bytes.NewReader(upd.Baseline.ServedContent))
	if err != nil {
		t.Fatalf("ServedContent is not valid gzip: %v", err)
	}
	decompressed, err := io.ReadAll(gr)
	if err != nil {
		t.Fatalf("decompressing ServedContent: %v", err)
	}
	if string(decompressed) != string(upd.Baseline.Content) {
		t.Errorf("decompressed ServedContent = %s, want %s", decompressed, upd.Baseline.Content)
	}
	got := result.Reports[0]
	wantDigest := "sha-256:" + digestOf(got.Content)
	if got.Digest != wantDigest {
		t.Errorf("Digest = %q, want sha-256 of the canonical (decompressed) content %q", got.Digest, wantDigest)
	}

	var entry catalog.CatalogEntry
	if err := json.Unmarshal(upd.SignedEntry, &entry); err != nil {
		t.Fatalf("parsing entry: %v", err)
	}
	if !strings.HasSuffix(entry.Baseline.URL, ".json.gz") {
		t.Errorf("expected baseline URL to end in .json.gz, got %+v", entry.Baseline)
	}
	if entry.Baseline.Size != int64(len(upd.Baseline.ServedContent)) {
		t.Errorf("baseline.Size = %d, want the compressed served size %d", entry.Baseline.Size, len(upd.Baseline.ServedContent))
	}
}

func TestPublish_InvalidSubmissionIsNonFatal(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs: []Submission{
			{CatalogID: "", Catalog: validCatalogJSON("bad")},                 // missing catalogId
			{CatalogID: "CAT-OK", Catalog: validCatalogJSON("CAT-OK")},        // valid
			{CatalogID: "CAT-BAD-JSON", Catalog: json.RawMessage(`not json`)}, // invalid JSON
		},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(result.Errors) != 2 {
		t.Fatalf("expected 2 non-fatal errors, got %d: %+v", len(result.Errors), result.Errors)
	}
	if len(result.Reports) != 1 || result.Reports[0].CatalogID != "CAT-OK" {
		t.Fatalf("expected only CAT-OK to succeed, got %+v", result.Reports)
	}
	// A partial failure must still produce a valid signed entry for the
	// catalog that succeeded.
	if len(result.Publish.Updates) != 1 || len(result.Publish.Updates[0].SignedEntry) == 0 {
		t.Fatal("expected a signed entry for CAT-OK despite the other submissions failing")
	}
}

func TestPublish_InvalidSigningKeyFails(t *testing.T) {
	if _, err := Publish(context.Background(), Params{KeyID: "k1", SigningKey: []byte("too-short")}); err == nil {
		t.Fatal("expected error for an invalid signing key")
	}
}

func TestPublish_MissingKeyIDFails(t *testing.T) {
	priv, _ := testSigningKey(t)
	if _, err := Publish(context.Background(), Params{SigningKey: priv}); err == nil {
		t.Fatal("expected error for a missing KeyID")
	}
}

func TestCatalogPartURL_PlaceholderWhenUnconfigured(t *testing.T) {
	p := Params{}
	if got := p.catalogPartURL("CAT-1.v1.json", "json"); got != "pending-artifact-store://catalog/CAT-1.v1.json" {
		t.Errorf("unexpected placeholder URL: %q", got)
	}
	p.PublicBaseURL = "https://cdn.example.com/"
	if got := p.catalogPartURL("CAT-1.v1.json", "json"); got != "https://cdn.example.com/catalogs/CAT-1.v1.json" {
		t.Errorf("unexpected configured baseline URL: %q", got)
	}
	if got := p.catalogPartURL("CAT-1.v2.changes.json", "changes.json"); got != "https://cdn.example.com/catalogs/changes/CAT-1.v2.changes.json" {
		t.Errorf("unexpected configured change-file URL: %q", got)
	}
}

func TestIndexURL(t *testing.T) {
	if got := IndexURL(""); got != "pending-artifact-store://catalog-index.json" {
		t.Errorf("expected placeholder index URL when unset, got %q", got)
	}
	if got := IndexURL("https://example.test"); got != "https://example.test/index/becknCatalogs.index.json" {
		t.Errorf("expected index URL under publicBaseURL, got %q", got)
	}
}

func TestPublish_Incremental_NoPriorState_IsBaseline(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs:   []Submission{{CatalogID: "CAT-1", Catalog: mustCatalogWithItems("CAT-1", "ITEM-1", "ITEM-2")}},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(result.Reports) != 1 {
		t.Fatalf("expected 1 outcome, got %+v", result.Reports)
	}
	got := result.Reports[0]
	if got.Mode != "baseline" || got.Version != 1 || !got.Changed {
		t.Errorf("unexpected outcome: %+v", got)
	}
	var file catalog.CatalogFileDoc
	if err := json.Unmarshal(got.Content, &file); err != nil {
		t.Fatalf("parsing baseline content: %v", err)
	}
	if string(file.Catalog) != string(mustCatalogWithItems("CAT-1", "ITEM-1", "ITEM-2")) {
		t.Errorf("expected baseline content to wrap the submitted catalog, got %s", file.Catalog)
	}
	if file.Signature.Value == "" {
		t.Error("expected baseline content to carry a self-signature")
	}
}

func TestPublish_Incremental_UnchangedProducesNoOp(t *testing.T) {
	priv, keyID := testSigningKey(t)
	cat := mustCatalogWithItems("CAT-1", "ITEM-1", "ITEM-2")
	prior := store.CatalogState{
		Catalog:      cat,
		BaselineFile: &catalog.FileEntry{Version: 1, URL: "file://baseline.json", Digest: "sha-256:abc"},
		EntryVersion: 1,
		CatalogType:  "REGULAR",
		IsActive:     true,
	}

	result, err := Publish(context.Background(), Params{
		Catalogs:   []Submission{{CatalogID: "CAT-1", Catalog: cat}},
		PriorState: map[string]store.CatalogState{"CAT-1": prior},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	got := result.Reports[0]
	if got.Mode != "unchanged" || got.Changed || got.Version != 1 || got.Content != nil {
		t.Errorf("expected a no-op outcome, got %+v", got)
	}
	if got.EntryVersion != prior.EntryVersion {
		t.Errorf("expected entryVersion to stay %d on a total no-op, got %d", prior.EntryVersion, got.EntryVersion)
	}

	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Updates[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing catalog entry: %v", err)
	}
	if len(entry.Changes) != 0 || entry.Baseline.URL != "file://baseline.json" {
		t.Errorf("unexpected index entry carried forward: %+v", entry)
	}
}

func TestPublish_Incremental_ProducesChangeFile(t *testing.T) {
	priv, keyID := testSigningKey(t)
	priorCatalog := mustCatalogWithItems("CAT-1", "ITEM-1", "ITEM-2")
	// ITEM-1 updated (different descriptor.name), ITEM-2 removed, ITEM-3 added.
	nextCatalog := json.RawMessage(`{"id":"CAT-1","descriptor":{"name":"Test"},"provider":{},"resources":[` +
		`{"id":"ITEM-1","descriptor":{"name":"ITEM-1-updated"}},` +
		`{"id":"ITEM-3","descriptor":{"name":"ITEM-3"}}]}`)

	prior := store.CatalogState{
		Catalog:      priorCatalog,
		BaselineFile: &catalog.FileEntry{Version: 1, URL: "https://cdn.test/catalogs/CAT-1.v1.json", Digest: "sha-256:abc"},
	}

	// FULL: the submission is the whole catalog, so leaving ITEM-2 out
	// removes it (under the default MERGE it would be kept).
	result, err := Publish(context.Background(), Params{
		Catalogs:      []Submission{{CatalogID: "CAT-1", Catalog: nextCatalog, Directives: PublishDirectives{UpdateMode: UpdateModeFull}}},
		PriorState:    map[string]store.CatalogState{"CAT-1": prior},
		PublicBaseURL: "https://cdn.test",
		SigningKey:    priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	got := result.Reports[0]
	if got.Mode != "change" || !got.Changed || got.Version != 2 {
		t.Fatalf("unexpected outcome: %+v", got)
	}

	var change catalog.ChangeFileDoc
	if err := json.Unmarshal(got.Content, &change); err != nil {
		t.Fatalf("parsing change file: %v", err)
	}
	if change.CatalogID != "CAT-1" || change.FromVersion != 1 || change.ToVersion != 2 {
		t.Errorf("unexpected change file header: %+v", change)
	}
	if change.NextUpdate.IsZero() {
		t.Error("expected change file's next_update to be set")
	}
	if len(change.Resources.Upserts) != 2 || len(change.Resources.Removals) != 1 {
		t.Fatalf("unexpected change contents: %+v", change.Resources)
	}
	if change.Resources.Removals[0] != "ITEM-2" {
		t.Errorf("Removals = %v, want [ITEM-2]", change.Resources.Removals)
	}
	upsertIDs := map[string]bool{}
	for _, u := range change.Resources.Upserts {
		id, _ := catalog.ItemID(u)
		upsertIDs[id] = true
	}
	if !upsertIDs["ITEM-1"] || !upsertIDs["ITEM-3"] {
		t.Errorf("expected upserts for ITEM-1 (updated) and ITEM-3 (added), got %+v", upsertIDs)
	}

	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Updates[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing catalog entry: %v", err)
	}
	if entry.Baseline.URL != "https://cdn.test/catalogs/CAT-1.v1.json" {
		t.Errorf("expected baseline carried forward unchanged, got %+v", entry.Baseline)
	}
	if len(entry.Changes) != 1 || entry.Changes[0].FromVersion != 1 || entry.Changes[0].ToVersion != 2 || entry.Changes[0].URL != "https://cdn.test/catalogs/changes/CAT-1.v2.changes.json" {
		t.Errorf("unexpected change entry: %+v", entry.Changes)
	}
}

// TestPublish_MetadataOnlyChange_BumpsEntryVersionWithoutNewFile proves the
// NFH-014 §Versioning fix: editing only NetworkIds (no resource/offer/
// catalog-attribute change) must still bump EntryVersion and re-sign the
// entry, without producing a new baseline/change file or touching the
// file-lineage Version.
func TestPublish_MetadataOnlyChange_BumpsEntryVersionWithoutNewFile(t *testing.T) {
	priv, keyID := testSigningKey(t)
	cat := mustCatalogWithItems("CAT-1", "ITEM-1")
	prior := store.CatalogState{
		Catalog:      cat,
		BaselineFile: &catalog.FileEntry{Version: 1, URL: "file://baseline.json", Digest: "sha-256:abc"},
		EntryVersion: 3,
		CatalogType:  "REGULAR",
		IsActive:     true,
		NetworkIds:   []string{"old.network"},
	}

	result, err := Publish(context.Background(), Params{
		Catalogs:   []Submission{{CatalogID: "CAT-1", Catalog: cat, NetworkIds: []string{"new.network"}}},
		PriorState: map[string]store.CatalogState{"CAT-1": prior},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	got := result.Reports[0]
	if got.Mode != "metadata" || !got.Changed || got.Content != nil || got.Version != 1 {
		t.Fatalf("expected a metadata-only outcome, got %+v", got)
	}
	if got.EntryVersion != 4 {
		t.Errorf("EntryVersion = %d, want 4 (bumped from prior 3)", got.EntryVersion)
	}

	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Updates[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing entry: %v", err)
	}
	if len(entry.NetworkIDs) != 1 || entry.NetworkIDs[0] != "new.network" {
		t.Errorf("expected the new NetworkIds in the re-signed entry, got %+v", entry.NetworkIDs)
	}
	if entry.Baseline.Version != 1 {
		t.Errorf("expected the baseline file reference to stay unchanged, got %+v", entry.Baseline)
	}
}

// TestPublish_ForceBaseline_KeepsPriorChangesListed proves the compaction
// grace-period fix (NFH-014 CON-TBD-32): a forced re-baseline must not
// reset Changes to nil -- the pre-compaction change files stay listed
// (not just hosted) so a DS mid-lineage can still reach equivalent content
// by applying them.
func TestPublish_ForceBaseline_KeepsPriorChangesListed(t *testing.T) {
	priv, keyID := testSigningKey(t)
	cat := mustCatalogWithItems("CAT-1", "ITEM-1")
	priorChange := catalog.FileEntry{FromVersion: 1, ToVersion: 2, URL: "file://v2.changes.json", Digest: "sha-256:def"}
	prior := store.CatalogState{
		Catalog:      cat,
		BaselineFile: &catalog.FileEntry{Version: 1, URL: "file://v1.json", Digest: "sha-256:abc"},
		ChangeFiles:  []catalog.FileEntry{priorChange},
		EntryVersion: 2,
		CatalogType:  "REGULAR",
	}

	result, err := Publish(context.Background(), Params{
		Catalogs:   []Submission{{CatalogID: "CAT-1", Catalog: cat, Directives: PublishDirectives{ForceBaseline: true}}},
		PriorState: map[string]store.CatalogState{"CAT-1": prior},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	got := result.Reports[0]
	if got.Mode != "baseline" || got.Version != 3 {
		t.Fatalf("unexpected outcome: %+v", got)
	}

	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Updates[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing entry: %v", err)
	}
	if entry.Baseline.Version != 3 {
		t.Fatalf("expected the new baseline at version 3, got %+v", entry.Baseline)
	}
	if len(entry.Changes) != 1 || entry.Changes[0].FromVersion != 1 || entry.Changes[0].ToVersion != 2 || entry.Changes[0].URL != priorChange.URL {
		t.Errorf("expected the pre-compaction change file to stay listed, got %+v", entry.Changes)
	}
}

// TestPublish_CompactionChangeCountThreshold_TriggersBaseline proves
// NFH-014 §10.1's automatic compaction trigger: once a catalog already
// has at least CompactionChangeCountThreshold pending change files, the
// next content-changing publish emits a fresh baseline (keeping the
// pre-compaction changes listed, same as ForceBaseline) instead of one
// more change file.
func TestPublish_CompactionChangeCountThreshold_TriggersBaseline(t *testing.T) {
	priv, keyID := testSigningKey(t)
	priorCatalog := mustCatalogWithItems("CAT-1", "ITEM-1")
	nextCatalog := mustCatalogWithItems("CAT-1", "ITEM-1", "ITEM-2")
	prior := store.CatalogState{
		Catalog:      priorCatalog,
		BaselineFile: &catalog.FileEntry{Version: 1, URL: "file://v1.json", Digest: "sha-256:abc"},
		ChangeFiles: []catalog.FileEntry{
			{FromVersion: 1, ToVersion: 2, URL: "file://v2.changes.json", Digest: "sha-256:def"},
			{FromVersion: 2, ToVersion: 3, URL: "file://v3.changes.json", Digest: "sha-256:ghi"},
		},
		EntryVersion: 3,
		CatalogType:  "REGULAR",
	}

	result, err := Publish(context.Background(), Params{
		Catalogs:                       []Submission{{CatalogID: "CAT-1", Catalog: nextCatalog}},
		PriorState:                     map[string]store.CatalogState{"CAT-1": prior},
		CompactionChangeCountThreshold: 2,
		SigningKey:                     priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	got := result.Reports[0]
	if got.Mode != "baseline" || got.Version != 4 {
		t.Fatalf("expected auto-compaction to emit a fresh baseline at version 4, got %+v", got)
	}

	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Updates[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing entry: %v", err)
	}
	if len(entry.Changes) != 2 {
		t.Errorf("expected the 2 pre-compaction change files to stay listed, got %+v", entry.Changes)
	}
}

// TestPublish_CompactionChangeCountThreshold_NotYetReached proves the
// trigger doesn't fire early: one pending change file against a
// threshold of 2 must still produce an ordinary change file.
func TestPublish_CompactionChangeCountThreshold_NotYetReached(t *testing.T) {
	priv, keyID := testSigningKey(t)
	priorCatalog := mustCatalogWithItems("CAT-1", "ITEM-1")
	nextCatalog := mustCatalogWithItems("CAT-1", "ITEM-1", "ITEM-2")
	prior := store.CatalogState{
		Catalog:      priorCatalog,
		BaselineFile: &catalog.FileEntry{Version: 1, URL: "file://v1.json", Digest: "sha-256:abc"},
		ChangeFiles:  []catalog.FileEntry{{FromVersion: 1, ToVersion: 2, URL: "file://v2.changes.json", Digest: "sha-256:def"}},
		EntryVersion: 2,
		CatalogType:  "REGULAR",
	}

	result, err := Publish(context.Background(), Params{
		Catalogs:                       []Submission{{CatalogID: "CAT-1", Catalog: nextCatalog}},
		PriorState:                     map[string]store.CatalogState{"CAT-1": prior},
		CompactionChangeCountThreshold: 2,
		SigningKey:                     priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if got := result.Reports[0]; got.Mode != "change" {
		t.Errorf("expected an ordinary change file below threshold, got %+v", got)
	}
}

// TestPublish_CompactionSizeRatioThreshold_TriggersBaseline covers the
// size-based trigger: combined pending-change size / baseline size at or
// above the configured ratio compacts instead of adding another change.
func TestPublish_CompactionSizeRatioThreshold_TriggersBaseline(t *testing.T) {
	priv, keyID := testSigningKey(t)
	priorCatalog := mustCatalogWithItems("CAT-1", "ITEM-1")
	nextCatalog := mustCatalogWithItems("CAT-1", "ITEM-1", "ITEM-2")
	prior := store.CatalogState{
		Catalog:      priorCatalog,
		BaselineFile: &catalog.FileEntry{Version: 1, URL: "file://v1.json", Digest: "sha-256:abc", Size: 100},
		ChangeFiles:  []catalog.FileEntry{{FromVersion: 1, ToVersion: 2, URL: "file://v2.changes.json", Digest: "sha-256:def", Size: 60}},
		EntryVersion: 2,
		CatalogType:  "REGULAR",
	}

	result, err := Publish(context.Background(), Params{
		Catalogs:                     []Submission{{CatalogID: "CAT-1", Catalog: nextCatalog}},
		PriorState:                   map[string]store.CatalogState{"CAT-1": prior},
		CompactionSizeRatioThreshold: 0.5,
		SigningKey:                   priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if got := result.Reports[0]; got.Mode != "baseline" {
		t.Errorf("expected the size ratio (60/100 = 0.6 >= 0.5) to trigger compaction, got %+v", got)
	}
}

// TestPublish_CompactionThreshold_NeverForcesBaselineOnNoOp proves the
// trigger is gated on an actual content change: a catalog already over
// threshold, resubmitted with unchanged content, must stay a no-op --
// never a spurious baseline republish.
func TestPublish_CompactionThreshold_NeverForcesBaselineOnNoOp(t *testing.T) {
	priv, keyID := testSigningKey(t)
	cat := mustCatalogWithItems("CAT-1", "ITEM-1")
	prior := store.CatalogState{
		Catalog:      cat,
		BaselineFile: &catalog.FileEntry{Version: 1, URL: "file://v1.json", Digest: "sha-256:abc"},
		ChangeFiles:  []catalog.FileEntry{{FromVersion: 1, ToVersion: 2, URL: "file://v2.changes.json", Digest: "sha-256:def"}},
		EntryVersion: 2,
		CatalogType:  "REGULAR",
		IsActive:     true,
	}

	result, err := Publish(context.Background(), Params{
		Catalogs:                       []Submission{{CatalogID: "CAT-1", Catalog: cat}},
		PriorState:                     map[string]store.CatalogState{"CAT-1": prior},
		CompactionChangeCountThreshold: 1,
		SigningKey:                     priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if got := result.Reports[0]; got.Mode != "unchanged" || got.Changed {
		t.Errorf("expected a no-op despite being over the compaction threshold, got %+v", got)
	}
}

func TestPublish_Retire_ProducesTombstone(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs:   []Submission{{CatalogID: "CAT-OLD", Directives: PublishDirectives{Retire: true}}},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	if len(result.Publish.Retirements) != 1 {
		t.Fatalf("expected 1 tombstone entry, got %d", len(result.Publish.Retirements))
	}
	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Retirements[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing entry: %v", err)
	}
	if entry.CatalogID != "CAT-OLD" || !entry.IsRetired() || entry.EntryVersion != 1 {
		t.Errorf("unexpected tombstone: %+v", entry)
	}
	if entry.Baseline.URL != "" || len(entry.Changes) != 0 || entry.IsActive != nil {
		t.Errorf("expected no files/isActive on a tombstone, got %+v", entry)
	}
}

// TestPublish_RetireWithPriorState_KeepsMetadataAndBumpsEntryVersion
// proves NFH-014 Appendix A Example 4's retired entry shape: catalogType/
// networkIds/schemaTypes survive retirement (only isActive/baseline/
// changes are dropped), and EntryVersion continues its lineage from the
// catalog's prior EntryVersion rather than resetting to 1.
func TestPublish_RetireWithPriorState_KeepsMetadataAndBumpsEntryVersion(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs: []Submission{{CatalogID: "CAT-OLD", Directives: PublishDirectives{Retire: true}}},
		PriorState: map[string]store.CatalogState{
			"CAT-OLD": {
				EntryVersion: 5,
				CatalogType:  "REGULAR",
				NetworkIds:   []string{"ion.example"},
				SchemaTypes:  []string{"https://schema.example/1.0.0/context.jsonld"},
			},
		},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	if len(result.Publish.Retirements) != 1 {
		t.Fatalf("expected 1 tombstone entry, got %d", len(result.Publish.Retirements))
	}
	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Retirements[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing entry: %v", err)
	}
	if entry.EntryVersion != 6 {
		t.Errorf("EntryVersion = %d, want 6 (bumped from prior 5)", entry.EntryVersion)
	}
	if entry.CatalogType != "REGULAR" || len(entry.NetworkIDs) != 1 || len(entry.SchemaTypes) != 1 {
		t.Errorf("expected prior metadata to survive retirement, got %+v", entry)
	}
	if entry.IsActive != nil || entry.Baseline.URL != "" || len(entry.Changes) != 0 {
		t.Errorf("expected isActive/baseline/changes dropped on retirement, got %+v", entry)
	}
	if result.Publish.Retirements[0].Latest != nil {
		t.Errorf("expected no final latest write when the catalog never had \"latest\" published, got %+v", result.Publish.Retirements[0])
	}
}

// TestPublish_RetireAlreadyRetired_IsNoOp: retiring a catalog whose index
// entry is already a tombstone must not sign another one -- that would
// move retiredAt and, before store.CatalogState carried Retired, reset
// EntryVersion to 1 (a regression a DS must treat as a possible rollback,
// NFH-014 CON-TBD-03/CON-TBD-11).
func TestPublish_RetireAlreadyRetired_IsNoOp(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs: []Submission{{CatalogID: "CAT-OLD", Directives: PublishDirectives{Retire: true}}},
		PriorState: map[string]store.CatalogState{
			"CAT-OLD": {EntryVersion: 6, CatalogType: "REGULAR", Retired: true},
		},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(result.Publish.Retirements) != 0 || len(result.Publish.Updates) != 0 {
		t.Errorf("expected nothing to be written for an already-retired catalog, got Retirements=%d Updates=%d",
			len(result.Publish.Retirements), len(result.Publish.Updates))
	}
	if len(result.Errors) != 0 {
		t.Errorf("a repeat retire is not an error, got %+v", result.Errors)
	}
}

// memBlobs is a minimal in-memory store.BlobStore for round trips through
// the real Store.
type memBlobs map[string][]byte

func (m memBlobs) Get(_ context.Context, path string) ([]byte, error) {
	b, ok := m[path]
	if !ok {
		return nil, store.ErrBlobNotFound
	}
	return b, nil
}

func (m memBlobs) Put(_ context.Context, path string, content []byte) error {
	m[path] = append([]byte{}, content...)
	return nil
}

// TestPublish_RetireTwiceThroughStore_LeavesTombstoneUntouched drives the
// whole path the way a caller does -- publish, persist, load, retire,
// persist, load, retire again -- and checks the index entry is byte-for-
// byte the same after the second retire.
func TestPublish_RetireTwiceThroughStore_LeavesTombstoneUntouched(t *testing.T) {
	ctx := context.Background()
	priv, keyID := testSigningKey(t)
	blobs := memBlobs{}
	s := store.New(blobs)
	const id = "example.test/CAT-1"

	run := func(sub Submission) Result {
		t.Helper()
		prior, err := s.LoadCatalogs(ctx, []string{id})
		if err != nil {
			t.Fatalf("LoadCatalogs: %v", err)
		}
		result, err := Publish(ctx, Params{
			Catalogs: []Submission{sub}, PriorState: prior, PublishLatest: true,
			SigningKey: priv, KeyID: keyID, Domain: "example.test", PublicBaseURL: "https://example.test",
		})
		if err != nil || len(result.Errors) != 0 {
			t.Fatalf("Publish: err=%v errors=%+v", err, result.Errors)
		}
		if err := s.Publish(ctx, result.Publish); err != nil {
			t.Fatalf("store.Publish: %v", err)
		}
		return result
	}
	entry := func() catalog.CatalogEntry {
		t.Helper()
		var idx struct {
			Catalogs []catalog.CatalogEntry `json:"catalogs"`
		}
		raw, err := blobs.Get(ctx, store.IndexPath())
		if err != nil {
			t.Fatalf("reading index: %v", err)
		}
		if err := json.Unmarshal(raw, &idx); err != nil {
			t.Fatalf("parsing index: %v", err)
		}
		for _, e := range idx.Catalogs {
			if e.CatalogID == id {
				return e
			}
		}
		t.Fatalf("%s not in index", id)
		return catalog.CatalogEntry{}
	}

	run(Submission{CatalogID: id, Catalog: mustCatalogWithItems("CAT-1", "ITEM-1"), NetworkIds: []string{"net.example"}})
	run(Submission{CatalogID: id, Catalog: mustCatalogWithItems("CAT-1", "ITEM-1", "ITEM-2"), NetworkIds: []string{"net.example"}})
	first := run(Submission{CatalogID: id, Directives: PublishDirectives{Retire: true}})
	if len(first.Publish.Retirements) != 1 || first.Publish.Retirements[0].Latest == nil {
		t.Fatalf("first retire: expected a tombstone with a final latest write, got %+v", first.Publish.Retirements)
	}
	after1 := entry()
	if !after1.IsRetired() || after1.EntryVersion != 3 || len(after1.NetworkIDs) != 1 {
		t.Fatalf("after first retire: %+v, want a tombstone at entryVersion 3 keeping its networkIds", after1)
	}

	second := run(Submission{CatalogID: id, Directives: PublishDirectives{Retire: true}})
	if len(second.Publish.Retirements) != 0 {
		t.Fatalf("second retire signed another tombstone: %+v", second.Publish.Retirements)
	}
	after2 := entry()
	if after2.EntryVersion != after1.EntryVersion || after2.RetiredAt != after1.RetiredAt || after2.Signature != after1.Signature || len(after2.NetworkIDs) != 1 {
		t.Errorf("tombstone changed on the second retire:\n before %+v\n after  %+v", after1, after2)
	}
}

// TestPublish_SubmissionForRetiredCatalog_ContinuesEntryVersion: publishing
// content under a retired catalogId still starts a fresh baseline (there is
// no content to diff against), but EntryVersion continues from the
// tombstone's rather than regressing to 1.
func TestPublish_SubmissionForRetiredCatalog_ContinuesEntryVersion(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs: []Submission{{CatalogID: "CAT-OLD", Catalog: mustCatalogWithItems("CAT-OLD", "ITEM-1")}},
		PriorState: map[string]store.CatalogState{
			"CAT-OLD": {EntryVersion: 6, CatalogType: "REGULAR", Retired: true},
		},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(result.Errors) != 0 || len(result.Publish.Updates) != 1 {
		t.Fatalf("expected one published update, got Updates=%d Errors=%+v", len(result.Publish.Updates), result.Errors)
	}
	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Updates[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing entry: %v", err)
	}
	if entry.EntryVersion != 7 {
		t.Errorf("EntryVersion = %d, want 7 (continuing from the tombstone's 6)", entry.EntryVersion)
	}
	if entry.Baseline.Version != 1 {
		t.Errorf("Baseline.Version = %d, want a fresh baseline at 1", entry.Baseline.Version)
	}
}

// TestPublish_RetireWithLatestPublished_WritesFinalTombstone proves
// CON-TBD-38: retiring a catalog whose PriorState.LatestPublished is set
// must produce a final, self-signed CatalogFileDoc carrying retiredAt --
// regardless of whether PublishLatest is on for this call, since this is
// cleaning up a file that already exists, not deciding whether to start
// publishing a new one.
func TestPublish_RetireWithLatestPublished_WritesFinalTombstone(t *testing.T) {
	priv, keyID := testSigningKey(t)
	cat := mustCatalogWithItems("CAT-OLD", "ITEM-1")
	result, err := Publish(context.Background(), Params{ // PublishLatest deliberately off
		Catalogs: []Submission{{CatalogID: "CAT-OLD", Directives: PublishDirectives{Retire: true}}},
		PriorState: map[string]store.CatalogState{
			"CAT-OLD": {
				Catalog:         cat,
				BaselineFile:    &catalog.FileEntry{Version: 3, URL: "file://v3.json", Digest: "sha-256:abc"},
				EntryVersion:    5,
				CatalogType:     "REGULAR",
				LatestPublished: true,
			},
		},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(result.Publish.Retirements) != 1 || result.Publish.Retirements[0].Latest == nil {
		t.Fatalf("expected 1 retirement with a final latest write, got %+v", result.Publish.Retirements)
	}
	rl := result.Publish.Retirements[0]
	if rl.CatalogID != "CAT-OLD" || rl.Latest.Content == nil {
		t.Fatalf("unexpected retirement entry: %+v", rl)
	}
	var file catalog.CatalogFileDoc
	if err := json.Unmarshal(rl.Latest.Content, &file); err != nil {
		t.Fatalf("parsing final tombstone content: %v", err)
	}
	if file.CatalogID != "CAT-OLD" || file.Version != 3 || file.RetiredAt == nil {
		t.Errorf("expected the final tombstone to carry catalogId/version/retiredAt, got %+v", file)
	}
	if file.Signature.Value == "" {
		t.Error("expected the final tombstone to be self-signed")
	}
}

// shopCatalog builds a catalog with the given resource and offer ids.
func shopCatalog(resources, offers []string) json.RawMessage {
	list := func(ids []string) string {
		s := "["
		for i, id := range ids {
			if i > 0 {
				s += ","
			}
			s += `{"id":"` + id + `"}`
		}
		return s + "]"
	}
	return json.RawMessage(`{"id":"CAT-1","descriptor":{"name":"Shop"},"resources":` + list(resources) + `,"offers":` + list(offers) + `}`)
}

// itemIDs returns the ids of raw's field array, in order.
func itemIDs(t *testing.T, raw json.RawMessage, field string) []string {
	t.Helper()
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parsing catalog: %v", err)
	}
	var items []json.RawMessage
	if len(doc[field]) > 0 {
		if err := json.Unmarshal(doc[field], &items); err != nil {
			t.Fatalf("parsing %s: %v", field, err)
		}
	}
	var ids []string
	for _, item := range items {
		id, err := catalog.ItemID(item)
		if err != nil {
			t.Fatalf("%s item: %v", field, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// wrappedCatalog returns the catalog a signed baseline/latest file carries.
func wrappedCatalog(t *testing.T, content json.RawMessage) json.RawMessage {
	t.Helper()
	var file catalog.CatalogFileDoc
	if err := json.Unmarshal(content, &file); err != nil {
		t.Fatalf("parsing catalog file: %v", err)
	}
	return file.Catalog
}

func blockIDs(t *testing.T, b catalog.DiffBlock) []string {
	t.Helper()
	var ids []string
	for _, u := range b.Upserts {
		id, err := catalog.ItemID(u)
		if err != nil {
			t.Fatalf("upsert: %v", err)
		}
		ids = append(ids, id)
	}
	return ids
}

func priorShop(cat json.RawMessage) store.CatalogState {
	return store.CatalogState{
		Catalog:      cat,
		BaselineFile: &catalog.FileEntry{Version: 1, URL: "file://v1.json", Digest: "sha-256:abc"},
		EntryVersion: 1,
		CatalogType:  "REGULAR",
		IsActive:     true,
	}
}

// TestPublish_Merge_KeepsUnsubmittedItems is issue #1: with the default
// (MERGE) mode, publishing only new items must add them without removing
// what was published before -- in the change file and in "latest".
func TestPublish_Merge_KeepsUnsubmittedItems(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs:      []Submission{{CatalogID: "CAT-1", Catalog: shopCatalog([]string{"r-002"}, []string{"o-002"})}},
		PriorState:    map[string]store.CatalogState{"CAT-1": priorShop(shopCatalog([]string{"r-001"}, []string{"o-001"}))},
		PublishLatest: true,
		SigningKey:    priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil || len(result.Errors) != 0 {
		t.Fatalf("Publish: err=%v errors=%+v", err, result.Errors)
	}
	got := result.Reports[0]
	if got.Mode != "change" || got.Version != 2 {
		t.Fatalf("unexpected outcome: %+v", got)
	}

	var change catalog.ChangeFileDoc
	if err := json.Unmarshal(got.Content, &change); err != nil {
		t.Fatalf("parsing change file: %v", err)
	}
	if ids := blockIDs(t, change.Resources); len(ids) != 1 || ids[0] != "r-002" || len(change.Resources.Removals) != 0 {
		t.Errorf("resources change = upserts %v removals %v, want upserts [r-002] and no removals", ids, change.Resources.Removals)
	}
	if ids := blockIDs(t, change.Offers); len(ids) != 1 || ids[0] != "o-002" || len(change.Offers.Removals) != 0 {
		t.Errorf("offers change = upserts %v removals %v, want upserts [o-002] and no removals", ids, change.Offers.Removals)
	}

	latest := wrappedCatalog(t, got.LatestContent)
	if ids := itemIDs(t, latest, "resources"); len(ids) != 2 || ids[0] != "r-001" || ids[1] != "r-002" {
		t.Errorf("latest resources = %v, want [r-001 r-002]", ids)
	}
	if ids := itemIDs(t, latest, "offers"); len(ids) != 2 || ids[0] != "o-001" || ids[1] != "o-002" {
		t.Errorf("latest offers = %v, want [o-001 o-002]", ids)
	}
}

func TestPublish_Merge_ResubmittedItemIsSingleUpsert(t *testing.T) {
	priv, keyID := testSigningKey(t)
	prior := json.RawMessage(`{"id":"CAT-1","descriptor":{"name":"Shop"},"resources":[{"id":"r-001","name":"Rice"},{"id":"r-002","name":"Wheat"}]}`)
	next := json.RawMessage(`{"id":"CAT-1","descriptor":{"name":"Shop"},"resources":[{"id":"r-001","name":"Brown Rice"}]}`)

	result, err := Publish(context.Background(), Params{
		Catalogs:      []Submission{{CatalogID: "CAT-1", Catalog: next}},
		PriorState:    map[string]store.CatalogState{"CAT-1": priorShop(prior)},
		PublishLatest: true,
		SigningKey:    priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil || len(result.Errors) != 0 {
		t.Fatalf("Publish: err=%v errors=%+v", err, result.Errors)
	}
	got := result.Reports[0]
	var change catalog.ChangeFileDoc
	if err := json.Unmarshal(got.Content, &change); err != nil {
		t.Fatalf("parsing change file: %v", err)
	}
	if ids := blockIDs(t, change.Resources); got.Mode != "change" || len(ids) != 1 || ids[0] != "r-001" || len(change.Resources.Removals) != 0 {
		t.Errorf("mode %s, upserts %v, removals %v; want a change upserting only r-001", got.Mode, ids, change.Resources.Removals)
	}
	if ids := itemIDs(t, wrappedCatalog(t, got.LatestContent), "resources"); len(ids) != 2 || ids[0] != "r-001" || ids[1] != "r-002" {
		t.Errorf("latest resources = %v, want [r-001 r-002]", ids)
	}
}

// TestPublish_Merge_SubsetAlreadyPresentIsNoOp: resubmitting some of what
// is already published, unchanged, changes nothing under MERGE (under FULL
// it would remove the rest).
func TestPublish_Merge_SubsetAlreadyPresentIsNoOp(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs:   []Submission{{CatalogID: "CAT-1", Catalog: shopCatalog([]string{"r-001"}, nil)}},
		PriorState: map[string]store.CatalogState{"CAT-1": priorShop(shopCatalog([]string{"r-001", "r-002"}, []string{"o-001"}))},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil || len(result.Errors) != 0 {
		t.Fatalf("Publish: err=%v errors=%+v", err, result.Errors)
	}
	if got := result.Reports[0]; got.Mode != "unchanged" || got.Changed {
		t.Errorf("expected a no-op, got %+v", got)
	}
}

// TestPublish_Merge_OmittedIsActiveKeepsPrior: isActive is a catalog field
// like any other under MERGE -- a submission that leaves it out must not
// fall back to the "absent means true" default and reactivate the catalog.
func TestPublish_Merge_OmittedIsActiveKeepsPrior(t *testing.T) {
	priv, keyID := testSigningKey(t)
	prior := priorShop(json.RawMessage(`{"id":"CAT-1","descriptor":{"name":"Shop"},"isActive":false,"resources":[{"id":"r-001"}]}`))
	prior.IsActive = false

	result, err := Publish(context.Background(), Params{
		Catalogs:   []Submission{{CatalogID: "CAT-1", Catalog: shopCatalog([]string{"r-002"}, nil)}},
		PriorState: map[string]store.CatalogState{"CAT-1": prior},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil || len(result.Errors) != 0 {
		t.Fatalf("Publish: err=%v errors=%+v", err, result.Errors)
	}
	var entry catalog.CatalogEntry
	if err := json.Unmarshal(result.Publish.Updates[0].SignedEntry, &entry); err != nil {
		t.Fatalf("parsing entry: %v", err)
	}
	if entry.IsActive == nil || *entry.IsActive {
		t.Errorf("entry.IsActive = %v, want false kept from the prior catalog", entry.IsActive)
	}
}

// TestPublish_Merge_ForceBaselineHoldsMergedContent: a new baseline under
// MERGE is the merged catalog, not just the latest submission.
func TestPublish_Merge_ForceBaselineHoldsMergedContent(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs: []Submission{{
			CatalogID: "CAT-1", Catalog: shopCatalog([]string{"r-002"}, []string{"o-002"}),
			Directives: PublishDirectives{ForceBaseline: true},
		}},
		PriorState: map[string]store.CatalogState{"CAT-1": priorShop(shopCatalog([]string{"r-001"}, []string{"o-001"}))},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil || len(result.Errors) != 0 {
		t.Fatalf("Publish: err=%v errors=%+v", err, result.Errors)
	}
	got := result.Reports[0]
	if got.Mode != "baseline" {
		t.Fatalf("unexpected outcome: %+v", got)
	}
	baseline := wrappedCatalog(t, got.Content)
	if ids := itemIDs(t, baseline, "resources"); len(ids) != 2 || ids[0] != "r-001" || ids[1] != "r-002" {
		t.Errorf("baseline resources = %v, want [r-001 r-002]", ids)
	}
	if ids := itemIDs(t, baseline, "offers"); len(ids) != 2 || ids[0] != "o-001" || ids[1] != "o-002" {
		t.Errorf("baseline offers = %v, want [o-001 o-002]", ids)
	}
}

func TestPublish_InvalidUpdateModeIsNonFatal(t *testing.T) {
	priv, keyID := testSigningKey(t)
	result, err := Publish(context.Background(), Params{
		Catalogs: []Submission{
			{CatalogID: "CAT-BAD", Catalog: validCatalogJSON("CAT-BAD"), Directives: PublishDirectives{UpdateMode: "PATCH"}},
			{CatalogID: "CAT-OK", Catalog: validCatalogJSON("CAT-OK")},
		},
		SigningKey: priv, KeyID: keyID, Domain: "example.test",
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(result.Errors) != 1 || result.Errors[0].CatalogID != "CAT-BAD" || result.Errors[0].Stage != "validate" {
		t.Errorf("expected one validate error for CAT-BAD, got %+v", result.Errors)
	}
	if len(result.Reports) != 1 || result.Reports[0].CatalogID != "CAT-OK" {
		t.Errorf("expected CAT-OK to still publish, got %+v", result.Reports)
	}
}

// TestPublish_MergeThroughStore_ReconstructsAllItems drives issue #1 the way
// a caller does -- publish, persist, load, publish only new items, persist,
// load -- so the store's own baseline+changes reconstruction (what a crawler
// sees too) is checked, not just Publish's output.
func TestPublish_MergeThroughStore_ReconstructsAllItems(t *testing.T) {
	ctx := context.Background()
	priv, keyID := testSigningKey(t)
	s := store.New(memBlobs{})
	const id = "example.test/CAT-1"

	run := func(cat json.RawMessage) {
		t.Helper()
		prior, err := s.LoadCatalogs(ctx, []string{id})
		if err != nil {
			t.Fatalf("LoadCatalogs: %v", err)
		}
		result, err := Publish(ctx, Params{
			Catalogs: []Submission{{CatalogID: id, Catalog: cat}}, PriorState: prior,
			SigningKey: priv, KeyID: keyID, Domain: "example.test", PublicBaseURL: "https://example.test",
		})
		if err != nil || len(result.Errors) != 0 {
			t.Fatalf("Publish: err=%v errors=%+v", err, result.Errors)
		}
		if err := s.Publish(ctx, result.Publish); err != nil {
			t.Fatalf("store.Publish: %v", err)
		}
	}

	run(shopCatalog([]string{"r-001"}, []string{"o-001"}))
	run(shopCatalog([]string{"r-002"}, []string{"o-002"}))

	state, err := s.LoadCatalogs(ctx, []string{id})
	if err != nil {
		t.Fatalf("LoadCatalogs: %v", err)
	}
	got := state[id]
	if len(got.ChangeFiles) != 1 {
		t.Fatalf("expected baseline v1 + one change file, got %+v", got)
	}
	if ids := itemIDs(t, got.Catalog, "resources"); len(ids) != 2 || ids[0] != "r-001" || ids[1] != "r-002" {
		t.Errorf("reconstructed resources = %v, want [r-001 r-002]", ids)
	}
	if ids := itemIDs(t, got.Catalog, "offers"); len(ids) != 2 || ids[0] != "o-001" || ids[1] != "o-002" {
		t.Errorf("reconstructed offers = %v, want [o-001 o-002]", ids)
	}
}
