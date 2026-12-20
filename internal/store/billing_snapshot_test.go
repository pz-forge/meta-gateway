package store_test

import (
	"strconv"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
)

func assertSameLayer(t *testing.T, model, upstream string, member int64, want, got domain.PriceLayer, wantPriced, gotPriced bool, wantErr, gotErr error) {
	t.Helper()
	if (wantErr != nil) != (gotErr != nil) {
		t.Fatalf("%s: err mismatch want=%v got=%v", model, wantErr, gotErr)
	}
	if wantPriced != gotPriced || want.State != got.State || want.Owner != got.Owner || want.Source != got.Source ||
		want.Prompt != got.Prompt || want.Completion != got.Completion || want.Cache != got.Cache ||
		want.PerRequest != got.PerRequest || want.Priced() != got.Priced() {
		t.Fatalf("%s/%s m=%d: single=%+v priced=%v snapshot=%+v priced=%v", model, upstream, member, want, wantPriced, got, gotPriced)
	}
}

// TestBillingSnapshotMatchesResolveBillingLayer keeps the bulk pricing view used
// by the site probe report byte-for-byte consistent with the single-member
// resolver used by the relay and price preview.
func TestBillingSnapshotMatchesResolveBillingLayer(t *testing.T) {
	db, _, member, _ := adoptFixture(t)
	if err := db.ModelMetadata.Upsert(&domain.ModelMetadata{ModelName: "glm-5.2", PricePromptPer1k: 9, PriceCompletionPer1k: 12}); err != nil {
		t.Fatal(err)
	}
	if err := db.ModelMetadata.Upsert(&domain.ModelMetadata{ModelName: "free-model"}); err != nil {
		t.Fatal(err)
	}
	key := strconv.FormatInt(member, 10)

	check := func(model, upstream string, memberID int64) {
		t.Helper()
		snap, err := db.LoadBillingSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		want, wp, we := db.ResolveBillingLayer(model, upstream, memberID)
		got, gp, ge := snap.Resolve(model, upstream, memberID)
		assertSameLayer(t, model+"/"+upstream, upstream, memberID, want, got, wp, gp, we, ge)
	}

	// Legacy member price wins over model metadata.
	check("glm-5.2", "", member)
	// Unknown model/upstream pair is unpriced.
	check("nope", "", member)
	// Model metadata alone (no legacy member price on member 0).
	check("glm-5.2", "upstream-x", 0)
	// Upstream fallback when model has no price.
	check("nope", "glm-5.2", 0)
	// Metadata row without prices is still unpriced.
	check("free-model", "", 0)

	// Member free rule stops fallback.
	saved, err := db.SaveBillingRule("member", key, domain.BillingRule{State: "free", Timezone: "UTC", Source: "manual"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	check("glm-5.2", "", member)

	// Inherit falls through to the model metadata price.
	saved.State = "inherit"
	if _, err = db.SaveBillingRule("member", key, *saved, saved.Revision); err != nil {
		t.Fatal(err)
	}
	check("glm-5.2", "", member)

	// Model-scope rule takes priority over metadata.
	if _, err = db.SaveBillingRule("model", "glm-5.2", domain.BillingRule{State: "free", Timezone: "UTC", Source: "manual"}, 0); err != nil {
		t.Fatal(err)
	}
	check("glm-5.2", "", member)
	check("glm-5.2", "", 0)
}
