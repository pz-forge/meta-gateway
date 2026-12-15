package healthsweep

import (
	"errors"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/discovery"
	"github.com/lan/meta-gateway/internal/domain"
)

func TestProbeSkipsConfigStateErrors(t *testing.T) {
	// channel_disabled / channel_not_found are configuration transitions racing
	// with a probe, not outages: they must not be recorded as failures.
	fake := &fakeProber{
		lat: map[int64]int{},
		errs: map[int64]error{
			1: &discovery.Error{Kind: discovery.ErrorUnavailable, Category: "channel_disabled"},
			2: &discovery.Error{Kind: discovery.ErrorNotFound, Category: "channel_not_found"},
			3: errors.New("real upstream boom"),
		},
	}
	db := openSweepTestDB(t)
	for _, name := range []string{"disabled-race", "deleted-race", "disabled-background"} {
		if _, err := db.Channel.Create(&domain.Channel{Name: name, Status: domain.StatusEnabled}); err != nil {
			t.Fatal(err)
		}
	}
	// Channel 3 is disabled while the probe is in flight returning a plain
	// error: the failure must be dropped because the channel is no longer
	// enabled.
	if _, err := db.Exec(`UPDATE channels SET status = ? WHERE id = 3`, string(domain.StatusDisabled)); err != nil {
		t.Fatal(err)
	}
	svc := New(db, fake, nil, DefaultConfig())

	svc.probeOnce(1)
	svc.probeOnce(2)
	svc.probeOnce(3)

	summaries, err := db.HealthHistory.Summaries(time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(summaries) != 0 {
		t.Fatalf("health history recorded config-race failures: %+v", summaries)
	}
	svc.mu.RLock()
	defer svc.mu.RUnlock()
	for _, id := range []int64{1, 2, 3} {
		if st := svc.status[id]; st.State == StateError || st.State == StateDegraded {
			t.Fatalf("channel %d recorded bogus state %+v", id, st)
		}
	}
	overviews, err := db.Channel.ListOverviews(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	for _, ov := range overviews {
		if ov.HealthState == domain.HealthStateUnhealthy || ov.HealthState == domain.HealthStateDegraded {
			t.Fatalf("channel %d overview recorded bogus health %+v", ov.Channel.ID, ov)
		}
	}
}
