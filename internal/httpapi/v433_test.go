package httpapi_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

// TestClearRouteMemberHealthReleasesChannelAccountError pins the v4.33.0
// follow-up to CoolByChannel: account_error cools every route member of the
// channel, so clearing just the clicked member must also release its siblings
// (otherwise the click is a no-op and the channel stays out of rotation).
func TestClearRouteMemberHealthReleasesChannelAccountError(t *testing.T) {
	base, _, db := setupServer(t, "http://127.0.0.1:1")

	member, err := db.RouteMember.GetByID(1)
	if err != nil || member == nil {
		t.Fatalf("seed member: %v", err)
	}
	otherRoute, err := db.Route.Create(&domain.Route{ModelPattern: "second-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := db.RouteMember.Create(&domain.RouteMember{RouteID: otherRoute, ChannelID: member.ChannelID, Priority: 10, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	otherChannel, err := db.Channel.Create(&domain.Channel{Name: "second", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	thirdRoute, err := db.Route.Create(&domain.Route{ModelPattern: "third-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	otherMember, err := db.RouteMember.Create(&domain.RouteMember{RouteID: thirdRoute, ChannelID: otherChannel, Priority: 10, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if _, err := db.RouteMember.CoolByChannel(member.ChannelID, now, 30*time.Minute, "account_error"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RouteMember.CoolByChannel(otherChannel, now, 30*time.Minute, "account_error"); err != nil {
		t.Fatal(err)
	}

	req, _ := http.NewRequest(http.MethodPost, base+"/admin/route-members/1/clear-health", nil)
	req.Header.Set("Authorization", "Bearer admin-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("clear health status = %d, want 200", resp.StatusCode)
	}

	for _, id := range []int64{1, sibling} {
		m, err := db.RouteMember.GetByID(id)
		if err != nil {
			t.Fatal(err)
		}
		if m.CooldownUntil != nil || m.LastError != "" {
			t.Fatalf("member %d still cooled after clear: cooldown=%v last_error=%q", id, m.CooldownUntil, m.LastError)
		}
	}
	other, err := db.RouteMember.GetByID(otherMember)
	if err != nil {
		t.Fatal(err)
	}
	if other.CooldownUntil == nil {
		t.Fatal("account_error rows of another channel must stay cooled")
	}
}
