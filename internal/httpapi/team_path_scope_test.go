package httpapi

import (
	"net/http"
	"testing"
)

// A limited administrator (role "admin") is scoped to the team-management API.
// That scope used to be decided with strings.HasPrefix(path, "/admin/team/"),
// which is only correct while nothing upstream rewrites the path: a dot segment,
// a doubled slash or a trailing-slash variant would slip past a prefix test and
// leave the decision resting on the router's normalisation instead of on this
// check. The scope is now matched on segments and rejects anything ambiguous.
func TestTeamPathAllowsLimitedAdminScope(t *testing.T) {
	cases := []struct {
		method string
		path   string
		want   bool
	}{
		{http.MethodGet, "/admin/team/members", true},
		{http.MethodPost, "/admin/team/members", true},
		{http.MethodPatch, "/admin/team/users/7", true},
		{http.MethodGet, "/admin/mode", true},
		{http.MethodPatch, "/admin/mode", false},
		{http.MethodPost, "/admin/mode/owner", false},
		{http.MethodGet, "/admin/team", false},
		{http.MethodGet, "/admin/team/", false},
		{http.MethodGet, "/admin/sites", false},
		{http.MethodGet, "/admin/team/../sites", false},
		{http.MethodGet, "/admin/team/x/../../sites", false},
		{http.MethodGet, "/admin//team/members", false},
		{http.MethodGet, "/admin/./team/members", false},
		{http.MethodGet, "/admin/teams", false},
		{http.MethodGet, "/admin/teamx/members", false},
		{http.MethodGet, "/team/members", false},
		{http.MethodGet, "/", false},
		{http.MethodGet, "", false},
		{http.MethodPost, "/admin/self-update/apply", false},
		{http.MethodGet, "/admin/runtime-settings", false},
	}
	for _, tc := range cases {
		if got := teamPathAllows(tc.method, tc.path); got != tc.want {
			t.Errorf("teamPathAllows(%s %q) = %v, want %v", tc.method, tc.path, got, tc.want)
		}
	}
}
