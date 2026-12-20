package httpapi_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func adminDo(t *testing.T, method, url string, payload any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if payload != nil {
		encoded, _ := json.Marshal(payload)
		reader = bytes.NewReader(encoded)
	}
	req, _ := http.NewRequest(method, url, reader)
	req.Header.Set("Authorization", "Bearer admin-test")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body
}

// TestAdminMissingResourceStatusCodes locks in the admin CRUD answers for ids
// that do not exist: 404 for a missing error rule / redemption code and 409
// for voiding a code that was already redeemed, instead of a generic 500
// "database operation failed" that reads like a broken database.
func TestAdminMissingResourceStatusCodes(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"data":[]}`)
	}))
	defer upstream.Close()
	serverURL, keyToken, _ := setupRelay(t, upstream.URL, "openai")

	rulePayload := map[string]any{
		"name": "ghost-rule", "status_code": 429, "keyword": "rate limit",
		"action": "passthrough", "enabled": true,
	}
	code, body := adminDo(t, http.MethodPut, serverURL+"/admin/error-rules/999999", rulePayload)
	if code != http.StatusNotFound || !strings.Contains(string(body), "error rule not found") {
		t.Fatalf("PUT missing error rule = %d %s", code, body)
	}
	code, body = adminDo(t, http.MethodDelete, serverURL+"/admin/error-rules/999999", nil)
	if code != http.StatusNotFound || !strings.Contains(string(body), "error rule not found") {
		t.Fatalf("DELETE missing error rule = %d %s", code, body)
	}

	code, body = adminDo(t, http.MethodDelete, serverURL+"/admin/redemption-codes/999999", nil)
	if code != http.StatusNotFound || !strings.Contains(string(body), "redemption code not found") {
		t.Fatalf("DELETE missing redemption code = %d %s", code, body)
	}

	resp := post(t, serverURL+"/admin/redemption-codes", map[string]any{"count": 1, "quota_tokens": 1000})
	var minted struct {
		Items []struct {
			ID   int64  `json:"id"`
			Code string `json:"code"`
		} `json:"items"`
	}
	if err := json.Unmarshal(resp, &minted); err != nil || len(minted.Items) != 1 {
		t.Fatalf("mint response = %s", resp)
	}
	redeemReq, _ := http.NewRequest(http.MethodPost, serverURL+"/v1/redemption/redeem",
		strings.NewReader(fmt.Sprintf(`{"code":%q}`, minted.Items[0].Code)))
	redeemReq.Header.Set("Authorization", "Bearer "+keyToken)
	redeemResp, err := http.DefaultClient.Do(redeemReq)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, redeemResp.Body)
	redeemResp.Body.Close()
	if redeemResp.StatusCode != http.StatusOK {
		t.Fatalf("redeem status = %d", redeemResp.StatusCode)
	}

	code, body = adminDo(t, http.MethodDelete, fmt.Sprintf("%s/admin/redemption-codes/%d", serverURL, minted.Items[0].ID), nil)
	if code != http.StatusConflict || !strings.Contains(string(body), "already redeemed") {
		t.Fatalf("DELETE redeemed code = %d %s", code, body)
	}
}

// TestAdminUpdateMissingSiteAndRouteReturn404 verifies PUT on a non-existent
// site or route answers 404 instead of running the update and then failing
// with a 500 "site/route vanished after update".
func TestAdminUpdateMissingSiteAndRouteReturn404(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"data":[]}`)
	}))
	defer upstream.Close()
	serverURL, _, _ := setupRelay(t, upstream.URL, "openai")

	code, body := adminDo(t, http.MethodPut, serverURL+"/admin/sites/999999", map[string]any{
		"name": "ghost-site", "base_url": "http://ghost.example.com", "platform": "openai-compatible",
	})
	if code != http.StatusNotFound || !strings.Contains(string(body), "site not found") {
		t.Fatalf("PUT missing site = %d %s", code, body)
	}
	code, body = adminDo(t, http.MethodPut, serverURL+"/admin/routes/999999", map[string]any{
		"model_pattern": "ghost-model",
	})
	if code != http.StatusNotFound || !strings.Contains(string(body), "route not found") {
		t.Fatalf("PUT missing route = %d %s", code, body)
	}
}

// TestAdminUpdateMissingAlertRuleAndPromptGuardReturn404 verifies PUT on a
// non-existent alert rule or prompt guard answers 404 instead of a fake 200
// (the UPDATE affected zero rows and was silently dropped before).
func TestAdminUpdateMissingAlertRuleAndPromptGuardReturn404(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"data":[]}`)
	}))
	defer upstream.Close()
	serverURL, _, _ := setupRelay(t, upstream.URL, "openai")

	code, body := adminDo(t, http.MethodPut, serverURL+"/admin/alert-rules/999999", map[string]any{
		"name": "ghost-alert", "metric": "request_fail_rate", "operator": "gt",
		"threshold": 0.5, "window_seconds": 3600, "enabled": true,
	})
	if code != http.StatusNotFound || !strings.Contains(string(body), "alert rule not found") {
		t.Fatalf("PUT missing alert rule = %d %s", code, body)
	}

	code, body = adminDo(t, http.MethodPut, serverURL+"/admin/prompt-guards/999999", map[string]any{
		"name": "ghost-guard", "pattern": "secret-[0-9]+", "action": "mask", "enabled": true,
	})
	if code != http.StatusNotFound || !strings.Contains(string(body), "prompt guard not found") {
		t.Fatalf("PUT missing prompt guard = %d %s", code, body)
	}

	// A real rule can still be created and updated normally.
	code, body = adminDo(t, http.MethodPost, serverURL+"/admin/prompt-guards", map[string]any{
		"name": "real-guard", "pattern": "secret-[0-9]+", "action": "mask", "enabled": true,
	})
	if code != http.StatusOK {
		t.Fatalf("POST prompt guard = %d %s", code, body)
	}
	var created struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(body, &created); err != nil || created.ID == 0 {
		t.Fatalf("created prompt guard = %s", body)
	}
	code, body = adminDo(t, http.MethodPut, fmt.Sprintf("%s/admin/prompt-guards/%d", serverURL, created.ID), map[string]any{
		"name": "real-guard-updated", "pattern": "secret-[0-9]+", "action": "reject", "enabled": true,
	})
	if code != http.StatusOK || !strings.Contains(string(body), "real-guard-updated") {
		t.Fatalf("PUT existing prompt guard = %d %s", code, body)
	}
}

// TestAdminCreateChildOfMissingParentReturns404 verifies creating a route
// member or a credential under a non-existent parent answers 404 instead of
// hitting the foreign key and returning an opaque 500.
func TestAdminCreateChildOfMissingParentReturns404(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"data":[]}`)
	}))
	defer upstream.Close()
	serverURL, _, _ := setupRelay(t, upstream.URL, "openai")

	code, body := adminDo(t, http.MethodPost, serverURL+"/admin/routes/999999/members", map[string]any{
		"channel_id": 999999,
	})
	if code != http.StatusNotFound || !strings.Contains(string(body), "route not found") {
		t.Fatalf("POST member under missing route = %d %s", code, body)
	}
	code, body = adminDo(t, http.MethodPost, serverURL+"/admin/sites/999999/credentials", map[string]any{
		"secret": "sk-test",
	})
	if code != http.StatusNotFound || !strings.Contains(string(body), "site not found") {
		t.Fatalf("POST credential under missing site = %d %s", code, body)
	}
}
