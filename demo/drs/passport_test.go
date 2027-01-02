package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const api = "/ga4gh/drs/v1/objects/"

func testServer(t *testing.T) (*server, *httptest.Server) {
	t.Helper()
	root := t.TempDir()
	for name, text := range map[string]string{"open.txt": "open", "controlled/secret.txt": "secret"} {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	web := httptest.NewUnstartedServer(nil)
	s, err := newServer(root, web.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	web.Config.Handler = s.routes()
	web.Start()
	t.Cleanup(web.Close)
	return s, web
}

func send(t *testing.T, method, url string, tokens ...string) (int, string) {
	t.Helper()
	var body io.Reader
	if method == http.MethodPost {
		text, _ := json.Marshal(map[string]any{"passports": tokens})
		body = strings.NewReader(string(text))
	}
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	text, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(text)
}

func issue(t *testing.T, p *passports, withVisa bool) string {
	t.Helper()
	token, err := p.issue(withVisa)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func TestPassportOpensControlledObject(t *testing.T) {
	_, web := testServer(t)
	_, token := send(t, "GET", web.URL+"/passport")
	token = strings.TrimSpace(token)
	status, body := send(t, "POST", web.URL+api+"controlled/secret.txt", token)
	if status != 200 || strings.Contains(body, "file://") || !strings.Contains(body, "PassportAuth") {
		t.Fatalf("object: %d %s", status, body)
	}
	status, body = send(t, "POST", web.URL+api+"controlled/secret.txt/access/https", token)
	var access accessURL
	if err := json.Unmarshal([]byte(body), &access); status != 200 || err != nil {
		t.Fatalf("access: %d %s", status, body)
	}
	if status, body = send(t, "GET", access.URL); status != 200 || body != "secret" {
		t.Fatalf("data: %d %s", status, body)
	}
	if status, _ = send(t, "GET", strings.Replace(access.URL, "expires=", "expires=9", 1)); status != 403 {
		t.Fatalf("a changed URL: %d", status)
	}
}

func TestControlledObjectIsRefused(t *testing.T) {
	s, web := testServer(t)
	good := issue(t, s.passports, true)
	s.passports.now = func() time.Time { return time.Now().Add(-2 * passportLife) }
	expired := issue(t, s.passports, true)
	s.passports.now = time.Now
	other, err := newPassports(s.passports.issuer)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(good, ".")
	for name, c := range map[string]struct {
		tokens []string
		status int
		says   string
	}{
		"none":          {nil, 401, "needs a GA4GH Passport"},
		"no visa":       {[]string{issue(t, s.passports, false)}, 403, "no visa"},
		"expired":       {[]string{expired}, 401, "expired"},
		"another's key": {[]string{issue(t, other, true)}, 401, "signature"},
		"changed":       {[]string{parts[0] + "." + parts[1] + "A." + parts[2]}, 401, "signature"},
		"unsigned":      {[]string{parts[0] + "." + parts[1] + "."}, 401, "signature"},
		"not a token":   {[]string{"x"}, 401, "not a signed token"},
		"only the visa": {[]string{func() string { c, _ := s.passports.verify(good); return c.Visas[0] }()}, 403, "no visa"},
	} {
		for _, at := range []string{"controlled/secret.txt", "controlled/secret.txt/access/https"} {
			if status, body := send(t, "POST", web.URL+api+at, c.tokens...); status != c.status || !strings.Contains(body, c.says) {
				t.Errorf("%s, %s: %d %s", name, at, status, body)
			}
		}
	}
	for _, at := range []string{api + "controlled/secret.txt", api + "controlled/secret.txt/access/https", "/data/controlled/secret.txt", "/data/controlled/secret.txt?expires=9999999999&signature=x"} {
		if status, body := send(t, "GET", web.URL+at); status != 401 && status != 403 || strings.Contains(body, "file://") {
			t.Errorf("GET %s: %d %s", at, status, body)
		}
	}
	// one good Passport among others is enough
	if status, _ := send(t, "POST", web.URL+api+"controlled/secret.txt", expired, good); status != 200 {
		t.Errorf("expired and good: %d", status)
	}
}

func TestOpenObjectNeedsNoPassport(t *testing.T) {
	_, web := testServer(t)
	for _, method := range []string{"GET", "POST"} {
		if status, body := send(t, method, web.URL+api+"open.txt", "x"); status != 200 || strings.Contains(body, "PassportAuth") {
			t.Errorf("%s: %d %s", method, status, body)
		}
	}
	if status, _ := send(t, "OPTIONS", web.URL+api+"open.txt"); status != 204 {
		t.Errorf("OPTIONS of an open object: %d", status)
	}
	if status, body := send(t, "OPTIONS", web.URL+api+"controlled/secret.txt"); status != 200 || !strings.Contains(body, "PassportAuth") {
		t.Errorf("OPTIONS of a controlled object: %d %s", status, body)
	}
	if status, body := send(t, "GET", web.URL+"/ga4gh/drs/v1/objects"); status != 200 || !strings.Contains(body, "controlled/secret.txt") || strings.Count(body, "file://") != 1 {
		t.Errorf("list: %d %s", status, body)
	}
}
