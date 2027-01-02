// Controlled access with GA4GH Passports, in both of its roles: a broker, which
// issues Passports, and the DRS side, which checks them before it gives out what is
// under controlled/.
//
// A Passport is a signed token (a JWT) with visas in it, each a signed token of its
// own that says what its holder may use. https://ga4gh.github.io/data-security/ga4gh-passport
//
//	GET  /passport                             a Passport with the visa for controlled/
//	GET  /passport?visa=none                   a Passport without it
//	GET  /.well-known/jwks.json                the public key that checks their signatures
//	OPTIONS /ga4gh/drs/v1/objects/{id}         whether an object needs a Passport, and whose
//	POST /ga4gh/drs/v1/objects/{id}            the object, for {"passports": [...]}
//	POST /ga4gh/drs/v1/objects/{id}/access/... its URL, likewise
//
// What is not real: this broker gives a Passport to whoever asks. A real one has
// people sign in, and a data access committee decides who gets a visa.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	controlledDir = "controlled/"
	passportLife  = time.Hour
	urlLife       = 5 * time.Minute
	researcher    = "researcher@example.org"
	keyID         = "drs-lite"
)

type passports struct {
	issuer string // the broker's URL, which its tokens name
	key    *ecdsa.PrivateKey
	urlKey []byte // signs the download URLs of controlled objects
	now    func() time.Time
}

func newPassports(issuer string) (*passports, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	urlKey := make([]byte, 32)
	if _, err := rand.Read(urlKey); err != nil {
		return nil, err
	}
	return &passports{issuer, key, urlKey, time.Now}, nil
}

// dataset is the name that the visa has for what is under controlled/.
func (p *passports) dataset() string { return p.issuer + "/" + strings.TrimSuffix(controlledDir, "/") }

func isControlled(id string) bool { return strings.HasPrefix(id, controlledDir) }

type visa struct {
	Type     string `json:"type"`
	Asserted int64  `json:"asserted"`
	Value    string `json:"value"`
	Source   string `json:"source"`
	By       string `json:"by,omitempty"`
}

type claims struct {
	Issuer   string   `json:"iss"`
	Subject  string   `json:"sub"`
	IssuedAt int64    `json:"iat"`
	Expires  int64    `json:"exp"`
	Scope    string   `json:"scope,omitempty"`
	Visas    []string `json:"ga4gh_passport_v1,omitempty"`
	Visa     *visa    `json:"ga4gh_visa_v1,omitempty"`
}

var b64 = base64.RawURLEncoding

func (p *passports) sign(typ string, c claims) (string, error) {
	header, err := json.Marshal(map[string]string{"alg": "ES256", "typ": typ, "kid": keyID, "jku": p.issuer + "/.well-known/jwks.json"})
	if err != nil {
		return "", err
	}
	body, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	text := b64.EncodeToString(header) + "." + b64.EncodeToString(body)
	sum := sha256.Sum256([]byte(text))
	r, s, err := ecdsa.Sign(rand.Reader, p.key, sum[:])
	if err != nil {
		return "", err
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])
	return text + "." + b64.EncodeToString(sig), nil
}

// issue makes a Passport, with or without the visa for controlled/.
func (p *passports) issue(withVisa bool) (string, error) {
	now := p.now()
	c := claims{Issuer: p.issuer, Subject: researcher, IssuedAt: now.Unix(), Expires: now.Add(passportLife).Unix()}
	visas := []string{}
	if withVisa {
		v := c
		v.Visa = &visa{"ControlledAccessGrants", now.Unix(), p.dataset(), p.issuer, "dac"}
		token, err := p.sign("vnd.ga4gh.visa+jwt", v)
		if err != nil {
			return "", err
		}
		visas = append(visas, token)
	}
	c.Scope, c.Visas = "openid ga4gh_passport_v1", visas
	return p.sign("vnd.ga4gh.passport+jwt", c)
}

// verify checks a token's signature, issuer and time. The key is always this
// server's own: what a token says about its key (kid, jku, alg) is not to be trusted.
func (p *passports) verify(token string) (claims, error) {
	var c claims
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return c, errors.New("it is not a signed token")
	}
	sig, err := b64.DecodeString(parts[2])
	if err != nil || len(sig) != 64 {
		return c, errors.New("its signature is wrong")
	}
	sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if !ecdsa.Verify(&p.key.PublicKey, sum[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])) {
		return c, errors.New("its signature is wrong")
	}
	body, err := b64.DecodeString(parts[1])
	if err != nil {
		return c, errors.New("it can't be read")
	}
	if err := json.Unmarshal(body, &c); err != nil {
		return c, errors.New("it can't be read")
	}
	if c.Issuer != p.issuer {
		return c, fmt.Errorf("it is from %s", c.Issuer)
	}
	if !p.now().Before(time.Unix(c.Expires, 0)) {
		return c, errors.New("it has expired")
	}
	return c, nil
}

// admit says whether the Passports open what is under controlled/, or else the
// HTTP status and the reason why not.
func (p *passports) admit(tokens []string) (int, string) {
	if len(tokens) == 0 {
		return http.StatusUnauthorized, "this object needs a GA4GH Passport. Get one from " + p.issuer + "/passport"
	}
	reason := ""
	for _, token := range tokens {
		c, err := p.verify(token)
		if err != nil {
			reason = err.Error()
			continue
		}
		for _, t := range c.Visas {
			v, err := p.verify(t)
			if err == nil && v.Subject == c.Subject && v.Visa != nil && v.Visa.Type == "ControlledAccessGrants" && v.Visa.Value == p.dataset() {
				return http.StatusOK, ""
			}
		}
		return http.StatusForbidden, "the GA4GH Passport has no visa for " + p.dataset()
	}
	return http.StatusUnauthorized, "the GA4GH Passport was refused: " + reason
}

// signURL lets a download URL be used for a few minutes, as an S3 presigned URL can.
func (p *passports) signURL(id string) string {
	expires := strconv.FormatInt(p.now().Add(urlLife).Unix(), 10)
	return "?expires=" + expires + "&signature=" + p.urlSignature(id, expires)
}

func (p *passports) urlSignature(id, expires string) string {
	mac := hmac.New(sha256.New, p.urlKey)
	mac.Write([]byte(id + "\n" + expires))
	return b64.EncodeToString(mac.Sum(nil))
}

func (p *passports) allowsURL(id string, r *http.Request) bool {
	q := r.URL.Query()
	expires := q.Get("expires")
	until, err := strconv.ParseInt(expires, 10, 64)
	return err == nil && p.now().Unix() < until && hmac.Equal([]byte(q.Get("signature")), []byte(p.urlSignature(id, expires)))
}

// authorizations is what DRS says about who may read an object.
func (p *passports) authorizations(id string) map[string]any {
	return map[string]any{"drs_object_id": id, "supported_types": []string{"PassportAuth"}, "passport_auth_issuers": []string{p.issuer}}
}

func (p *passports) handleIssue(w http.ResponseWriter, r *http.Request) {
	token, err := p.issue(r.URL.Query().Get("visa") != "none")
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "text/plain")
	fmt.Fprintln(w, token)
}

func (p *passports) handleKeys(w http.ResponseWriter, _ *http.Request) {
	x, y := make([]byte, 32), make([]byte, 32)
	p.key.X.FillBytes(x)
	p.key.Y.FillBytes(y)
	writeJSON(w, http.StatusOK, map[string]any{"keys": []map[string]string{{
		"kty": "EC", "crv": "P-256", "alg": "ES256", "use": "sig", "kid": keyID, "x": b64.EncodeToString(x), "y": b64.EncodeToString(y)}}})
}
