package writpass_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/luminyra/seal"
	"github.com/luminyra/seal/pass"
	"github.com/luminyra/writ"
	"github.com/luminyra/writ/writpass"
)

func TestPrincipal(t *testing.T) {
	if _, ok := writpass.Principal(t.Context()); ok {
		t.Fatal("found a principal in an empty context")
	}
	id := pass.Identity{Subject: "u-1", App: "aha", Org: "org-1", Roles: []string{"admin"}, OrgRoles: []string{"owner"}, Scopes: []string{"read"}}
	p, ok := writpass.Principal(pass.WithIdentity(t.Context(), id))
	if !ok || p.Subject != "u-1" || p.App != "aha" || p.Org != "org-1" || !p.HasRole("admin") || !p.HasOrgRole("owner") || !p.HasScope("read") {
		t.Fatalf("%+v", p)
	}
	id.Roles[0] = "changed"
	if !slices.Equal(p.Roles, []string{"admin"}) {
		t.Fatal("shares the identity's roles")
	}
	if _, ok := writpass.Principal(pass.WithIdentity(t.Context(), pass.Identity{App: "aha"})); ok {
		t.Fatal("a principal without a subject")
	}

	claims := &seal.Claims{Subject: "u-2", Audience: []string{"aha"}}
	if p, ok := writpass.Principal(seal.WithClaims(t.Context(), claims)); !ok || p.Subject != "u-2" || p.App != "aha" {
		t.Fatalf("%+v", p)
	}
	if _, ok := writpass.Principal(seal.WithClaims(t.Context(), nil)); ok {
		t.Fatal("nil claims")
	}
	bad := &seal.Claims{Subject: "u-3", Raw: map[string]json.RawMessage{pass.ClaimRoles: json.RawMessage("42")}}
	if _, ok := writpass.Principal(seal.WithClaims(t.Context(), bad)); ok {
		t.Fatal("claims that do not map")
	}
}

// Signed Identity-* headers reach the use case as its principal.
func TestGatewayHeaders(t *testing.T) {
	secret := make([]byte, pass.MinSecretSize)
	signer, err := pass.NewSigner(pass.SignerConfig{Secret: secret})
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := pass.NewVerifier(pass.VerifierConfig{Secrets: [][]byte{secret}})
	if err != nil {
		t.Fatal(err)
	}
	who := writ.Func[struct{}, string](func(ctx context.Context, _ struct{}) (string, error) {
		p, _ := writ.PrincipalFrom(ctx)
		return p.Subject + "/" + p.Org, nil
	})
	q := writ.NewQuery("me.Get", who, writ.Authenticate(writpass.Principal, true))
	api := verifier.HTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		out, err := q.Handle(r.Context(), struct{}{})
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(out))
	}))
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	if err := signer.Write(pass.HeaderCarrier(r.Header), pass.Identity{Subject: "u-1", Org: "org-1"}); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	api.ServeHTTP(w, r)
	if w.Body.String() != "u-1/org-1" {
		t.Fatal(w.Code, w.Body.String())
	}
}
