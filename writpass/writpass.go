// Package writpass fills the [writ.Principal] of a use case from the
// caller that github.com/luminyra/seal verified: the identity a Luminyra
// gateway, quay or pier, passes on in signed Identity-* headers, or the
// claims of a verified access token. It is a separate module so that writ
// itself does not depend on seal.
//
// Verify the request in the transport, with a pass.Verifier, a ward
// Verifier from github.com/luminyra/ward/sdk/go or any seal verifier, then
// let writ find the principal:
//
//	mux.Handle("/", verifier.HTTP(api))
//
//	place := writ.NewCommand("orders.PlaceOrder", handler,
//		writ.Authenticate(writpass.Principal, true), ...)
package writpass

import (
	"context"
	"slices"

	"github.com/luminyra/seal"
	"github.com/luminyra/seal/pass"
	"github.com/luminyra/writ"
)

// Principal returns the principal of the caller verified in ctx: the
// gateway identity that pass.Verifier or a ward Verifier put there, or
// else the identity in the token claims that a seal verifier put there,
// read with pass.FromClaims. It reports false when ctx carries neither, or
// the caller has no subject. Pass it to writ.Authenticate.
func Principal(ctx context.Context) (writ.Principal, bool) {
	id, ok := pass.FromContext(ctx)
	if !ok {
		claims, found := seal.FromContext(ctx)
		if !found {
			return writ.Principal{}, false
		}
		var err error
		if id, err = pass.FromClaims(claims); err != nil {
			return writ.Principal{}, false
		}
	}
	if id.Subject == "" {
		return writ.Principal{}, false
	}
	return FromIdentity(id), true
}

// FromIdentity returns the principal of a gateway identity, such as one
// that pass.Verifier.Read read from the headers of a dove message.
func FromIdentity(id pass.Identity) writ.Principal {
	return writ.Principal{
		Subject: id.Subject, App: id.App, Org: id.Org,
		Roles: slices.Clone(id.Roles), OrgRoles: slices.Clone(id.OrgRoles), Scopes: slices.Clone(id.Scopes),
	}
}
