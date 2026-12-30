package writ

import (
	"context"
	"slices"
)

// Principal is who calls a use case, as the transport established it. A
// use case reads it with [PrincipalFrom] to authorize the call or to record
// who made a change. It is deliberately small and independent of any
// identity provider; github.com/luminyra/writ/writpass fills it from the
// Identity-* headers that a Luminyra gateway (quay, pier) signs.
type Principal struct {
	// Subject identifies the caller, such as a user ID.
	Subject string
	// App is the application the caller signed in to.
	App string
	// Org is the organization the caller acts in, or empty.
	Org string
	// Roles are the caller's roles in App.
	Roles []string
	// OrgRoles are the caller's roles in Org.
	OrgRoles []string
	// Scopes are the OAuth scopes granted to the caller.
	Scopes []string
}

// HasRole reports whether p has any of roles in its app.
func (p Principal) HasRole(roles ...string) bool { return containsAny(p.Roles, roles) }

// HasOrgRole reports whether p has any of roles in its organization.
func (p Principal) HasOrgRole(roles ...string) bool { return containsAny(p.OrgRoles, roles) }

// HasScope reports whether p was granted every one of scopes.
func (p Principal) HasScope(scopes ...string) bool {
	for _, s := range scopes {
		if !slices.Contains(p.Scopes, s) {
			return false
		}
	}
	return true
}

func containsAny(held, wanted []string) bool {
	for _, w := range wanted {
		if slices.Contains(held, w) {
			return true
		}
	}
	return false
}

type principalKey struct{}

// WithPrincipal returns ctx carrying p for [PrincipalFrom]. A transport, a
// test or a message consumer acting for a user calls it before a use case.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFrom returns the principal in ctx. It reports false when there
// is none, or its Subject is empty.
func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok && p.Subject != ""
}

// Authenticate puts the principal that find returns in the context of
// each call, unless the context already carries one. find adapts an
// identity that something else verified, such as
// github.com/luminyra/ward/sdk/go's FromContext; returning false leaves the
// call without a principal. With required, a call without a principal
// fails with [ErrUnauthenticated] before the handler runs.
func Authenticate(find func(context.Context) (Principal, bool), required bool) Middleware {
	if find == nil {
		panic("writ: Authenticate needs a function that finds the principal")
	}
	return func(ctx context.Context, call Call, next func(context.Context) error) error {
		if _, ok := PrincipalFrom(ctx); !ok {
			if p, ok := find(ctx); ok && p.Subject != "" {
				ctx = WithPrincipal(ctx, p)
			} else if required {
				return ErrUnauthenticated
			}
		}
		return next(ctx)
	}
}

// Authorize lets a call through when allow returns nil for its principal,
// and returns allow's error otherwise. A call without a principal fails
// with [ErrUnauthenticated]. Return [ErrForbidden], or an error wrapping
// it, to refuse:
//
//	writ.Authorize(func(p writ.Principal) error {
//		if !p.HasRole("admin") {
//			return writ.ErrForbidden
//		}
//		return nil
//	})
func Authorize(allow func(Principal) error) Middleware {
	if allow == nil {
		panic("writ: Authorize needs a policy")
	}
	return func(ctx context.Context, _ Call, next func(context.Context) error) error {
		p, ok := PrincipalFrom(ctx)
		if !ok {
			return ErrUnauthenticated
		}
		if err := allow(p); err != nil {
			return err
		}
		return next(ctx)
	}
}
