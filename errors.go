package writ

import (
	"strconv"

	"github.com/luminyra/errs"
)

// Errors that use cases return for the common refusals. Compare them with
// [errors.Is]. Each carries an errs.Code, such as WRIT_NOT_FOUND, and an
// HTTPStatus method, so github.com/luminyra/trans answers with the right
// HTTP status or gRPC code without writ importing it.
var (
	// ErrNotFound reports that an aggregate or a read model does not exist.
	ErrNotFound error = sentinel("not found", "WRIT_NOT_FOUND", 404)
	// ErrConflict reports a version that is no longer current: another
	// command changed the aggregate since it was loaded. Load it again and
	// retry, or tell the caller.
	ErrConflict error = sentinel("version conflict", "WRIT_CONFLICT", 409)
	// ErrUnauthenticated reports a use case called without a [Principal]
	// where it needs one.
	ErrUnauthenticated error = sentinel("unauthenticated", "WRIT_UNAUTHENTICATED", 401)
	// ErrForbidden reports a principal that may not run the use case.
	ErrForbidden error = sentinel("forbidden", "WRIT_FORBIDDEN", 403)
)

// Attribute keys that [NotFound] and [Conflict] attach.
const (
	// KindKey names the kind of aggregate, such as "order".
	KindKey errs.Key[string] = "writ.kind"
	// IDKey is the aggregate's ID.
	IDKey errs.Key[string] = "writ.id"
	// VersionKey is the version the command expected.
	VersionKey errs.Key[int64] = "writ.version"
)

// statusError is a sentinel with an HTTP status. It wraps an errs sentinel
// so that errs.Code reads its code.
type statusError struct {
	err    error
	status int
}

func sentinel(msg, code string, status int) statusError {
	return statusError{errs.Sentinel("writ: "+msg, errs.Code.Attr(code)), status}
}

func (e statusError) Error() string   { return e.err.Error() }
func (e statusError) Unwrap() error   { return e.err }
func (e statusError) HTTPStatus() int { return e.status }

// NotFound returns [ErrNotFound] for the aggregate of kind with id, such as
// NotFound("order", id).
func NotFound(kind, id string) error {
	return errs.Wrap(ErrNotFound, kind+" "+strconv.Quote(id), KindKey.Attr(kind), IDKey.Attr(id))
}

// Conflict returns [ErrConflict] for the aggregate of kind with id whose
// stored version was not version, the one it was loaded at. A repository
// returns it when an update matched no row, as in
//
//	UPDATE orders SET ..., version = version + 1 WHERE id = $1 AND version = $2
func Conflict(kind, id string, version int64) error {
	return errs.Wrap(ErrConflict, kind+" "+strconv.Quote(id)+" at version "+strconv.FormatInt(version, 10),
		KindKey.Attr(kind), IDKey.Attr(id), VersionKey.Attr(version))
}
