package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/cubbit/dittofs/internal/node/api/auth"
	"github.com/cubbit/dittofs/pkg/metadata/entity"
	merrs "github.com/cubbit/dittofs/pkg/metadata/errors"
	"github.com/cubbit/dittofs/pkg/metadata/kv"
	"github.com/cubbit/dittofs/pkg/node/apiv1"
	"github.com/cubbit/dittofs/pkg/secrets/secreterr"
	"github.com/cubbit/dittofs/pkg/settings"
	"github.com/cubbit/dittofs/pkg/transform/keys"
	"github.com/cubbit/dittofs/pkg/vfs/vfserr"
)

// answerOf is how one error is answered: its status, its code, and whether
// the same request may succeed later unchanged.
type answerOf struct {
	status    int
	code      apiv1.Code
	retryable bool
}

// own answers each of the API's own codes.
var own = map[apiv1.Code]answerOf{
	apiv1.CodeUnauthenticated:        {http.StatusUnauthorized, apiv1.CodeUnauthenticated, false},
	apiv1.CodeForbidden:              {http.StatusForbidden, apiv1.CodeForbidden, false},
	apiv1.CodeGenerationMismatch:     {http.StatusPreconditionFailed, apiv1.CodeGenerationMismatch, false},
	apiv1.CodePreconditionRequired:   {http.StatusPreconditionRequired, apiv1.CodePreconditionRequired, false},
	apiv1.CodeIdempotencyMismatch:    {http.StatusUnprocessableEntity, apiv1.CodeIdempotencyMismatch, false},
	apiv1.CodeManaged:                {http.StatusConflict, apiv1.CodeManaged, false},
	apiv1.CodeOperationRunning:       {http.StatusConflict, apiv1.CodeOperationRunning, true},
	apiv1.CodeNotCancellable:         {http.StatusConflict, apiv1.CodeNotCancellable, false},
	apiv1.CodeLastAdmin:              {http.StatusConflict, apiv1.CodeLastAdmin, false},
	apiv1.CodeNotACopy:               {http.StatusConflict, apiv1.CodeNotACopy, false},
	apiv1.CodeJoined:                 {http.StatusConflict, apiv1.CodeJoined, false},
	apiv1.CodeNotJoined:              {http.StatusConflict, apiv1.CodeNotJoined, false},
	apiv1.CodePasswordChangeRequired: {http.StatusForbidden, apiv1.CodePasswordChangeRequired, false},
	apiv1.CodeThrottled:              {http.StatusTooManyRequests, apiv1.CodeThrottled, true},
	apiv1.CodeStarting:               {http.StatusServiceUnavailable, apiv1.CodeStarting, true},
	apiv1.CodeUnavailable:            {http.StatusServiceUnavailable, apiv1.CodeUnavailable, true},
}

// storeCode is a metadata store error's code, as an error value a row of
// components can name; a *merrs.StoreError matches the row of its code.
type storeCode merrs.ErrorCode

func (c storeCode) Error() string { return merrs.ErrorCode(c).String() }

// components answers each component error, by its name: the first row whose
// error the answered one is, under errors.Is, and only when none is, the row
// of its *merrs.StoreError's code, so a cause the store error carries answers
// before the code that wraps it. A typed error matches the row of the
// sentinel it is, so vfserr's *AccessError answers as ErrAccess.
var components = []struct {
	err error
	answerOf
}{
	// A commit whose outcome was never learnt answers before what the
	// transaction met after it, which may be that commit's own change. The
	// request may be sent again: if it was carried out, its key's record or its
	// precondition tells. A POST with neither tells nothing, so it may be
	// carried out twice.
	{kv.ErrInDoubt, answerOf{http.StatusServiceUnavailable, "in_doubt", true}},
	{merrs.ErrInDoubt, answerOf{http.StatusServiceUnavailable, "in_doubt", true}},
	{entity.ErrGenerationMismatch, answerOf{http.StatusPreconditionFailed, "generation_mismatch", false}},
	{entity.ErrIdempotencyMismatch, answerOf{http.StatusUnprocessableEntity, "idempotency_mismatch", false}},
	{entity.ErrOperationRunning, answerOf{http.StatusConflict, apiv1.CodeOperationRunning, true}},
	{entity.ErrInvalidName, answerOf{http.StatusBadRequest, "invalid_name", false}},
	{entity.ErrInvalidACL, answerOf{http.StatusBadRequest, "invalid_acl", false}},
	// decision: a local name the store's name rule refuses answers the
	// generic invalid code rather than one of its own, as a refused field
	// does: the API answers it through nameField naming the field, and no
	// caller needs to tell the store's rule from the API's checks.
	{entity.ErrLocalName, answerOf{http.StatusBadRequest, "invalid", false}},
	{entity.ErrNameTooLong, answerOf{http.StatusBadRequest, "name_too_long", false}},
	{entity.ErrXattrTooBig, answerOf{http.StatusBadRequest, "xattr_too_big", false}},
	{entity.ErrSyntax, answerOf{http.StatusBadRequest, "syntax", false}},
	{entity.ErrInvalidFile, answerOf{http.StatusBadRequest, "invalid_file", false}},
	{entity.ErrDelay, answerOf{http.StatusConflict, "delay", true}},
	{entity.ErrStale, answerOf{http.StatusConflict, "stale", false}},
	{entity.ErrWrongShare, answerOf{http.StatusBadRequest, "wrong_share", false}},
	{entity.ErrCrossProject, answerOf{http.StatusConflict, "cross_project", false}},
	// The read-only marker's refusal of a delete, an access denial that says
	// why, answered as access is.
	{entity.ErrReadOnlyMarker, answerOf{http.StatusForbidden, "read_only_marker", false}},
	{entity.ErrSystemSecurity, answerOf{http.StatusForbidden, "system_security", false}},
	{entity.ErrInconsistent, answerOf{http.StatusInternalServerError, "inconsistent", false}},
	{entity.ErrBadRow, answerOf{http.StatusInternalServerError, "bad_row", false}},
	{entity.ErrRemovalKeyUnread, answerOf{http.StatusInternalServerError, "removal_key_unread", false}},
	{entity.ErrMoving, answerOf{http.StatusConflict, "moving", true}},
	{entity.ErrRehoming, answerOf{http.StatusConflict, "rehoming", true}},
	// The installation's state refuses a new share, for good.
	{entity.ErrTagsExhausted, answerOf{http.StatusConflict, "tags_exhausted", false}},
	// Open state's conditional writes, which open state answers itself: a
	// client record another write changed first, and an NSM state number
	// another raise already passed; and a namespace create refused while
	// another create on its store holds an overlapping prefix, which a retry
	// after it ends judges again.
	{entity.ErrRecordChanged, answerOf{http.StatusConflict, "record_changed", true}},
	{entity.ErrNSMNotRaised, answerOf{http.StatusConflict, "nsm_not_raised", false}},
	// The write path's answers: a release of a held file, a clone's batches
	// asked for by a caller that does not hold its source, and a sync marks
	// write another journal open replaced or that kept conflicting.
	{entity.ErrFileHeld, answerOf{http.StatusConflict, "file_held", false}},
	{entity.ErrNoIntent, answerOf{http.StatusConflict, "no_intent", false}},
	{entity.ErrCloneNotHeld, answerOf{http.StatusConflict, "clone_not_held", false}},
	{entity.ErrOpenGenMoved, answerOf{http.StatusConflict, "open_gen_moved", false}},
	{entity.ErrSyncMarks, answerOf{http.StatusServiceUnavailable, "sync_marks", true}},

	{vfserr.ErrNotFound, answerOf{http.StatusNotFound, "not_found", false}},
	{vfserr.ErrExist, answerOf{http.StatusConflict, "exist", false}},
	{vfserr.ErrNotEmpty, answerOf{http.StatusConflict, "not_empty", false}},
	{vfserr.ErrNotDir, answerOf{http.StatusBadRequest, "not_dir", false}},
	{vfserr.ErrIsDir, answerOf{http.StatusBadRequest, "is_dir", false}},
	{vfserr.ErrAccess, answerOf{http.StatusForbidden, "access", false}},
	{vfserr.ErrPerm, answerOf{http.StatusForbidden, "perm", false}},
	{vfserr.ErrStale, answerOf{http.StatusConflict, "stale", false}},
	{vfserr.ErrReadOnly, answerOf{http.StatusConflict, "read_only", false}},
	{vfserr.ErrNameTooLong, answerOf{http.StatusBadRequest, "name_too_long", false}},
	{vfserr.ErrInvalid, answerOf{http.StatusBadRequest, "invalid", false}},
	{vfserr.ErrNoSpace, answerOf{http.StatusConflict, "no_space", false}},
	{vfserr.ErrQuota, answerOf{http.StatusConflict, "quota", false}},
	{vfserr.ErrLocked, answerOf{http.StatusConflict, "locked", true}},
	{vfserr.ErrRangeNotLocked, answerOf{http.StatusConflict, "range_not_locked", false}},
	{vfserr.ErrShareViolation, answerOf{http.StatusConflict, "share_violation", true}},
	{vfserr.ErrDeletePending, answerOf{http.StatusConflict, "delete_pending", false}},
	{vfserr.ErrGrace, answerOf{http.StatusServiceUnavailable, "grace", true}},
	{vfserr.ErrDelay, answerOf{http.StatusConflict, "delay", true}},
	{vfserr.ErrBlocked, answerOf{http.StatusConflict, "blocked", true}},
	{vfserr.ErrWrongSecurity, answerOf{http.StatusForbidden, "wrong_security", false}},
	{vfserr.ErrState, answerOf{http.StatusConflict, "state", false}},
	{vfserr.ErrCross, answerOf{http.StatusConflict, "cross", false}},
	{vfserr.ErrIncomplete, answerOf{http.StatusConflict, "incomplete", false}},
	{vfserr.ErrInconsistent, answerOf{http.StatusInternalServerError, "inconsistent", false}},
	{vfserr.ErrLost, answerOf{http.StatusInternalServerError, "lost", false}},
	{vfserr.ErrUnavailable, answerOf{http.StatusServiceUnavailable, "unavailable", true}},
	{vfserr.ErrCorrupt, answerOf{http.StatusInternalServerError, "corrupt", false}},
	{vfserr.ErrIO, answerOf{http.StatusInternalServerError, "io", false}},
	{vfserr.ErrPastEnd, answerOf{http.StatusBadRequest, "past_end", false}},
	// decision: a failed sign-in answers the API's own 401 code, not its
	// name, so a refused credential reads as any other missing or refused
	// token (RFC 23 §5.3) and the body tells no failure apart. It is the one
	// component error answered by another code; withdraw it if a client must
	// tell a failed sign-in from an expired token.
	{vfserr.ErrLogonFailure, answerOf{http.StatusUnauthorized, apiv1.CodeUnauthenticated, false}},
	// A sign-in past its wait, answered with the wait it carries.
	{auth.ErrThrottled, answerOf{http.StatusTooManyRequests, apiv1.CodeThrottled, true}},
	// A password whose NT hash this node holds no key to seal, answered as
	// the missing role key below is, by its own name.
	{auth.ErrNoProtocolKey, answerOf{http.StatusConflict, "no_protocol_key", false}},
	// A spelling no principal holds is a refused value, the name the write
	// carried, not a missing resource.
	{vfserr.ErrUnknownPrincipal, answerOf{http.StatusBadRequest, "unknown_principal", false}},
	{vfserr.ErrFileOpen, answerOf{http.StatusInternalServerError, "file_open", false}},

	// The settings table's refusals of a setting's write.
	{settings.ErrUnknownKey, answerOf{http.StatusBadRequest, "unknown_key", false}},
	{settings.ErrWrongScope, answerOf{http.StatusBadRequest, "wrong_scope", false}},
	{settings.ErrNewerSchema, answerOf{http.StatusConflict, "newer_schema", false}},
	// The store's own refusal of a row above the schema the node opened it
	// to write, answered as the settings table's.
	{entity.ErrNewerSchema, answerOf{http.StatusConflict, "newer_schema", false}},
	{settings.ErrForbidden, answerOf{http.StatusForbidden, "forbidden", false}},
	{settings.ErrRequired, answerOf{http.StatusBadRequest, "required", false}},
	{settings.ErrInvalid, answerOf{http.StatusBadRequest, "invalid", false}},
	// A bound setting is refused by the code RFC 23 names it by.
	{settings.ErrBound, answerOf{http.StatusConflict, "bound_setting", false}},
	{settings.ErrSecretRef, answerOf{http.StatusBadRequest, "secret_ref", false}},
	{settings.ErrFormatVersion, answerOf{http.StatusConflict, "format_version", false}},
	{settings.ErrUnproven, answerOf{http.StatusConflict, "unproven", false}},
	// The material provider's errors (RFC 5 §2.7, Appendix B.2), each by
	// its name.
	//
	// decision: unavailable and unknown material answer 503, retryable,
	// though RFC 23 §4.7's 503 row names only the metadata store, a node
	// starting and the API at its bound: RFC 5 Appendix B.4 and RFC 25 §3.9
	// make both behave as an unavailable remote, which recovers without the
	// client changing anything. Destroyed material and a master key with no
	// passed escrow check are 409, and so is a spent master key, which asks
	// for a rotation. Withdraw it if §4.7 gains rows of its own for them.
	{keys.ErrMaterialUnavailable, answerOf{http.StatusServiceUnavailable, "material_unavailable", true}},
	{keys.ErrUnknownMaterial, answerOf{http.StatusServiceUnavailable, "unknown_material", true}},
	{keys.ErrMaterialDestroyed, answerOf{http.StatusConflict, "material_destroyed", false}},
	{keys.ErrNotEscrowed, answerOf{http.StatusConflict, "not_escrowed", false}},
	{keys.ErrWrapLimit, answerOf{http.StatusConflict, "wrap_limit", false}},
	// The secret provider's refusals of a seal.
	{secreterr.ErrWrongRole, answerOf{http.StatusInternalServerError, "wrong_role", false}},
	{secreterr.ErrWrongKind, answerOf{http.StatusConflict, "wrong_kind", false}},
	{secreterr.ErrKindChanged, answerOf{http.StatusConflict, "kind_changed", false}},
	{secreterr.ErrUnproven, answerOf{http.StatusConflict, "unproven", false}},
	// decision: a role key the bootstrap does not name is 409, not
	// retryable, never RFC 23 §4.7's 503, which names only the store, a node
	// starting and the API at its bound: RFC 13 §7 has every node hold both
	// keys, so the request waits on the operator setting the key, as a spent
	// master key waits on a rotation. Withdraw it if §4.7 gains a row of its
	// own for a node's configuration.
	{secreterr.ErrNoRoleKey, answerOf{http.StatusConflict, "no_role_key", false}},
	// A store or component call whose body is not built yet answers that
	// the node cannot serve it, and that the same request will not succeed
	// on this build.
	{errors.ErrUnsupported, answerOf{http.StatusServiceUnavailable, apiv1.CodeUnavailable, false}},

	// ponytail: the metadata store's codes, and kv's errors below, are
	// answered here because metadata passes them up from Write untranslated.
	// Upgrade by translating them to vfserr or entity errors at Write, after
	// which merrs and kv leave this table and its covered packages.
	{storeCode(merrs.ErrNotFound), answerOf{http.StatusNotFound, "not_found", false}},
	{storeCode(merrs.ErrAccessDenied), answerOf{http.StatusForbidden, "access_denied", false}},
	{storeCode(merrs.ErrAuthRequired), answerOf{http.StatusForbidden, "auth_required", false}},
	{storeCode(merrs.ErrPermissionDenied), answerOf{http.StatusForbidden, "permission_denied", false}},
	{storeCode(merrs.ErrAlreadyExists), answerOf{http.StatusConflict, "already_exists", false}},
	{storeCode(merrs.ErrNotEmpty), answerOf{http.StatusConflict, "not_empty", false}},
	{storeCode(merrs.ErrIsDirectory), answerOf{http.StatusBadRequest, "is_directory", false}},
	{storeCode(merrs.ErrNotDirectory), answerOf{http.StatusBadRequest, "not_directory", false}},
	{storeCode(merrs.ErrInvalidArgument), answerOf{http.StatusBadRequest, "invalid_argument", false}},
	{storeCode(merrs.ErrIOError), answerOf{http.StatusInternalServerError, "io_error", false}},
	{storeCode(merrs.ErrNoSpace), answerOf{http.StatusConflict, "no_space", false}},
	{storeCode(merrs.ErrQuotaExceeded), answerOf{http.StatusConflict, "quota_exceeded", false}},
	{storeCode(merrs.ErrReadOnly), answerOf{http.StatusConflict, "read_only", false}},
	{storeCode(merrs.ErrNotSupported), answerOf{http.StatusBadRequest, "not_supported", false}},
	{storeCode(merrs.ErrInvalidHandle), answerOf{http.StatusBadRequest, "invalid_handle", false}},
	{storeCode(merrs.ErrStaleHandle), answerOf{http.StatusConflict, "stale_handle", false}},
	{storeCode(merrs.ErrLocked), answerOf{http.StatusConflict, "locked", true}},
	{storeCode(merrs.ErrPrivilegeRequired), answerOf{http.StatusForbidden, "privilege_required", false}},
	{storeCode(merrs.ErrNameTooLong), answerOf{http.StatusBadRequest, "name_too_long", false}},
	{storeCode(merrs.ErrDeadlock), answerOf{http.StatusConflict, "deadlock", true}},
	{storeCode(merrs.ErrGracePeriod), answerOf{http.StatusServiceUnavailable, "grace_period", true}},
	{storeCode(merrs.ErrLockConflict), answerOf{http.StatusConflict, "lock_conflict", true}},
	{storeCode(merrs.ErrConflict), answerOf{http.StatusConflict, "conflict", true}},
	{storeCode(merrs.ErrCrossShare), answerOf{http.StatusBadRequest, "cross_share", false}},

	{kv.ErrNotFound, answerOf{http.StatusNotFound, "not_found", false}},
	// A transaction that kept conflicting until its request's context ended
	// is the store's conflict, answered as its code is above: the same
	// request, once the contention passes, may succeed.
	{kv.ErrConflict, answerOf{http.StatusConflict, "conflict", true}},
	// decision: the metadata contract's name for kv's conflict, the same
	// value, answers kv's code, so one conflict has one code whichever name a
	// caller wrapped. Withdraw this if the two ever become distinct values.
	{merrs.ErrTxnConflict, answerOf{http.StatusConflict, "conflict", true}},
	{kv.ErrTooLarge, answerOf{http.StatusBadRequest, "too_large", false}},
	{kv.ErrUncommittedVersion, answerOf{http.StatusInternalServerError, "uncommitted_version", false}},
	// A closed store is a node stopping, which a restarted one answers.
	{kv.ErrClosed, answerOf{http.StatusServiceUnavailable, "closed", true}},
	{merrs.ErrClosed, answerOf{http.StatusServiceUnavailable, "closed", true}},

	// A request whose client went away, or whose deadline passed, is
	// refused as the node being unable to answer it now.
	{context.Canceled, answerOf{http.StatusServiceUnavailable, apiv1.CodeUnavailable, true}},
	{context.DeadlineExceeded, answerOf{http.StatusServiceUnavailable, apiv1.CodeUnavailable, true}},
}

// refusal is a refusal in the API's own terms: one of its codes, with text
// for a person, what it names, and how long the caller should wait before
// trying again, zero for no wait of its own.
type refusal struct {
	code   apiv1.Code
	detail string
	names  []string
	wait   time.Duration
}

func (r *refusal) Error() string { return string(r.code) + ": " + r.detail }

// RetryAfter is how long the caller should wait before trying again.
func (r *refusal) RetryAfter() time.Duration { return r.wait }

// problemOf is err's problem body, without its request ID, and whether the
// table names err: an error it does not name is a 500 with no code, since no
// code of the closed set names it, which the caller counts and logs. Only a
// refusal's, a refused field's or a missing key's fixed text reaches the
// detail; any other error's text stays in the log, since it may carry what
// no caller should read.
func problemOf(err error) (apiv1.Problem, bool) {
	a, ok := lookup(err)
	if !ok {
		a = answerOf{status: http.StatusInternalServerError}
	}
	p := apiv1.Problem{Status: a.status, Code: a.code, Title: http.StatusText(a.status), Retryable: a.retryable}
	var r *refusal
	var f *fieldError
	var running *entity.OperationRunningError
	var comp *componentError
	switch {
	case !ok:
		p.Detail = "internal error"
	case errors.Is(err, kv.ErrInDoubt): // a refusal beside it is not the answer, so nor is its text
	case errors.As(err, &r):
		p.Detail, p.Names = r.detail, r.names
		// A refusal that carries a negative wait is final: no wait makes a
		// retry answer otherwise.
		p.Retryable = p.Retryable && r.wait >= 0
	case errors.As(err, &f):
		p.Field, p.Detail = f.field, f.detail
	case errors.As(err, &comp):
		p.Field, p.Rule, p.Detail = comp.field, comp.rule, comp.detail
		if errors.As(err, &running) {
			p.Names = []string{idString(running.ID)}
		}
	case a.code == "no_protocol_key":
		p.Detail = auth.ErrNoProtocolKey.Error()
	case a.code == "no_role_key":
		p.Detail = "keys.protocol is not set: the secret is sealed under it; set it"
	case errors.As(err, &running):
		p.Detail, p.Names = "an operation of this kind runs on this target", []string{idString(running.ID)}
	}
	return p, ok
}

func lookup(err error) (answerOf, bool) {
	if errors.Is(err, kv.ErrInDoubt) { // before a refusal too, which may be of that commit's own change
		return row(kv.ErrInDoubt)
	}
	var r *refusal
	if errors.As(err, &r) {
		a, ok := own[r.code]
		return a, ok
	}
	if a, ok := row(err); ok {
		return a, true
	}
	var se *merrs.StoreError
	if errors.As(err, &se) {
		return row(storeCode(se.Code))
	}
	return answerOf{}, false
}

// row is the first component row err is.
func row(err error) (answerOf, bool) {
	for _, c := range components {
		if errors.Is(err, c.err) {
			return c.answerOf, true
		}
	}
	return answerOf{}, false
}
