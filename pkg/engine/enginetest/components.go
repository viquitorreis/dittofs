package enginetest

import "slices"

// component is one part of the offload path an option asks the fixture to
// compose beside the engine. Its order is the order New checks them in.
type component int

const (
	carver component = iota
	chain
	syncer
	refs
	nComponents // the count of components, never one itself
)

// String is the component's name as a refusal names it.
func (c component) String() string {
	return [nComponents]string{"carver", "chain", "syncer", "Refs"}[c]
}

// builtComponents is every component the fixture can compose. Only this file
// names what is composed: the epic that composes a component adds it here and
// builds it in the same change.
func builtComponents() []component { return []component{carver, chain, refs} }

// WithCarver asks for the carver and the assembler, as the node's content
// wiring builds them. Every start composes them, through the content
// wiring's Offload, at Target; the option only records that a row needs them.
func WithCarver() Option { return asking(carver) }

// WithChain asks for the transform chain over an in-memory key provider, one
// per store configuration. Every start composes it, through the content
// wiring's Offload; the option only records that a row needs it.
func WithChain() Option { return asking(chain) }

// WithSyncer asks for the syncer over an in-memory remote store, through the
// codec's store, under the store's fault wrapper; New refuses it by name until
// the fixture composes it. The fixture's syncer runs no pass on its own: a row
// drives every pass through RunPass or RunPassUpTo.
func WithSyncer() Option { return asking(syncer) }

// WithRefs asks for the block reference records over the fixture's store,
// which DropRefs needs.
//
// decision: the option counts as built though the engine is not handed the
// records, as DropRefs needs the store alone and the engine's Deps has no
// place for them yet. Overturned by the change that gives Deps that place: it
// hands them over here.
func WithRefs() Option { return asking(refs) }

// NoReadaheadBytes is the read-ahead cap WithoutReadahead binds: one byte,
// below any block the window counts in, so no window ever opens.
const NoReadaheadBytes = 1

// WithoutReadahead turns read-ahead off for every share the fixture binds,
// the first share and the second, with a read-ahead cap below one block,
// since the share settings refuse a zero one. A read continuing the last is
// then a scan longer than the window, so its fetched bytes do not fill the
// journal either.
//
// decision: one cap turns off both the window and the fill of a continuing
// read, as the engine has no switch for read-ahead alone. The fixture sets
// no flow, so until offload's attach composes one the option changes no
// read. Withdrawn if a row comparing read-ahead on and off must keep a
// continuing read's fill: that needs an engine switch for read-ahead alone.
func WithoutReadahead() Option { return func(f *Fixture) { f.noReadahead = true } }

func asking(c component) Option {
	return func(f *Fixture) { f.asked = append(f.asked, c) }
}

// missing is the first component asked and not built, in the order carver,
// chain, syncer, Refs, whatever order they were asked in; false when every
// one asked is built.
func missing(asked, built []component) (component, bool) {
	for c := carver; c < nComponents; c++ {
		if slices.Contains(asked, c) && !slices.Contains(built, c) {
			return c, true
		}
	}

	return 0, false
}

// refusal is the text New fails with for the first component asked and not
// built; false when it fails with none.
func refusal(asked, built []component) (string, bool) {
	c, ok := missing(asked, built)
	if !ok {
		return "", false
	}

	return refuseComponent(c), true
}

// refuseMissing fails the test at the first component its options asked for
// that the fixture cannot compose, before anything is opened.
func (f *Fixture) refuseMissing() {
	f.t.Helper()
	if msg, ok := refusal(f.asked, builtComponents()); ok {
		f.t.Fatal(msg)
	}
}

// refuseComponent is the refusal of an option's component, not composed yet;
// see refuse's decision, which covers both.
func refuseComponent(c component) string {
	return "fixture: the " + c.String() + " is not composed"
}

// refuse is the refusal of a control over what, not built yet. It and
// refuseComponent are the only places the text of the fixture's refusal of
// what it cannot do yet is formed.
//
// decision: a row that asks for a component or a control not built fails at
// this one check, so its known failure names one stable message, rather than
// being written only up to the part that exists. It stands in until the
// fixture composes every component and builds every control; withdraw it
// when the last refusal is replaced by its composition.
func refuse(what string) string {
	return "fixture: " + what + " is not built"
}
