package engine

import (
	"errors"
	"go/build"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const module = "github.com/cubbit/dittofs/"

// allowed is every import a package of the engine may have besides the
// standard library and the engine's own packages. Each entry names the
// packages under this directory it applies to; "*" is every one. The
// filesystem's package is not on it: the engine takes only its errors, from
// pkg/vfs/vfserr. Open state, and the node's content wiring that builds,
// starts and stops it with the engine, are the fixture's and the unit
// tests', which run them for real.
var allowed = map[string][]string{
	module + "pkg/journal": {"*"},
	module + "pkg/health":  {"*"},
	// The watchdog the node counts each journal's work scheduler in: the
	// engine takes it as Deps.Watch, and only the fixture and the unit tests
	// build one.
	module + "pkg/health/monitor":  {"enginetest", unitTests},
	module + "pkg/metadata/entity": {"*"},
	module + "pkg/metadata/errors": {"*"},
	// The metadata store's implementation is the tests' alone, the
	// conformance suite's tagged test files among them: the engine takes its
	// views' types and errors from the metadata contract. The pipeline's
	// tests read the store, and fault its key-value store, as the fixture
	// does.
	module + "pkg/metadata": {"enginetest", "conformance", unitTests, internalTests, "offload_test"},
	// The syncer's contract alone, for the store a share names: never its
	// implementation. pkg/syncer's TestImportRule holds the contract, through
	// everything it reaches, to the remote tier's contract and the standard
	// library, so the allowance reaches no implementation through it.
	module + "pkg/syncer": {"*"},
	// The work scheduler, a library every component instantiates, whose
	// figures Stats reports.
	module + "pkg/workqueue":         {"*"},
	module + "pkg/openstate":         {"enginetest", unitTests},
	module + "internal/node/content": {"enginetest", unitTests},
	module + "pkg/vfs/vfserr":        {"*"},
	// The test fixture composes the engine over the real journal, its seam and
	// profiler, the real store on an in-memory kv.KV, and a test clock. The
	// unit tests' start failure tests, and the fixture's rows of the self-fence,
	// put the fault-injecting kv.KV under that store. The salvage export's
	// tests fail a read with a storage fault under the real journal.
	module + "pkg/journal/journaltest":     {"enginetest", internalTests, unitTests},
	module + "pkg/journal/journaltest/kit": {"enginetest", unitTests},
	// The fixture plants a segment recovery rebuilds a file from under a
	// second tag, which no journal call writes.
	module + "pkg/journal/journaltest/raw": {"enginetest"},
	module + "internal/prof":               {"enginetest", unitTests, "offload_test"},
	module + "internal/statfs":             {"."},
	// A salvage export syncs its directory the way each platform can.
	module + "pkg/internal/dirsync":      {"."},
	module + "pkg/metadata/kv":           {"enginetest", unitTests},
	module + "pkg/metadata/kv/badgerkv":  {"enginetest", unitTests},
	module + "pkg/metadata/kv/keys":      {"enginetest", "conformance", unitTests},
	module + "pkg/metadata/kv/kvtest":    {"enginetest", unitTests, "offload_test"},
	module + "pkg/metadata/metadatatest": {"enginetest", unitTests},
	module + "pkg/sim":                   {"enginetest", "conformance", unitTests, internalTests, "offload_test"},
	// The remote tier's contract and RFC 4's in-memory store under its fault
	// wrapper, which the fixture composes for the offload rows and the rows
	// inject faults into. "conformance" is the whole conformance package,
	// every build tag's files together.
	//
	// The engine's own package reads the remote tier's errors and the
	// material errors a fetch ends with, both contracts; its unit tests fetch
	// through RFC 3's syncer over the codec over that store, the codec's
	// chain over RFC 5's in-memory key provider. The fixture's store
	// configuration composes the chain over the key provider's contract and
	// its in-memory provider, which WrapKeys wraps.
	//
	// The offload pipeline types its put ports over the remote tier's, the
	// transform chain's and the key provider's contracts; its tests put
	// through RFC 3's syncer over the codec over that store, the chain over
	// the in-memory key provider, through the node's content wiring, as the
	// fixture's NewPuts composes them.
	module + "pkg/remote":                   {".", "enginetest", "conformance", unitTests, "offload", "offload_test"},
	module + "pkg/remote/memory":            {"enginetest", "conformance", unitTests, "offload_test"},
	module + "pkg/remote/codec":             {unitTests, "enginetest"},
	module + "pkg/syncer/pool":              {unitTests, "enginetest"},
	module + "pkg/transform":                {unitTests, "enginetest", "offload", "offload_test"},
	module + "pkg/transform/chain":          {unitTests, "enginetest"},
	module + "pkg/transform/encrypt/aesgcm": {unitTests},
	module + "pkg/transform/keys":           {".", "enginetest", unitTests, "offload", "offload_test"},
	module + "pkg/transform/keys/provider":  {unitTests},
	module + "pkg/transform/keystest":       {"enginetest", unitTests},
	module + "internal/archtest":            {internalTests},
	// The salvage export's tests seal through the real key provider over a
	// key file, and read the export back as an operator's tool would,
	// unwrapping its key with the master key.
	module + "internal/keyfile": {unitTests},
	module + "pkg/keyprovider":  {unitTests},
	// The offload pipeline takes the carver's root, whose settings it holds
	// sealed, and reaches the cut only through its port: it never imports
	// carve or the assembler (RFC 8 §2.8). The carver's internal parameters,
	// which its root reaches, Go's internal rule keeps out of a direct
	// import. Each other component's contract joins with the port that first
	// types over it. The pipeline's tests and the engine's unit tests build
	// settings and cut with carve, and recompute chunk IDs with it.
	module + "pkg/carver":       {"offload", "offload_test", "enginetest", unitTests},
	module + "pkg/carver/carve": {"offload_test", "enginetest", unitTests},
	// The pipeline's tests and the engine's unit tests fold through the
	// real assembler, behind the Carver port's NewFold.
	module + "pkg/carver/assembler": {"offload_test", unitTests},
	// The operation sequence harness that the engine's fuzz target runs under.
	module + "test/fuzz": {unitTests},
	// The engine reads free space through the system packages' statfs and
	// GetDiskFreeSpaceEx, and the salvage path's identity through their stat,
	// statfs, volume calls and DeviceIoControl, whose answers it parses.
	"golang.org/x/sys/unix":    {"."},
	"golang.org/x/sys/windows": {"."},
}

// unitTests names the engine's external test package, whose unit
// composition runs the engine over the fake journal, the real store on an
// in-memory kv.KV, a test clock and the profiler, and whose start failure
// tests put the fault-injecting kv.KV under that store. The engine's own
// files import none of them.
const unitTests = "._test"

// internalTests names the engine's test files in its own package, which use
// the test clock and a real journal fixture to check the version-limit probe.
const internalTests = "._internal"

// TestImportRule walks every package under this directory, test packages
// included, and fails on any import the engine may not have: anything but
// the standard library, the engine's own packages and the allowlist.
// Test files are checked like any other, and so are files built only for
// another platform.
func TestImportRule(t *testing.T) {
	checked := 0
	err := filepath.WalkDir(".", func(dir string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		if d.Name() == "testdata" {
			return filepath.SkipDir
		}
		rel := filepath.ToSlash(dir)
		imports, internal, xtest := packageImports(t, dir)
		for _, imp := range imports {
			if why := forbidden(rel, imp); why != "" {
				t.Errorf("%s: forbidden import %q: %s", rel, imp, why)
			}
		}
		for _, imp := range internal {
			// A package's tests may import what the package may, and the
			// test clock besides.
			if why := forbidden(rel+"_internal", imp); why != "" && forbidden(rel, imp) != "" {
				t.Errorf("%s (its tests): forbidden import %q: %s", rel, imp, why)
			}
		}
		for _, imp := range xtest {
			if why := forbidden(rel+"_test", imp); why != "" {
				t.Errorf("%s_test: forbidden import %q: %s", rel, imp, why)
			}
		}
		checked++
		return nil
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	if checked == 0 {
		t.Fatal("no package checked")
	}
}

// TestImportRuleRefusesFilesystemAndOpenState pins the rule's edges: the
// filesystem's packages, the journal's test kit, open state, the node's
// content wiring, the metadata store's implementation, the health monitor
// and the syncer's implementation are refused, while the
// metadata packages the engine needs, the syncer's contract and the
// filesystem's errors are allowed.
func TestImportRuleRefusesFilesystemAndOpenState(t *testing.T) {
	for _, c := range []struct {
		path    string
		allowed bool
	}{
		{module + "pkg/vfs", false},
		{module + "pkg/vfs/vfstest", false},
		{module + "internal/vfs", false},
		{module + "pkg/journal/journaltest", false},
		{module + "pkg/journal/journaltest/kit", false},
		{module + "pkg/journal/journaltest/raw", false},
		{module + "internal/keyfile", false},
		{module + "pkg/transform/keys/provider", false},
		{module + "pkg/journal", true},
		{module + "pkg/engine/enginetest", true},
		{module + "pkg/metadata/entity", true},
		{module + "pkg/metadata/errors", true},
		{module + "pkg/metadata", false},
		{module + "pkg/openstate", false},
		{module + "internal/node/content", false},
		{module + "pkg/vfs/vfserr", true},
		{module + "pkg/syncer", true},
		{module + "pkg/syncer/pool", false},
		{module + "pkg/remote", true},
		{module + "pkg/remote/codec", false},
		{module + "pkg/transform/keys", true},
		{module + "pkg/transform/keystest", false},
		{module + "pkg/health", true},
		{module + "pkg/health/monitor", false},
		{module + "pkg/workqueue", true},
		{"context", true},
	} {
		if got := forbidden(".", c.path) == ""; got != c.allowed {
			t.Errorf("importing %s: allowed %v, want %v", c.path, got, c.allowed)
		}
	}
}

// forbidden returns why the package at rel, a slash-separated path relative
// to this directory, may not import path, or "" when it may.
func forbidden(rel, path string) string {
	if rel == "offload" && path == "os" {
		return "the offload pipeline persists nothing of its own"
	}
	first, _, _ := strings.Cut(path, "/")
	if !strings.Contains(first, ".") || within(path, module+"pkg/engine") {
		return ""
	}
	for _, pkg := range allowed[path] {
		if pkg == "*" || pkg == rel {
			return ""
		}
	}
	return "not on the engine's allowlist"
}

// within reports whether path is root or a package below it.
func within(path, root string) bool {
	return path == root || strings.HasPrefix(path, root+"/")
}

// packageImports returns every import of the package in dir: its files built
// for this platform and its files built only for another platform, which
// go/build would otherwise leave unlisted; apart, those of its test files in
// the package; and apart, those of its external test package.
func packageImports(t *testing.T, dir string) (imports, internal, xtest []string) {
	t.Helper()
	pkg, err := build.ImportDir(dir, 0)
	if err != nil {
		var noGo *build.NoGoError
		if !errors.As(err, &noGo) {
			t.Fatalf("build.ImportDir %s: %v", dir, err)
		}
	}
	imports = append([]string{}, pkg.Imports...)
	fset := token.NewFileSet()
	for _, name := range pkg.IgnoredGoFiles {
		f, err := parser.ParseFile(fset, filepath.Join(pkg.Dir, name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", filepath.Join(dir, name), err)
		}
		for _, spec := range f.Imports {
			p, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatalf("unquote %s in %s: %v", spec.Path.Value, name, err)
			}
			imports = append(imports, p)
		}
	}
	return imports, pkg.TestImports, pkg.XTestImports
}

// TestImportRuleKeepsOffloadOnContracts pins the offload pipeline's row: its
// production files take the carver's root and the journal's and the scheduler's
// contracts, and refuse the components' implementations and os, which its
// tests may import. The contracts every engine package may take, such as the
// syncer's, it takes here too; the transitive walk holds it to its own row.
func TestImportRuleKeepsOffloadOnContracts(t *testing.T) {
	for _, c := range []struct {
		path    string
		allowed bool
	}{
		{module + "pkg/carver", true},
		{module + "pkg/carver/carve", false},
		{module + "pkg/carver/assembler", false},
		{module + "pkg/transform/chain", false},
		{module + "pkg/remote/codec", false},
		{module + "pkg/syncer/pool", false},
		{module + "pkg/journal", true},
		{module + "pkg/workqueue", true},
		{module + "pkg/metadata", false},
		{module + "pkg/remote", true},
		{module + "pkg/transform", true},
		{module + "pkg/transform/keys", true},
		{module + "pkg/transform/keystest", false},
		{module + "pkg/remote/memory", false},
		{"os", false},
		{"context", true},
	} {
		if got := forbidden("offload", c.path) == ""; got != c.allowed {
			t.Errorf("offload importing %s: allowed %v, want %v", c.path, got, c.allowed)
		}
	}
	if why := forbidden("offload_test", "os"); why != "" {
		t.Errorf("offload's tests may not import os: %s", why)
	}
	if forbidden(".", module+"pkg/carver") == "" {
		t.Errorf("the engine's own files may import the carver's root, want only offload")
	}
}

// TestImportRuleKeepsTheCompositionInTests pins that the unit composition's
// store, clock and profiler are allowed in the engine's external test
// package and refused in the engine itself.
func TestImportRuleKeepsTheCompositionInTests(t *testing.T) {
	if why := forbidden(internalTests, module+"pkg/sim"); why != "" {
		t.Errorf("the engine's own tests may not import the test clock: %s", why)
	}
	for _, path := range []string{module + "pkg/metadata/kv/badgerkv", module + "pkg/metadata/metadatatest"} {
		if forbidden(internalTests, path) == "" {
			t.Errorf("the engine's own tests may import %s", path)
		}
	}
	for _, path := range []string{module + "pkg/sim", module + "pkg/metadata/kv/badgerkv", module + "pkg/metadata/metadatatest"} {
		if forbidden(".", path) == "" {
			t.Errorf("the engine may import %s", path)
		}
		if why := forbidden(unitTests, path); why != "" {
			t.Errorf("the unit composition may not import %s: %s", path, why)
		}
	}
}
