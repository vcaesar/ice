package cmd

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	segment "github.com/vcaesar/bluge_segment_api"

	"github.com/vcaesar/ice"
)

type testLoc struct{ pos, start, end int }

func (l testLoc) Field() string { return "" }
func (l testLoc) Pos() int      { return l.pos }
func (l testLoc) Start() int    { return l.start }
func (l testLoc) End() int      { return l.end }
func (l testLoc) Size() int     { return 0 }

type testTerm struct {
	term string
	locs []testLoc
}

func (t testTerm) Term() []byte   { return []byte(t.term) }
func (t testTerm) Frequency() int { return len(t.locs) }
func (t testTerm) EachLocation(vl segment.VisitLocation) {
	for _, l := range t.locs {
		vl(l)
	}
}

type testField struct {
	name  string
	value string
	terms []testTerm
}

func (f testField) Name() string         { return f.name }
func (f testField) Length() int          { return len(f.terms) }
func (f testField) Value() []byte        { return []byte(f.value) }
func (f testField) Index() bool          { return true }
func (f testField) Store() bool          { return true }
func (f testField) IndexDocValues() bool { return true }
func (f testField) EachTerm(vt segment.VisitTerm) {
	for _, t := range f.terms {
		vt(t)
	}
}

type testDoc []testField

func (d testDoc) Analyze()         {}
func (d testDoc) Timestamp() int64 { return 42 }
func (d testDoc) EachField(vf segment.VisitField) {
	for _, f := range d {
		vf(f)
	}
}

func writeTestSegment(t *testing.T) string {
	t.Helper()
	docs := []segment.Document{
		testDoc{
			{name: "_id", value: "a", terms: []testTerm{{term: "a", locs: []testLoc{{1, 0, 1}}}}},
			{name: "desc", value: "hello \x01", terms: []testTerm{
				{term: "hello", locs: []testLoc{{1, 0, 5}}},
				{term: "\x01", locs: []testLoc{{2, 6, 7}}},
			}},
		},
		testDoc{
			{name: "_id", value: "b", terms: []testTerm{{term: "b", locs: []testLoc{{1, 0, 1}}}}},
			{name: "desc", value: "hello", terms: []testTerm{{term: "hello", locs: []testLoc{{1, 0, 5}}}}},
		},
	}
	sb, _, err := ice.New(docs, func(_ string, n int) float32 { return float32(n) })
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if _, err = sb.(*ice.Segment).WriteTo(&buf, nil); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "seg.ice")
	if err = os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// run executes the root command with args and returns captured stdout.
func run(t *testing.T, args ...string) (string, error) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	RootCmd.SetArgs(args)
	RootCmd.SetOut(io.Discard)
	RootCmd.SetErr(io.Discard)
	runErr := execute()
	os.Stdout = stdout
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(out), runErr
}

func TestCommands(t *testing.T) {
	path := writeTestSegment(t)

	for _, tc := range []struct {
		name string
		args []string
		want []string
	}{
		{"fields", []string{"fields", path}, []string{"_id 2", "desc 2"}},
		{"footer", []string{"footer", path},
			[]string{"Num Docs: 2", "Min Timestamp of Docs: 42", "Max Timestamp of Docs: 42", "CRC:", "Chunk Mode:"}},
		{"dict", []string{"dict", path, "desc"}, []string{"hello 2", "0x01 1"}},
		{"explore dict", []string{"explore", path, "_id"}, []string{"a 1", "b 1"}},
		{"explore postings", []string{"explore", path, "desc", "hello"}, []string{"0 1 ", "1 1 "}},
		{"explore posting", []string{"explore", path, "desc", "hello", "1"},
			[]string{"number: 1", "freq: 1", "location 0: pos: 1 start: 0 end: 5"}},
		{"stored", []string{"stored", path, "0"}, []string{"_id 0x61 (a)", "desc 0x68656c6c6f2001 \n"}},
		{"docvalues", []string{"docvalues", path, "1", "_id", "desc"}, []string{"_id 0x62 (b)", "desc 0x68656c6c6f (hello)"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := run(t, tc.args...)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			for _, w := range tc.want {
				if !strings.Contains(out, w) {
					t.Errorf("output %q missing %q", out, w)
				}
			}
		})
	}
}

func TestCommandErrors(t *testing.T) {
	path := writeTestSegment(t)
	bad := filepath.Join(t.TempDir(), "bad.ice")
	if err := os.WriteFile(bad, []byte("not a segment"), 0o600); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(t.TempDir(), "empty.ice")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"no path", []string{"fields"}, "must specify path"},
		{"missing file", []string{"fields", filepath.Join(t.TempDir(), "nope")}, "error opening file"},
		{"empty file", []string{"fields", empty}, "error opening file"},
		{"corrupt file", []string{"fields", bad}, "error loading segment"},
		{"dict no field", []string{"dict", path}, "must specify field"},
		{"explore no field", []string{"explore", path}, "must specify field"},
		{"explore bad docnum", []string{"explore", path, "desc", "hello", "x"}, "unable to parse doc number"},
		{"explore docnum missing", []string{"explore", path, "desc", "hello", "7"}, "not found in postings list"},
		{"explore too many", []string{"explore", path, "desc", "hello", "1", "2"}, "unsupported number of arguments"},
		{"stored no docnum", []string{"stored", path}, "must specify doc number"},
		{"stored bad docnum", []string{"stored", path, "x"}, "unable to parse doc number"},
		{"docvalues no docnum", []string{"docvalues", path}, "must specify doc number"},
		{"docvalues bad docnum", []string{"docvalues", path, "x"}, "unable to parse doc number"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := run(t, tc.args...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want containing %q", err, tc.want)
			}
		})
	}
}

// TestExecuteClosesSegment checks that the segment file is released whether
// the command succeeds or fails, and that a close error is reported.
func TestExecuteClosesSegment(t *testing.T) {
	path := writeTestSegment(t)
	errClose := errors.New("close failed")
	closed := 0
	preRun := RootCmd.PersistentPreRunE
	t.Cleanup(func() { RootCmd.PersistentPreRunE = preRun })
	RootCmd.PersistentPreRunE = func(c *cobra.Command, args []string) error {
		if err := preRun(c, args); err != nil {
			return err
		}
		closeF := closeSeg
		closeSeg = func() error {
			closed++
			if err := closeF(); err != nil {
				t.Errorf("closing segment: %v", err)
			}
			return errClose
		}
		return nil
	}

	if _, err := run(t, "fields", path); !errors.Is(err, errClose) {
		t.Fatalf("error = %v, want %v", err, errClose)
	}
	if closed != 1 || seg != nil {
		t.Fatalf("after success: closed %d times, seg %v", closed, seg)
	}
	if _, err := run(t, "dict", path); !errors.Is(err, errClose) || !strings.Contains(err.Error(), "must specify field") {
		t.Fatalf("error = %v, want both the command and close errors", err)
	}
	if closed != 2 || seg != nil {
		t.Fatalf("after failure: closed %d times, seg %v", closed, seg)
	}
	// nothing opened: the previous closer must not run again
	if _, err := run(t, "fields"); err == nil {
		t.Fatal("expected an error without a path")
	}
	if closed != 2 {
		t.Fatalf("closed %d times, want 2", closed)
	}
}

func TestExecute(t *testing.T) {
	path := writeTestSegment(t)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	RootCmd.SetArgs([]string{"footer", path})
	Execute()
	os.Stdout = stdout
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "Num Docs: 2") {
		t.Fatalf("unexpected footer output: %q", out)
	}
}

// TestExecuteExit runs Execute in a child process, as it exits on error.
func TestExecuteExit(t *testing.T) {
	if os.Getenv("ICE_CMD_EXIT") == "1" {
		RootCmd.SetArgs([]string{"fields"})
		Execute()
		return
	}
	c := exec.Command(os.Args[0], "-test.run=^TestExecuteExit$") // #nosec G204 G702 -- reruns this test binary.
	c.Env = append(os.Environ(), "ICE_CMD_EXIT=1")
	out, err := c.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.Success() {
		t.Fatalf("expected non-zero exit, got %v", err)
	}
	if !strings.Contains(string(out), "must specify path") {
		t.Fatalf("output %q missing error message", out)
	}
}

func TestPrintValue(t *testing.T) {
	if got := printValue([]byte("abc")); got != "abc" {
		t.Errorf("printValue(abc) = %q", got)
	}
	if got := printValue([]byte{0x00, 'a'}); got != "" {
		t.Errorf("printValue(non-printable) = %q, want empty", got)
	}
}
