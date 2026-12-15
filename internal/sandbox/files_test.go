package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

func newTestWorkspace(t *testing.T) *Workspace {
	t.Helper()
	w, err := OpenWorkspace(t.TempDir())
	if err != nil {
		t.Fatalf("OpenWorkspace: %v", err)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Errorf("Workspace.Close: %v", err)
		}
	})
	return w
}

func TestOpenWorkspaceValidation(t *testing.T) {
	if _, err := OpenWorkspace(""); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("OpenWorkspace(\"\") err = %v, want ErrInvalidPath", err)
	}
	if _, err := OpenWorkspace("/"); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("OpenWorkspace(\"/\") err = %v, want ErrInvalidPath", err)
	}
	slashAlias := filepath.Join(t.TempDir(), "root-alias")
	if err := os.Symlink("/", slashAlias); err != nil {
		t.Fatalf("Symlink /: %v", err)
	}
	if _, err := OpenWorkspace(slashAlias); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("OpenWorkspace(symlink to /) err = %v, want ErrInvalidPath", err)
	}
	if _, err := OpenWorkspace(filepath.Join(t.TempDir(), "does-not-exist")); err == nil {
		t.Error("OpenWorkspace(non-existent) expected error, got nil")
	}

	dir := t.TempDir()
	w, err := OpenWorkspace(dir)
	if err != nil {
		t.Fatalf("OpenWorkspace(%q): %v", dir, err)
	}
	defer w.Close()

	for _, top := range []string{"chats", "shared"} {
		fi, err := os.Stat(filepath.Join(dir, top))
		if err != nil || !fi.IsDir() {
			t.Errorf("expected directory %s to be initialized, err=%v", top, err)
		}
	}
}

func TestEnsureChatDirsConcurrentAndIdempotent(t *testing.T) {
	w := newTestWorkspace(t)

	if err := w.EnsureChatDirs("../escape"); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("EnsureChatDirs(invalid) err = %v, want ErrInvalidPath", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- w.EnsureChatDirs("oc_chat1")
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent EnsureChatDirs error: %v", err)
		}
	}

	for _, sub := range []string{"inbox", "outbox", ".tmp"} {
		p := filepath.Join(w.RootDir(), "chats", "oc_chat1", sub)
		fi, err := os.Stat(p)
		if err != nil || !fi.IsDir() {
			t.Errorf("expected chat subdir %s to exist as dir, err=%v", p, err)
		}
	}
}

func TestResolvePath(t *testing.T) {
	w := newTestWorkspace(t)
	root := w.RootDir()

	validCases := []struct {
		name string
		raw  string
		want string
	}{
		{"relative_inbox", "inbox/report.csv", "chats/c1/inbox/report.csv"},
		{"relative_dot", ".", "chats/c1"},
		{"relative_cross_chat", "../c2/outbox/data.json", "chats/c2/outbox/data.json"},
		{"relative_shared", "../../shared/notes.md", "shared/notes.md"},
		{"relative_index", "../../INDEX.md", "INDEX.md"},
		{"relative_root", "../..", "."},
		{"abs_root", root, "."},
		{"abs_index", root + "/INDEX.md", "INDEX.md"},
		{"abs_nested", root + "//chats/c1/outbox/../inbox/a.txt", "chats/c1/inbox/a.txt"},
	}
	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := w.ResolvePath("c1", tc.raw)
			if err != nil {
				t.Fatalf("ResolvePath(%q) unexpected error: %v", tc.raw, err)
			}
			if got != tc.want {
				t.Errorf("ResolvePath(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}

	invalidCases := []struct {
		name   string
		chatID string
		raw    string
	}{
		{"empty_path", "c1", ""},
		{"nul_byte", "c1", "inbox/a\x00b.txt"},
		{"invalid_chat", "../bad", "inbox/a.txt"},
		{"relative_escape_one", "c1", "../../../etc/passwd"},
		{"relative_escape_dotdot", "c1", "../../.."},
		{"abs_etc", "c1", "/etc/passwd"},
		{"abs_sibling_prefix", "c1", root + "-other/secret.txt"},
		{"abs_escape", "c1", root + "/../etc/passwd"},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := w.ResolvePath(tc.chatID, tc.raw)
			if !errors.Is(err, ErrInvalidPath) {
				t.Errorf("ResolvePath(%q, %q) = (%q, %v), want ErrInvalidPath", tc.chatID, tc.raw, got, err)
			}
		})
	}
}

func TestWriteFileAtomicAndOpenFileForRead(t *testing.T) {
	w := newTestWorkspace(t)

	// Upload relative file including nested dir creation.
	payload := []byte("hello sandbox world")
	rel, n, err := w.WriteFileAtomic("c1", "inbox/nested/greeting.txt", bytes.NewReader(payload), 1024)
	if err != nil {
		t.Fatalf("WriteFileAtomic: %v", err)
	}
	if rel != "chats/c1/inbox/nested/greeting.txt" || n != int64(len(payload)) {
		t.Fatalf("WriteFileAtomic = (%q, %d), want (chats/c1/inbox/nested/greeting.txt, %d)", rel, n, len(payload))
	}

	// Read back via OpenFileForRead using exact size limit.
	h, err := w.OpenFileForRead("c1", "inbox/nested/greeting.txt", int64(len(payload)))
	if err != nil {
		t.Fatalf("OpenFileForRead(exact limit): %v", err)
	}
	defer h.Close()
	if h.Size != int64(len(payload)) || h.Path != rel || h.MaxBytes != int64(len(payload)) {
		t.Fatalf("OpenFileForRead = (size=%d, path=%q, max=%d), want (%d, %q, %d)",
			h.Size, h.Path, h.MaxBytes, len(payload), rel, len(payload))
	}
	var got bytes.Buffer
	if _, err := h.CopyTo(&got); err != nil {
		t.Fatalf("FileHandle.CopyTo: %v", err)
	}
	if !bytes.Equal(got.Bytes(), payload) {
		t.Errorf("read content = %q, want %q", got.Bytes(), payload)
	}

	// OpenFileForRead clamps maxBytes > protocol ceiling and enforces growth during streaming.
	hClamped, err := w.OpenFileForRead("c1", "inbox/nested/greeting.txt", protocol.MaxFileDownloadBytes+1024)
	if err != nil {
		t.Fatalf("OpenFileForRead(clamped): %v", err)
	}
	if hClamped.MaxBytes != protocol.MaxFileDownloadBytes {
		t.Errorf("hClamped.MaxBytes = %d, want %d", hClamped.MaxBytes, protocol.MaxFileDownloadBytes)
	}
	hClamped.Close()

	// Concurrent file growth after OpenFileForRead triggers ErrTooLarge on CopyTo.
	hGrow, err := w.OpenFileForRead("c1", "inbox/nested/greeting.txt", int64(len(payload)))
	if err != nil {
		t.Fatalf("OpenFileForRead(grow test): %v", err)
	}
	defer hGrow.Close()
	diskFile, err := os.OpenFile(filepath.Join(w.RootDir(), rel), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatalf("open for append: %v", err)
	}
	if _, err := diskFile.Write([]byte("!")); err != nil {
		diskFile.Close()
		t.Fatalf("append byte: %v", err)
	}
	diskFile.Close()
	if _, err := hGrow.CopyTo(io.Discard); !errors.Is(err, ErrTooLarge) {
		t.Errorf("FileHandle.CopyTo after concurrent growth err = %v, want ErrTooLarge", err)
	}

	// Negative limits are rejected consistently across WriteFileAtomic and OpenFileForRead.
	if _, _, err := w.WriteFileAtomic("c1", "inbox/neg.txt", strings.NewReader("a"), -1); !errors.Is(err, ErrTooLarge) {
		t.Errorf("WriteFileAtomic(limit=-1) err = %v, want ErrTooLarge", err)
	}
	if hNeg, err := w.OpenFileForRead("c1", "inbox/nested/greeting.txt", -1); !errors.Is(err, ErrTooLarge) {
		if hNeg != nil {
			hNeg.Close()
		}
		t.Errorf("OpenFileForRead(limit=-1) err = %v, want ErrTooLarge", err)
	}

	// OpenFileForRead rejects file exceeding maxBytes by 1 byte.
	if h2, err := w.OpenFileForRead("c1", "inbox/nested/greeting.txt", int64(len(payload))); !errors.Is(err, ErrTooLarge) {
		if h2 != nil {
			h2.Close()
		}
		t.Errorf("OpenFileForRead(grown file vs old len) err = %v, want ErrTooLarge", err)
	}

	// Upload 0-byte file and nil reader.
	if _, n, err := w.WriteFileAtomic("c1", "inbox/empty.bin", nil, 16); err != nil || n != 0 {
		t.Fatalf("WriteFileAtomic(nil) = (%d, %v), want (0, nil)", n, err)
	}

	// Upload via absolute workspace path (e.g. /workspace/INDEX.md).
	idxPath := w.RootDir() + "/INDEX.md"
	if rel, n, err := w.WriteFileAtomic("c1", idxPath, strings.NewReader("# Chats\n"), 1024); err != nil || rel != "INDEX.md" || n != 8 {
		t.Fatalf("WriteFileAtomic(INDEX.md) = (%q, %d, %v), want (INDEX.md, 8, nil)", rel, n, err)
	}

	// Not found returns ErrNotFound.
	if _, err := w.OpenFileForRead("c1", "inbox/missing.txt", 1024); !errors.Is(err, ErrNotFound) {
		t.Errorf("OpenFileForRead(missing) err = %v, want ErrNotFound", err)
	}
}

func TestWriteFileAtomicBoundariesAndRollback(t *testing.T) {
	w := newTestWorkspace(t)
	const limit = 64

	// Seed existing file to verify failed overwrites preserve original bytes.
	original := []byte("original-content")
	if _, _, err := w.WriteFileAtomic("c1", "inbox/target.bin", bytes.NewReader(original), limit); err != nil {
		t.Fatalf("seed WriteFileAtomic: %v", err)
	}

	// Exact limit + 1 fails with ErrTooLarge, leaves original untouched, and removes temp files.
	oversized := bytes.Repeat([]byte("X"), limit+1)
	if _, _, err := w.WriteFileAtomic("c1", "inbox/target.bin", bytes.NewReader(oversized), limit); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("WriteFileAtomic(limit+1) err = %v, want ErrTooLarge", err)
	}

	// Mid-stream reader error fails, leaves original untouched, and removes temp files.
	errBoom := errors.New("stream interrupted")
	brokenReader := io.MultiReader(bytes.NewReader([]byte("partial")), errReader{err: errBoom})
	if _, _, err := w.WriteFileAtomic("c1", "inbox/target.bin", brokenReader, limit); !errors.Is(err, errBoom) {
		t.Fatalf("WriteFileAtomic(brokenReader) err = %v, want %v", err, errBoom)
	}

	// Verify original content is completely intact.
	diskBytes, err := os.ReadFile(filepath.Join(w.RootDir(), "chats", "c1", "inbox", "target.bin"))
	if err != nil {
		t.Fatalf("ReadFile target: %v", err)
	}
	if !bytes.Equal(diskBytes, original) {
		t.Errorf("target modified after failed uploads: got %q, want %q", diskBytes, original)
	}

	// Verify no .tmp-upload-* files remain in inbox.
	entries, err := os.ReadDir(filepath.Join(w.RootDir(), "chats", "c1", "inbox"))
	if err != nil {
		t.Fatalf("ReadDir inbox: %v", err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".tmp-upload-") {
			t.Errorf("leaked temp upload file: %s", e.Name())
		}
	}

	// Exact limit succeeds and atomically replaces target.
	exact := bytes.Repeat([]byte("A"), limit)
	if _, n, err := w.WriteFileAtomic("c1", "inbox/target.bin", bytes.NewReader(exact), limit); err != nil || n != limit {
		t.Fatalf("WriteFileAtomic(exact limit) = (%d, %v), want (%d, nil)", n, err, limit)
	}

	// Trailing slash, workspace root, and existing directory targets are rejected.
	if _, _, err := w.WriteFileAtomic("c1", "inbox/dir/", strings.NewReader("x"), limit); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("WriteFileAtomic(trailing slash) err = %v, want ErrInvalidPath", err)
	}
	if _, _, err := w.WriteFileAtomic("c1", w.RootDir(), strings.NewReader("x"), limit); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("WriteFileAtomic(root) err = %v, want ErrInvalidPath", err)
	}
	if _, _, err := w.WriteFileAtomic("c1", "inbox", strings.NewReader("x"), limit); !errors.Is(err, ErrNotRegularFile) {
		t.Errorf("WriteFileAtomic(existing dir) err = %v, want ErrNotRegularFile", err)
	}
	// Parent path component is a regular file -> ErrInvalidPath (not 500).
	if _, _, err := w.WriteFileAtomic("c1", "inbox/target.bin/child.txt", strings.NewReader("x"), limit); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("WriteFileAtomic(parent is regular file) err = %v, want ErrInvalidPath", err)
	}
}

func TestSymlinkContainment(t *testing.T) {
	w := newTestWorkspace(t)
	if err := w.EnsureChatDirs("c1"); err != nil {
		t.Fatalf("EnsureChatDirs: %v", err)
	}

	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("top-secret"), 0o600); err != nil {
		t.Fatalf("write outside file: %v", err)
	}

	chatDir := filepath.Join(w.RootDir(), "chats", "c1")

	// 1. Absolute symlink to outside file -> OpenFileForRead rejected with ErrInvalidPath.
	absLink := filepath.Join(chatDir, "inbox", "abs_escape.txt")
	if err := os.Symlink(outsideFile, absLink); err != nil {
		t.Fatalf("Symlink abs: %v", err)
	}
	if _, err := w.OpenFileForRead("c1", "inbox/abs_escape.txt", 1024); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("OpenFileForRead(abs symlink escape) err = %v, want ErrInvalidPath", err)
	}

	// 2. Relative symlink escaping workspace -> rejected on read and OpenDirPinned.
	relTarget, err := filepath.Rel(filepath.Join(chatDir, "inbox"), outsideDir)
	if err != nil {
		t.Fatalf("filepath.Rel: %v", err)
	}
	relDirLink := filepath.Join(chatDir, "inbox", "rel_escape_dir")
	if err := os.Symlink(relTarget, relDirLink); err != nil {
		t.Fatalf("Symlink rel dir: %v", err)
	}
	if _, err := w.OpenFileForRead("c1", "inbox/rel_escape_dir/secret.txt", 1024); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("OpenFileForRead(rel symlink escape) err = %v, want ErrInvalidPath", err)
	}
	if _, _, err := w.WriteFileAtomic("c1", "inbox/rel_escape_dir/pwned.txt", strings.NewReader("nope"), 1024); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("WriteFileAtomic(through escaping dir symlink) err = %v, want ErrInvalidPath", err)
	}
	if _, err := os.Stat(filepath.Join(outsideDir, "pwned.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("outside file should not have been created, stat err=%v", err)
	}
	if df, err := w.OpenDirPinned("c1", "inbox/rel_escape_dir"); !errors.Is(err, ErrInvalidPath) {
		if df != nil {
			df.Close()
		}
		t.Errorf("OpenDirPinned(escaping symlink) err = %v, want ErrInvalidPath", err)
	}

	// 3. Symlink loop -> ErrInvalidPath.
	loopA := filepath.Join(chatDir, "inbox", "loop_a")
	loopB := filepath.Join(chatDir, "inbox", "loop_b")
	if err := os.Symlink("loop_b", loopA); err != nil {
		t.Fatalf("Symlink loopA: %v", err)
	}
	if err := os.Symlink("loop_a", loopB); err != nil {
		t.Fatalf("Symlink loopB: %v", err)
	}
	if _, err := w.OpenFileForRead("c1", "inbox/loop_a", 1024); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("OpenFileForRead(symlink loop) err = %v, want ErrInvalidPath", err)
	}

	// 4. Relative symlink staying INSIDE workspace -> allowed on read.
	if _, _, err := w.WriteFileAtomic("c1", "outbox/real.txt", strings.NewReader("inside-ok"), 1024); err != nil {
		t.Fatalf("WriteFileAtomic real.txt: %v", err)
	}
	insideLink := filepath.Join(chatDir, "inbox", "inside_link.txt")
	if err := os.Symlink("../outbox/real.txt", insideLink); err != nil {
		t.Fatalf("Symlink inside: %v", err)
	}
	h, err := w.OpenFileForRead("c1", "inbox/inside_link.txt", 1024)
	if err != nil {
		t.Fatalf("OpenFileForRead(inside symlink): %v", err)
	}
	var insideBuf bytes.Buffer
	if _, err := h.CopyTo(&insideBuf); err != nil {
		h.Close()
		t.Fatalf("CopyTo inside symlink: %v", err)
	}
	h.Close()
	if insideBuf.String() != "inside-ok" {
		t.Errorf("inside symlink content = %q, want %q", insideBuf.String(), "inside-ok")
	}

	// 4b. Symlinked parent directory + ".." in leaf symlink target must resolve
	// parent symlink BEFORE applying ".." (POSIX semantics).
	if _, _, err := w.WriteFileAtomic("c1", w.RootDir()+"/shared/target.txt", strings.NewReader("shared-target"), 1024); err != nil {
		t.Fatalf("WriteFileAtomic shared/target.txt: %v", err)
	}
	if _, _, err := w.WriteFileAtomic("c1", "target.txt", strings.NewReader("wrong-chat-decoy"), 1024); err != nil {
		t.Fatalf("WriteFileAtomic chats/c1/target.txt: %v", err)
	}
	sharedSub := filepath.Join(w.RootDir(), "shared", "sub")
	if err := os.MkdirAll(sharedSub, 0o755); err != nil {
		t.Fatalf("MkdirAll shared/sub: %v", err)
	}
	if err := os.Symlink("../target.txt", filepath.Join(sharedSub, "link")); err != nil {
		t.Fatalf("Symlink shared/sub/link: %v", err)
	}
	if err := os.Symlink("../../shared/sub", filepath.Join(chatDir, "alias")); err != nil {
		t.Fatalf("Symlink chats/c1/alias: %v", err)
	}
	hParentSym, err := w.OpenFileForRead("c1", "alias/link", 1024)
	if err != nil {
		t.Fatalf("OpenFileForRead(alias/link): %v", err)
	}
	var parentSymBuf bytes.Buffer
	if _, err := hParentSym.CopyTo(&parentSymBuf); err != nil {
		hParentSym.Close()
		t.Fatalf("CopyTo alias/link: %v", err)
	}
	hParentSym.Close()
	if parentSymBuf.String() != "shared-target" {
		t.Errorf("alias/link content = %q, want %q", parentSymBuf.String(), "shared-target")
	}

	// Escaping leaf symlink through a symlinked parent must still fail with ErrInvalidPath.
	if err := os.Symlink("../../../etc/passwd", filepath.Join(sharedSub, "escape_link")); err != nil {
		t.Fatalf("Symlink shared/sub/escape_link: %v", err)
	}
	if hEsc, err := w.OpenFileForRead("c1", "alias/escape_link", 1024); !errors.Is(err, ErrInvalidPath) {
		if hEsc != nil {
			hEsc.Close()
		}
		t.Errorf("OpenFileForRead(alias/escape_link) err = %v, want ErrInvalidPath", err)
	}

	// 5. WriteFileAtomic rejects existing leaf symlinks (both outside-pointing and inside)
	// without modifying the symlink or its target.
	if _, _, err := w.WriteFileAtomic("c1", "inbox/abs_escape.txt", strings.NewReader("nope"), 1024); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("WriteFileAtomic(leaf escaping symlink) err = %v, want ErrInvalidPath", err)
	}
	if _, _, err := w.WriteFileAtomic("c1", "inbox/inside_link.txt", strings.NewReader("nope"), 1024); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("WriteFileAtomic(leaf inside symlink) err = %v, want ErrInvalidPath", err)
	}
	outsideAfter, err := os.ReadFile(outsideFile)
	if err != nil {
		t.Fatalf("read outside file: %v", err)
	}
	if string(outsideAfter) != "top-secret" {
		t.Errorf("outside file was modified: %q", string(outsideAfter))
	}
	fi, err := os.Lstat(absLink)
	if err != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Errorf("expected abs_escape.txt symlink to remain untouched, fi=%v err=%v", fi, err)
	}
}

func TestNonRegularFilesRejectedWithoutBlocking(t *testing.T) {
	w := newTestWorkspace(t)
	if err := w.EnsureChatDirs("c1"); err != nil {
		t.Fatalf("EnsureChatDirs: %v", err)
	}
	outbox := filepath.Join(w.RootDir(), "chats", "c1", "outbox")

	// 1. Named pipe (FIFO): OpenFileForRead and WriteFileAtomic must reject immediately without blocking.
	fifoPath := filepath.Join(outbox, "trap.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}
	fifoDone := make(chan error, 1)
	go func() {
		h, err := w.OpenFileForRead("c1", "outbox/trap.fifo", 1024)
		if h != nil {
			h.Close()
		}
		fifoDone <- err
	}()
	select {
	case err := <-fifoDone:
		if !errors.Is(err, ErrNotRegularFile) {
			t.Errorf("OpenFileForRead(FIFO) err = %v, want ErrNotRegularFile", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OpenFileForRead(FIFO) blocked instead of failing immediately")
	}
	if _, _, err := w.WriteFileAtomic("c1", "outbox/trap.fifo", strings.NewReader("nope"), 1024); !errors.Is(err, ErrNotRegularFile) {
		t.Errorf("WriteFileAtomic(FIFO) err = %v, want ErrNotRegularFile", err)
	}

	// 1b. Relative symlink to FIFO: resolved via pinned O_PATH and rejected without blocking.
	fifoLink := filepath.Join(outbox, "link_to_fifo")
	if err := os.Symlink("trap.fifo", fifoLink); err != nil {
		t.Fatalf("Symlink fifo: %v", err)
	}
	fifoLinkDone := make(chan error, 1)
	go func() {
		h, err := w.OpenFileForRead("c1", "outbox/link_to_fifo", 1024)
		if h != nil {
			h.Close()
		}
		fifoLinkDone <- err
	}()
	select {
	case err := <-fifoLinkDone:
		if !errors.Is(err, ErrNotRegularFile) {
			t.Errorf("OpenFileForRead(symlink->FIFO) err = %v, want ErrNotRegularFile", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OpenFileForRead(symlink->FIFO) blocked instead of failing immediately")
	}

	// 2. Directory: rejected with ErrNotRegularFile.
	if h, err := w.OpenFileForRead("c1", "outbox", 1024); !errors.Is(err, ErrNotRegularFile) {
		if h != nil {
			h.Close()
		}
		t.Errorf("OpenFileForRead(dir) err = %v, want ErrNotRegularFile", err)
	}

	// 3. Unix domain socket: rejected with ErrNotRegularFile on both read and write.
	sockPath := filepath.Join(outbox, "s.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("net.Listen(unix): %v", err)
	}
	defer ln.Close()
	if h, err := w.OpenFileForRead("c1", "outbox/s.sock", 1024); !errors.Is(err, ErrNotRegularFile) {
		if h != nil {
			h.Close()
		}
		t.Errorf("OpenFileForRead(unix socket) err = %v, want ErrNotRegularFile", err)
	}
	if _, _, err := w.WriteFileAtomic("c1", "outbox/s.sock", strings.NewReader("nope"), 1024); !errors.Is(err, ErrNotRegularFile) {
		t.Errorf("WriteFileAtomic(unix socket) err = %v, want ErrNotRegularFile", err)
	}
}

func TestOpenDirPinnedAndRenameResilience(t *testing.T) {
	w := newTestWorkspace(t)

	// Default (empty) rawDir opens chats/c1.
	fDefault, err := w.OpenDirPinned("c1", "")
	if err != nil {
		t.Fatalf("OpenDirPinned default: %v", err)
	}
	fDefault.Close()

	// Root dir via absolute path works.
	fRoot, err := w.OpenDirPinned("c1", w.RootDir())
	if err != nil {
		t.Fatalf("OpenDirPinned root: %v", err)
	}
	fRoot.Close()

	// Missing directory -> ErrNotFound.
	if f, err := w.OpenDirPinned("c1", "no-such-dir"); !errors.Is(err, ErrNotFound) {
		if f != nil {
			f.Close()
		}
		t.Errorf("OpenDirPinned(missing) err = %v, want ErrNotFound", err)
	}

	// Regular file -> ErrInvalidPath.
	if _, _, err := w.WriteFileAtomic("c1", "inbox/file.txt", strings.NewReader("hi"), 1024); err != nil {
		t.Fatalf("WriteFileAtomic: %v", err)
	}
	if f, err := w.OpenDirPinned("c1", "inbox/file.txt"); !errors.Is(err, ErrInvalidPath) {
		if f != nil {
			f.Close()
		}
		t.Errorf("OpenDirPinned(regular file) err = %v, want ErrInvalidPath", err)
	}

	// Descriptor pinning survives concurrent rename + symlink swap at original path.
	workSub := filepath.Join(w.RootDir(), "chats", "c1", "work")
	if err := os.Mkdir(workSub, 0o755); err != nil {
		t.Fatalf("Mkdir work: %v", err)
	}
	pinned, err := w.OpenDirPinned("c1", "work")
	if err != nil {
		t.Fatalf("OpenDirPinned(work): %v", err)
	}
	defer pinned.Close()

	beforeInfo, err := pinned.Stat()
	if err != nil {
		t.Fatalf("pinned.Stat: %v", err)
	}

	// Swap work -> work_moved and plant symlink work -> outsideDir.
	movedSub := filepath.Join(w.RootDir(), "chats", "c1", "work_moved")
	if err := os.Rename(workSub, movedSub); err != nil {
		t.Fatalf("Rename work: %v", err)
	}
	outsideDir := t.TempDir()
	if err := os.Symlink(outsideDir, workSub); err != nil {
		t.Fatalf("Symlink work->outside: %v", err)
	}

	// /proc/self/fd/<fd> still references the original pinned directory inode, not outsideDir.
	procFDPath := fmt.Sprintf("/proc/self/fd/%d", pinned.Fd())
	fdInfo, err := os.Stat(procFDPath)
	if err != nil {
		t.Fatalf("os.Stat(%s): %v", procFDPath, err)
	}
	if !os.SameFile(beforeInfo, fdInfo) {
		t.Errorf("pinned fd no longer refers to original directory after rename/symlink swap")
	}

	// Spawn an actual child process pinned to /proc/self/fd/<fd> and confirm it runs in movedSub, not outsideDir.
	cmd := exec.Command("/bin/sh", "-c", "pwd -P")
	cmd.Dir = procFDPath
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("child pwd -P: %v", err)
	}
	childCwd := strings.TrimSpace(string(out))
	childInfo, err := os.Stat(childCwd)
	if err != nil {
		t.Fatalf("stat child cwd %q: %v", childCwd, err)
	}
	if !os.SameFile(beforeInfo, childInfo) {
		t.Errorf("child process cwd %q does not match pinned original dir %q", childCwd, movedSub)
	}
}

func TestCreateSpoolFile(t *testing.T) {
	w := newTestWorkspace(t)

	if _, _, err := w.CreateSpoolFile("c1", "../bad"); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("CreateSpoolFile(bad callID) err = %v, want ErrInvalidPath", err)
	}
	if _, _, err := w.CreateSpoolFile("../bad", "call1"); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("CreateSpoolFile(bad chatID) err = %v, want ErrInvalidPath", err)
	}

	if err := w.EnsureChatDirs("c1"); err != nil {
		t.Fatalf("EnsureChatDirs: %v", err)
	}
	tmpDir := filepath.Join(w.RootDir(), "chats", "c1", ".tmp")

	// Fresh spool creation succeeds and writes output.
	f, chatRel, err := w.CreateSpoolFile("c1", "call_ok")
	if err != nil {
		t.Fatalf("CreateSpoolFile: %v", err)
	}
	if chatRel != ".tmp/tool_call_ok.txt" {
		t.Errorf("chatRel = %q, want .tmp/tool_call_ok.txt", chatRel)
	}
	if _, err := f.WriteString("spooled output"); err != nil {
		t.Fatalf("write spool: %v", err)
	}
	f.Close()

	// Duplicate callID with an existing regular spool file fails without unlinking the original.
	if fDup, _, err := w.CreateSpoolFile("c1", "call_ok"); !errors.Is(err, ErrInvalidPath) {
		if fDup != nil {
			fDup.Close()
		}
		t.Errorf("CreateSpoolFile(duplicate callID) err = %v, want ErrInvalidPath", err)
	}
	spoolBytes, err := os.ReadFile(filepath.Join(tmpDir, "tool_call_ok.txt"))
	if err != nil || string(spoolBytes) != "spooled output" {
		t.Errorf("existing spool file modified/removed: %q (err=%v)", string(spoolBytes), err)
	}

	// Planted FIFO fails immediately with ErrNotRegularFile without blocking or unlinking.
	spoolFIFO := filepath.Join(tmpDir, "tool_call_fifo.txt")
	if err := syscall.Mkfifo(spoolFIFO, 0o600); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}
	fifoDone := make(chan error, 1)
	go func() {
		ff, _, err := w.CreateSpoolFile("c1", "call_fifo")
		if ff != nil {
			ff.Close()
		}
		fifoDone <- err
	}()
	select {
	case err := <-fifoDone:
		if !errors.Is(err, ErrNotRegularFile) {
			t.Errorf("CreateSpoolFile(planted FIFO) err = %v, want ErrNotRegularFile", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CreateSpoolFile(planted FIFO) blocked instead of failing immediately")
	}

	// Existing directory at spool path fails with ErrNotRegularFile and is NOT removed.
	dirAtSpool := filepath.Join(tmpDir, "tool_call_dir.txt")
	if err := os.Mkdir(dirAtSpool, 0o755); err != nil {
		t.Fatalf("Mkdir spool dir: %v", err)
	}
	if fDir, _, err := w.CreateSpoolFile("c1", "call_dir"); !errors.Is(err, ErrNotRegularFile) {
		if fDir != nil {
			fDir.Close()
		}
		t.Errorf("CreateSpoolFile(existing dir) err = %v, want ErrNotRegularFile", err)
	}
	if fi, err := os.Stat(dirAtSpool); err != nil || !fi.IsDir() {
		t.Errorf("expected directory %s to remain intact, err=%v", dirAtSpool, err)
	}

	// Planted escaping symlink fails with ErrInvalidPath without touching outside target.
	outsideFile := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outsideFile, []byte("untouched"), 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(tmpDir, "tool_call_sym.txt")); err != nil {
		t.Fatalf("Symlink spool: %v", err)
	}
	if fSym, _, err := w.CreateSpoolFile("c1", "call_sym"); !errors.Is(err, ErrInvalidPath) {
		if fSym != nil {
			fSym.Close()
		}
		t.Errorf("CreateSpoolFile(planted symlink) err = %v, want ErrInvalidPath", err)
	}
	outsideData, err := os.ReadFile(outsideFile)
	if err != nil || string(outsideData) != "untouched" {
		t.Errorf("outside file changed: %q (err=%v)", string(outsideData), err)
	}

	// Concurrent CreateSpoolFile across two Workspace instances: exactly one wins and its output is preserved.
	w2, err := OpenWorkspace(w.RootDir())
	if err != nil {
		t.Fatalf("OpenWorkspace(second instance): %v", err)
	}
	defer w2.Close()

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		winners int
	)
	for i := range 16 {
		wg.Add(1)
		ws := w
		if i%2 == 1 {
			ws = w2
		}
		go func(idx int, target *Workspace) {
			defer wg.Done()
			sf, _, err := target.CreateSpoolFile("c1", "call_race")
			if err == nil {
				_, _ = fmt.Fprintf(sf, "winner-%d", idx)
				_ = sf.Close()
				mu.Lock()
				winners++
				mu.Unlock()
			}
		}(i, ws)
	}
	wg.Wait()
	if winners != 1 {
		t.Errorf("concurrent CreateSpoolFile winners = %d, want exactly 1", winners)
	}
	raceData, err := os.ReadFile(filepath.Join(tmpDir, "tool_call_race.txt"))
	if err != nil || !strings.HasPrefix(string(raceData), "winner-") {
		t.Errorf("concurrent spool output missing or corrupted: %q (err=%v)", string(raceData), err)
	}
}

func TestCopyBounded(t *testing.T) {
	if _, err := CopyBounded(io.Discard, strings.NewReader(""), -1); !errors.Is(err, ErrTooLarge) {
		t.Errorf("CopyBounded(limit=-1) err = %v, want ErrTooLarge", err)
	}

	// Zero limit: empty passes, 1 byte fails without writing to dst.
	var dst bytes.Buffer
	if n, err := CopyBounded(&dst, strings.NewReader(""), 0); err != nil || n != 0 {
		t.Errorf("CopyBounded(0, empty) = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := CopyBounded(&dst, strings.NewReader("a"), 0); !errors.Is(err, ErrTooLarge) || n != 0 || dst.Len() != 0 {
		t.Errorf("CopyBounded(0, 1B) = (%d, %v, dst=%d), want (0, ErrTooLarge, 0)", n, err, dst.Len())
	}

	// Exact limit passes; limit + 1 fails and writes at most limit bytes to dst.
	dst.Reset()
	if n, err := CopyBounded(&dst, strings.NewReader("12345"), 5); err != nil || n != 5 || dst.String() != "12345" {
		t.Errorf("CopyBounded(5, 5B) = (%d, %v, %q)", n, err, dst.String())
	}

	dst.Reset()
	if n, err := CopyBounded(&dst, strings.NewReader("123456"), 5); !errors.Is(err, ErrTooLarge) || n != 5 || dst.Len() != 5 {
		t.Errorf("CopyBounded(5, 6B) = (%d, %v, dstLen=%d), want (5, ErrTooLarge, 5)", n, err, dst.Len())
	}

	// Reader returning (0, nil) before producing the (limit+1)-th byte still triggers ErrTooLarge.
	dst.Reset()
	zeroThenExtra := &zeroReadBeforeExtra{prefix: []byte("12345"), extra: []byte("6")}
	if n, err := CopyBounded(&dst, zeroThenExtra, 5); !errors.Is(err, ErrTooLarge) || n != 5 {
		t.Errorf("CopyBounded(zero-read before extra) = (%d, %v), want (5, ErrTooLarge)", n, err)
	}
}

func TestDiskFreeMB(t *testing.T) {
	w := newTestWorkspace(t)
	freeMB, err := w.DiskFreeMB()
	if err != nil {
		t.Fatalf("DiskFreeMB: %v", err)
	}
	if freeMB <= 0 {
		t.Errorf("DiskFreeMB = %d, want > 0 on test filesystem", freeMB)
	}

	// Verify exact division and saturation on extreme values that would overflow uint64.
	if got := blocksToFreeMB(0, 4096); got != 0 {
		t.Errorf("blocksToFreeMB(0, 4096) = %d, want 0", got)
	}
	if got := blocksToFreeMB(1024, 0); got != 0 {
		t.Errorf("blocksToFreeMB(1024, 0) = %d, want 0", got)
	}
	if got := blocksToFreeMB(256, 4096); got != 1 {
		t.Errorf("blocksToFreeMB(256, 4096) = %d, want 1", got)
	}
	if got := blocksToFreeMB(1<<63, 2<<20); got != math.MaxInt64 {
		t.Errorf("blocksToFreeMB(1<<63, 2<<20) = %d, want MaxInt64", got)
	}
	if got := blocksToFreeMB(math.MaxUint64, 4096); got != int64(math.MaxUint64/256) {
		t.Errorf("blocksToFreeMB(MaxUint64, 4096) = %d, want %d", got, int64(math.MaxUint64/256))
	}
	if got := blocksToFreeMB(math.MaxUint64, 1<<20); got != math.MaxInt64 {
		t.Errorf("blocksToFreeMB(MaxUint64, 1<<20) = %d, want MaxInt64", got)
	}
}

func TestIsPathEscapeErrorIgnoresFilename(t *testing.T) {
	spoofed := &os.PathError{
		Op:   "openat",
		Path: "path escapes from parent",
		Err:  syscall.EIO,
	}
	mapped := mapRootError(spoofed)
	if errors.Is(mapped, ErrInvalidPath) {
		t.Errorf("mapRootError misclassified EIO on spoofed filename as ErrInvalidPath: %v", mapped)
	}
	if !errors.Is(mapped, syscall.EIO) {
		t.Errorf("mapRootError lost underlying EIO: %v", mapped)
	}
}

func namedStage(t *testing.T, root *os.Root) *stagedFile {
	t.Helper()
	dir, err := root.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	tmp, err := openNamedStagedFile(root, dir)
	if err != nil {
		t.Fatal(err)
	}
	return tmp
}

func TestCanceledUploadBeforePublication(t *testing.T) {
	for _, named := range []bool{false, true} {
		for _, existing := range []bool{false, true} {
			t.Run(fmt.Sprintf("named=%t/existing=%t", named, existing), func(t *testing.T) {
				ws := newTestWorkspace(t)
				if existing {
					if err := ws.root.WriteFile("doc", []byte("original"), filePerm); err != nil {
						t.Fatal(err)
					}
				}
				var tmp *stagedFile
				if named {
					tmp = namedStage(t, ws.root)
				} else {
					var err error
					tmp, err = openStagedFile(ws.root)
					if err != nil {
						t.Fatal(err)
					}
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				src := readerFunc(func(buf []byte) (int, error) {
					cancel()
					return copy(buf, "replacement"), io.EOF
				})
				if _, err := tmp.upload(ctx, "doc", src, 1024); !errors.Is(err, context.Canceled) {
					t.Fatalf("upload error = %v, want cancellation", err)
				}
				data, err := ws.root.ReadFile("doc")
				if existing && (err != nil || string(data) != "original") || !existing && !errors.Is(err, os.ErrNotExist) {
					t.Errorf("unexpected destination: data=%q err=%v", data, err)
				}
				if matches, err := filepath.Glob(filepath.Join(ws.RootDir(), ".tmp-upload-*")); err != nil || len(matches) != 0 {
					t.Errorf("remaining staging paths = %v, err = %v", matches, err)
				}
			})
		}
	}
}

func TestCommitNamedUploadDetectsStagingReplacement(t *testing.T) {
	for _, readErr := range []error{io.EOF, io.ErrUnexpectedEOF} {
		t.Run(readErr.Error(), func(t *testing.T) {
			ws := newTestWorkspace(t)
			if err := ws.root.WriteFile("doc.txt", []byte("original"), filePerm); err != nil {
				t.Fatal(err)
			}
			var staged string
			swapReader := readerFunc(func(buf []byte) (int, error) {
				matches, err := filepath.Glob(filepath.Join(ws.RootDir(), ".tmp-upload-*"))
				if err != nil || len(matches) != 1 {
					t.Fatalf("staging paths = %v, err = %v", matches, err)
				}
				staged = matches[0]
				if err := os.Remove(staged); err != nil {
					t.Fatal(err)
				}
				if err := syscall.Mkfifo(staged, 0o600); err != nil {
					t.Fatal(err)
				}
				return copy(buf, "payload"), readErr
			})

			_, err := namedStage(t, ws.root).upload(t.Context(), "doc.txt", swapReader, 1024)
			if err == nil || (readErr != io.EOF && !errors.Is(err, readErr)) {
				t.Fatalf("upload after staging replacement: %v", err)
			}
			if info, err := os.Lstat(staged); err != nil || info.Mode()&os.ModeNamedPipe == 0 {
				t.Fatalf("replacement removed or changed: info=%v err=%v", info, err)
			}
			if info, err := ws.root.Lstat("doc.txt"); err != nil || !info.Mode().IsRegular() {
				t.Fatalf("destination changed: info=%v err=%v", info, err)
			}
			if data, err := ws.root.ReadFile("doc.txt"); err != nil || string(data) != "original" {
				t.Fatalf("doc.txt = %q, err = %v; want original", data, err)
			}
		})
	}
}

func TestSeedFileIfMissing(t *testing.T) {
	w := newTestWorkspace(t)

	// Invalid names are rejected.
	for _, bad := range []string{"", ".", "..", "a/b", "bad\x00name"} {
		if _, err := w.SeedFileIfMissing(bad, strings.NewReader("x"), 64); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("SeedFileIfMissing(%q) err = %v, want ErrInvalidPath", bad, err)
		}
	}

	// Negative limit and overflow rejected without leaving file behind.
	if _, err := w.SeedFileIfMissing("AGENTS.md", strings.NewReader("hello"), -1); !errors.Is(err, ErrTooLarge) {
		t.Errorf("SeedFileIfMissing(limit=-1) err = %v, want ErrTooLarge", err)
	}
	if _, err := w.SeedFileIfMissing("AGENTS.md", strings.NewReader("123456"), 5); !errors.Is(err, ErrTooLarge) {
		t.Errorf("SeedFileIfMissing(overflow) err = %v, want ErrTooLarge", err)
	}
	if _, err := os.Lstat(filepath.Join(w.RootDir(), "AGENTS.md")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("expected AGENTS.md absent after overflow, err=%v", err)
	}

	// First seed creates the file.
	created, err := w.SeedFileIfMissing("AGENTS.md", strings.NewReader("# Sandbox Agents\n"), 1024)
	if err != nil || !created {
		t.Fatalf("SeedFileIfMissing first = (%v, %v), want (true, nil)", created, err)
	}
	got, err := os.ReadFile(filepath.Join(w.RootDir(), "AGENTS.md"))
	if err != nil || string(got) != "# Sandbox Agents\n" {
		t.Fatalf("AGENTS.md = %q (err=%v)", string(got), err)
	}

	// Second seed does NOT overwrite existing file.
	created, err = w.SeedFileIfMissing("AGENTS.md", strings.NewReader("overwrite"), 1024)
	if err != nil || created {
		t.Fatalf("SeedFileIfMissing second = (%v, %v), want (false, nil)", created, err)
	}
	got, err = os.ReadFile(filepath.Join(w.RootDir(), "AGENTS.md"))
	if err != nil || string(got) != "# Sandbox Agents\n" {
		t.Fatalf("AGENTS.md overwritten: %q (err=%v)", string(got), err)
	}

	// Planted symlink at destination is never followed or replaced.
	outside := filepath.Join(t.TempDir(), "outside.md")
	if err := os.WriteFile(outside, []byte("untouched"), 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(w.RootDir(), "SYM.md")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	created, err = w.SeedFileIfMissing("SYM.md", strings.NewReader("new"), 1024)
	if err != nil || created {
		t.Fatalf("SeedFileIfMissing(symlink) = (%v, %v), want (false, nil)", created, err)
	}
	outData, err := os.ReadFile(outside)
	if err != nil || string(outData) != "untouched" {
		t.Errorf("outside symlink target modified: %q (err=%v)", string(outData), err)
	}
}

func TestSeedNamedFallbackLinksPinnedInode(t *testing.T) {
	w := newTestWorkspace(t)

	// Normal fallback seed creates the file and cleans up staging entry.
	created, err := namedStage(t, w.root).seed("AGENTS.md", strings.NewReader("# Fallback\n"), 1024)
	if err != nil || !created {
		t.Fatalf("first seed = (%v, %v), want (true, nil)", created, err)
	}
	got, err := os.ReadFile(filepath.Join(w.RootDir(), "AGENTS.md"))
	if err != nil || string(got) != "# Fallback\n" {
		t.Fatalf("AGENTS.md = %q (err=%v)", string(got), err)
	}

	// Second seed returns (false, nil) without overwriting.
	created, err = namedStage(t, w.root).seed("AGENTS.md", strings.NewReader("overwrite"), 1024)
	if err != nil || created {
		t.Fatalf("second seed = (%v, %v), want (false, nil)", created, err)
	}

	// Concurrent replacement of the staging entry mid-stream must NOT publish
	// the replacement file under the target name.
	swapped := false
	swapReader := readerFunc(func(p []byte) (int, error) {
		if !swapped {
			swapped = true
			entries, err := os.ReadDir(w.RootDir())
			if err != nil {
				return 0, err
			}
			for _, e := range entries {
				if strings.HasPrefix(e.Name(), ".tmp-upload-") {
					staged := filepath.Join(w.RootDir(), e.Name())
					if err := os.Remove(staged); err != nil {
						return 0, err
					}
					if err := os.WriteFile(staged, []byte("attacker-content"), 0o644); err != nil {
						return 0, err
					}
				}
			}
			n := copy(p, []byte("template-content"))
			return n, io.EOF
		}
		return 0, io.EOF
	})

	created, err = namedStage(t, w.root).seed("REPLACED.md", swapReader, 1024)
	if err == nil || created {
		t.Fatalf("seed(replaced staging) = (%v, %v), want (false, error)", created, err)
	}
	if _, statErr := os.Lstat(filepath.Join(w.RootDir(), "REPLACED.md")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("REPLACED.md should not exist after staging replacement, err=%v", statErr)
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

type errReader struct {
	err error
}

func (e errReader) Read([]byte) (int, error) {
	return 0, e.err
}

type zeroReadBeforeExtra struct {
	prefix    []byte
	extra     []byte
	sentZero  bool
	sentExtra bool
}

func (z *zeroReadBeforeExtra) Read(p []byte) (int, error) {
	if len(z.prefix) > 0 {
		n := copy(p, z.prefix)
		z.prefix = z.prefix[n:]
		return n, nil
	}
	if !z.sentZero {
		z.sentZero = true
		return 0, nil
	}
	if !z.sentExtra {
		z.sentExtra = true
		n := copy(p, z.extra)
		return n, io.EOF
	}
	return 0, io.EOF
}
