// Package sandbox implements Container B's workspace containment, process
// execution, and HTTP RPC server using only the Go standard library.
package sandbox

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"unsafe"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

const (
	// DefaultWorkspaceDir is the canonical workspace mountpoint in Container B.
	DefaultWorkspaceDir = "/workspace"

	dirPerm  os.FileMode = 0o755
	filePerm os.FileMode = 0o644

	// Match os.Root's link traversal budget when resolving final O_PATH links.
	maxSymlinkHops = 8
	// Linux flags not exported by syscall.
	oPath           = 0x200000
	oTmpfile        = 0x400000 | syscall.O_DIRECTORY
	atSymlinkFollow = 0x400
)

var (
	// ErrInvalidPath indicates a malformed path, invalid ID, path escape, or symlink escape.
	ErrInvalidPath = errors.New("invalid path")
	// ErrNotFound indicates the target file or directory does not exist.
	ErrNotFound = errors.New("not found")
	// ErrNotRegularFile indicates the target is a directory, FIFO, socket, device, or other non-regular file.
	ErrNotRegularFile = errors.New("not a regular file")
)

// Workspace provides symlink-safe, kernel-confined access to Container B's
// /workspace directory tree backed by os.Root.
type Workspace struct {
	rootDir string
	root    *os.Root
}

// OpenWorkspace opens dir as an os.Root-confined workspace and ensures the
// top-level chats/ and shared/ directories exist.
func OpenWorkspace(dir string) (*Workspace, error) {
	if dir == "" {
		return nil, fmt.Errorf("%w: workspace directory is empty", ErrInvalidPath)
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("resolve workspace dir: %w", err)
	}
	slash, err := os.Stat("/")
	if err != nil {
		return nil, fmt.Errorf("stat filesystem root: %w", err)
	}

	root, err := os.OpenRoot(absDir)
	if err != nil {
		return nil, fmt.Errorf("open workspace root: %w", err)
	}

	rootInfo, err := root.Stat(".")
	if err != nil {
		_ = root.Close()
		return nil, fmt.Errorf("stat workspace root: %w", mapRootError(err))
	}
	if os.SameFile(rootInfo, slash) {
		_ = root.Close()
		return nil, fmt.Errorf("%w: workspace root cannot be /", ErrInvalidPath)
	}

	for _, top := range []string{"chats", "shared"} {
		if err := root.MkdirAll(top, dirPerm); err != nil {
			_ = root.Close()
			return nil, fmt.Errorf("init workspace dir %q: %w", top, mapRootError(err))
		}
	}

	return &Workspace{
		rootDir: filepath.ToSlash(absDir),
		root:    root,
	}, nil
}

// RootDir returns the cleaned absolute path of the workspace root.
func (w *Workspace) RootDir() string {
	return w.rootDir
}

// Close closes the underlying os.Root handle.
func (w *Workspace) Close() error {
	if w == nil || w.root == nil {
		return nil
	}
	return w.root.Close()
}

// EnsureChatDirs idempotently creates chats/<chatID>/{inbox,outbox,.tmp} inside
// the workspace root.
func (w *Workspace) EnsureChatDirs(chatID string) error {
	if err := protocol.ValidateChatID(chatID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	return w.makeChatDirs(chatID)
}

func (w *Workspace) makeChatDirs(chatID string) error {
	base := path.Join("chats", chatID)
	for _, sub := range []string{"inbox", "outbox", ".tmp"} {
		if err := w.root.MkdirAll(path.Join(base, sub), dirPerm); err != nil {
			return fmt.Errorf("ensure chat dir %s/%s: %w", base, sub, mapRootError(err))
		}
	}
	return nil
}

// ResolvePath resolves rawPath to a clean path relative to the workspace root.
// Relative paths resolve under chats/<chatID>/; absolute paths must fall within
// the workspace root directory (e.g., /workspace/...). Escapes via ".." or paths
// outside the workspace return ErrInvalidPath.
func (w *Workspace) ResolvePath(chatID, rawPath string) (string, error) {
	if err := protocol.ValidateChatID(chatID); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	if rawPath == "" {
		return "", fmt.Errorf("%w: empty path", ErrInvalidPath)
	}
	if strings.ContainsRune(rawPath, '\x00') {
		return "", fmt.Errorf("%w: NUL byte in path", ErrInvalidPath)
	}

	if strings.HasPrefix(rawPath, "/") {
		cleaned := path.Clean(rawPath)
		if cleaned == w.rootDir {
			return ".", nil
		}
		rel, ok := strings.CutPrefix(cleaned, w.rootDir+"/")
		if !ok {
			return "", fmt.Errorf("%w: path outside workspace", ErrInvalidPath)
		}
		return rel, nil
	}

	joined := path.Join("chats", chatID, rawPath)
	if joined == ".." || strings.HasPrefix(joined, "../") {
		return "", fmt.Errorf("%w: path escapes workspace", ErrInvalidPath)
	}
	return joined, nil
}

// resolveFilePath resolves rawPath for a regular-file operation, rejecting
// directory-style trailing slashes and the workspace root itself (".").
func (w *Workspace) resolveFilePath(chatID, rawPath string) (string, error) {
	if strings.HasSuffix(rawPath, "/") {
		return "", fmt.Errorf("%w: file path must not end with /", ErrInvalidPath)
	}
	rel, err := w.ResolvePath(chatID, rawPath)
	if err != nil {
		return "", err
	}
	if rel == "." {
		return "", fmt.Errorf("%w: path refers to workspace root directory", ErrInvalidPath)
	}
	return rel, nil
}

// OpenDirPinned validates chatID, ensures chat directories exist, resolves
// rawDir (defaulting to chats/<chatID> when empty), and opens the directory
// via os.Root with O_RDONLY|O_DIRECTORY so callers can pin cmd.Dir to
// /proc/self/fd/<fd> without TOCTOU rename races.
func (w *Workspace) OpenDirPinned(chatID, rawDir string) (*os.File, error) {
	relDir, err := w.ResolvePath(chatID, cmp.Or(rawDir, "."))
	if err != nil {
		return nil, err
	}
	if err := w.makeChatDirs(chatID); err != nil {
		return nil, err
	}
	f, err := w.root.OpenFile(relDir, os.O_RDONLY|syscall.O_DIRECTORY, 0)
	return f, mapRootError(err)
}

// FileHandle pins a regular file and its size at the start of a download.
type FileHandle struct {
	*os.File
	Path string
	Size int64
}

// CopyTo avoids chasing an appending writer and reports a changed file
// rather than returning a partial stream as a successful download.
func (h *FileHandle) CopyTo(dst io.Writer) (int64, error) {
	n, err := io.CopyN(dst, h.File, h.Size)
	if err != nil {
		return n, err
	}
	info, err := h.Stat()
	if err == nil && info.Size() != h.Size {
		err = errors.New("file size changed during download")
	}
	return n, err
}

// WriteFileAtomic stages and syncs the upload in its pinned parent directory.
// Keep the inode unnamed while streaming when the filesystem supports it.
func (w *Workspace) WriteFileAtomic(ctx context.Context, chatID, rawPath string, r io.Reader) (string, int64, error) {
	rel, err := w.resolveFilePath(chatID, rawPath)
	if err != nil {
		return "", 0, err
	}
	if err := w.makeChatDirs(chatID); err != nil {
		return "", 0, err
	}

	parent := path.Dir(rel)
	base := path.Base(rel)
	parentRoot := w.root
	if parent != "." {
		if err := w.root.MkdirAll(parent, dirPerm); err != nil {
			if errors.Is(err, os.ErrExist) {
				return "", 0, fmt.Errorf("%w: %v", ErrInvalidPath, err)
			}
			return "", 0, mapRootError(err)
		}
		openedParent, err := w.root.OpenRoot(parent)
		if err != nil {
			return "", 0, mapRootError(err)
		}
		defer openedParent.Close()
		parentRoot = openedParent
	}

	// Fail fast if the destination already exists as a symlink or non-regular file.
	if err := checkUploadTarget(parentRoot, base); err != nil {
		return "", 0, err
	}

	tmp, err := openStagedFile(parentRoot)
	if err != nil {
		return "", 0, err
	}
	written, err := tmp.upload(ctx, base, r)
	if err != nil {
		return "", 0, err
	}
	return rel, written, nil
}

func checkUploadTarget(parentRoot *os.Root, base string) error {
	fi, err := parentRoot.Lstat(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return mapRootError(err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: destination is a symlink", ErrInvalidPath)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%w: destination is %s", ErrNotRegularFile, fi.Mode().Type())
	}
	return nil
}

type stagedFile struct {
	root *os.Root
	file *os.File
	name string
}

func openStagedFile(root *os.Root) (*stagedFile, error) {
	file, err := root.OpenFile(".", os.O_WRONLY|oTmpfile, filePerm)
	if err == nil {
		return &stagedFile{root: root, file: file}, nil
	}
	if !errors.Is(err, syscall.EOPNOTSUPP) && !errors.Is(err, syscall.EISDIR) &&
		!errors.Is(err, syscall.EINVAL) && !errors.Is(err, syscall.ENOSYS) {
		return nil, mapRootError(err)
	}
	return openNamedStagedFile(root)
}

func openNamedStagedFile(root *os.Root) (*stagedFile, error) {
	name := ".tmp-upload-" + rand.Text()
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, filePerm)
	if err != nil {
		return nil, mapRootError(err)
	}
	return &stagedFile{root: root, file: file, name: name}, nil
}

func (tmp *stagedFile) copyAndSync(src io.Reader) (int64, error) {
	if src == nil {
		return 0, errors.New("missing file reader")
	}
	written, err := io.Copy(tmp.file, src)
	if err != nil {
		return 0, err
	}
	if err := tmp.file.Sync(); err != nil {
		return 0, fmt.Errorf("sync temp file: %w", err)
	}
	if tmp.name != "" {
		info, err := tmp.file.Stat()
		if err != nil {
			return 0, err
		}
		if info.Size() != written {
			return 0, errors.New("staged file size changed during upload")
		}
	}
	return written, nil
}

// Link the open file itself, never a potentially replaced staging entry.
func (tmp *stagedFile) link(name string) error {
	dir, err := tmp.root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	src, err := syscall.BytePtrFromString(fmt.Sprintf("/proc/self/fd/%d", tmp.file.Fd()))
	if err != nil {
		return err
	}
	dst, err := syscall.BytePtrFromString(name)
	if err != nil {
		return err
	}
	// The source is absolute, so linkat ignores the first directory descriptor.
	_, _, errno := syscall.Syscall6(syscall.SYS_LINKAT, 0, uintptr(unsafe.Pointer(src)),
		dir.Fd(), uintptr(unsafe.Pointer(dst)), atSymlinkFollow, 0)
	runtime.KeepAlive(tmp.file)
	if errno != 0 {
		return errno
	}
	return nil
}

func (tmp *stagedFile) verify() error {
	pinned, err := tmp.file.Stat()
	if err != nil {
		return fmt.Errorf("stat temp file: %w", err)
	}
	entry, err := tmp.root.Lstat(tmp.name)
	if err != nil {
		return fmt.Errorf("lstat temp file: %w", mapRootError(err))
	}
	if !os.SameFile(pinned, entry) {
		return errors.New("staging file replaced before commit")
	}
	return nil
}

func (tmp *stagedFile) finish(result *error) {
	if tmp.name != "" && tmp.verify() == nil {
		_ = tmp.root.Remove(tmp.name)
	}
	if err := tmp.file.Close(); err != nil && *result == nil {
		*result = fmt.Errorf("close temp file: %w", err)
	}
}

func (tmp *stagedFile) upload(ctx context.Context, base string, src io.Reader) (written int64, err error) {
	defer tmp.finish(&err)
	written, err = tmp.copyAndSync(src)
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := tmp.link(base); err == nil {
		return written, nil
	} else if !errors.Is(err, os.ErrExist) {
		return 0, mapRootError(err)
	}
	if err := checkUploadTarget(tmp.root, base); err != nil {
		return 0, err
	}
	// Linux has no link-and-replace operation. Give the anonymous upload
	// a fresh name only at commit time, then rename inside the pinned parent.
	if tmp.name == "" {
		name := ".tmp-upload-" + rand.Text()
		if err := tmp.link(name); err != nil {
			return 0, mapRootError(err)
		}
		tmp.name = name
	}
	if err := tmp.verify(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := tmp.root.Rename(tmp.name, base); err != nil {
		return 0, mapRootError(err)
	}
	tmp.name = ""
	return written, nil
}

// OpenFileForRead opens a regular file inside the workspace for streaming back
// to Container A. It pins the target inode via a metadata-only Linux O_PATH
// descriptor inside os.Root (following only safe in-workspace relative symlinks),
// validates regular-file mode on that pinned descriptor before opening
// the exact validated inode through /proc/self/fd/<fd> so device-open side
// effects and FIFO blocks cannot occur even under concurrent pathname swaps.
func (w *Workspace) OpenFileForRead(chatID, rawPath string) (*FileHandle, error) {
	rel, err := w.resolveFilePath(chatID, rawPath)
	if err != nil {
		return nil, err
	}

	cur := rel
	for hops := 0; hops <= maxSymlinkHops; hops++ {
		pf, err := w.root.OpenFile(cur, os.O_RDONLY|oPath, 0)
		if err != nil {
			return nil, mapRootError(err)
		}

		fi, err := pf.Stat()
		if err != nil {
			_ = pf.Close()
			return nil, mapRootError(err)
		}

		if fi.Mode()&os.ModeSymlink != 0 {
			target, err := readlinkPinned(pf, fi.Size())
			_ = pf.Close()
			if hops == maxSymlinkHops {
				return nil, fmt.Errorf("%w: too many levels of symbolic links", ErrInvalidPath)
			}
			if err != nil {
				return nil, mapRootError(err)
			}
			if target == "" || strings.HasPrefix(target, "/") {
				return nil, fmt.Errorf("%w: absolute symlink not allowed", ErrInvalidPath)
			}
			// Preserve unresolved parent components so os.Root resolves any
			// symlinked parent directories before applying ".." in target.
			parent, _ := path.Split(strings.TrimRight(cur, "/"))
			cur = parent + target
			continue
		}

		if !fi.Mode().IsRegular() {
			_ = pf.Close()
			return nil, fmt.Errorf("%w: mode %s", ErrNotRegularFile, fi.Mode().Type())
		}

		// Open the exact validated inode via /proc/self/fd/<fd> while pf remains open.
		procPath := fmt.Sprintf("/proc/self/fd/%d", pf.Fd())
		f, openErr := os.OpenFile(procPath, os.O_RDONLY|syscall.O_NONBLOCK, 0)
		runtime.KeepAlive(pf)
		_ = pf.Close()
		if openErr != nil {
			return nil, mapRootError(openErr)
		}

		return &FileHandle{File: f, Path: rel, Size: fi.Size()}, nil
	}

	return nil, fmt.Errorf("%w: too many levels of symbolic links", ErrInvalidPath)
}

// Virtual filesystems can report a zero size for a nonempty target. A full
// readlinkat buffer does not distinguish an exact fit from truncation.
func readlinkPinned(f *os.File, size int64) (string, error) {
	var empty byte
	for capacity := size + 1; ; capacity *= 2 {
		buf := make([]byte, capacity)
		n, _, errno := syscall.Syscall6(syscall.SYS_READLINKAT, f.Fd(), uintptr(unsafe.Pointer(&empty)),
			uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)), 0, 0)
		runtime.KeepAlive(f)
		if errno != 0 {
			return "", errno
		}
		if n < uintptr(len(buf)) {
			return string(buf[:n]), nil
		}
	}
}

// CreateSpoolFile atomically creates a fresh regular file at
// chats/<chatID>/.tmp/tool_<callID>.txt inside a pinned .tmp os.Root using
// O_CREATE|O_EXCL and returns the open file along with its chat-relative spool
// path (".tmp/tool_<callID>.txt").
//
// Any pre-existing entry at that path (regular file, directory, symlink, or
// FIFO) is rejected atomically without unlinking it, preventing concurrent
// calls for the same IDs from unlinking a live spool file.
func (w *Workspace) CreateSpoolFile(chatID, callID string) (*os.File, string, error) {
	if err := protocol.ValidateCallID(callID); err != nil {
		return nil, "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	if err := w.EnsureChatDirs(chatID); err != nil {
		return nil, "", err
	}

	tmpRoot, err := w.root.OpenRoot(path.Join("chats", chatID, ".tmp"))
	if err != nil {
		return nil, "", mapRootError(err)
	}
	defer tmpRoot.Close()

	name := "tool_" + callID + ".txt"
	chatRel := path.Join(".tmp", name)

	f, err := tmpRoot.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, filePerm)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil, "", fmt.Errorf("%w: spool path already exists", ErrInvalidPath)
		}
		return nil, "", mapRootError(err)
	}
	return f, chatRel, nil
}

// SeedFileIfMissing atomically creates a top-level file in the workspace root
// (such as AGENTS.md) from r if no entry currently exists at name. Existing
// files, directories, and symlinks are never overwritten or followed.
func (w *Workspace) SeedFileIfMissing(name string, r io.Reader) (bool, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\x00") {
		return false, fmt.Errorf("%w: invalid top-level filename", ErrInvalidPath)
	}
	if _, err := w.root.Lstat(name); err == nil {
		return false, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, mapRootError(err)
	}

	tmp, err := openStagedFile(w.root)
	if err != nil {
		return false, err
	}
	return tmp.seed(name, r)
}

func (tmp *stagedFile) seed(name string, src io.Reader) (created bool, err error) {
	defer tmp.finish(&err)
	if _, err := tmp.copyAndSync(src); err != nil {
		return false, err
	}
	if err := tmp.link(name); err != nil {
		if errors.Is(err, syscall.EEXIST) {
			return false, nil
		}
		return false, mapRootError(err)
	}
	return true, nil
}

// DiskFreeMB reports available space in MiB on the filesystem hosting the
// workspace root, using an Fstatfs call pinned to the open os.Root directory.
func (w *Workspace) DiskFreeMB() (int64, error) {
	dir, err := w.root.Open(".")
	if err != nil {
		return 0, mapRootError(err)
	}
	defer dir.Close()

	var st syscall.Statfs_t
	if err := syscall.Fstatfs(int(dir.Fd()), &st); err != nil {
		return 0, fmt.Errorf("fstatfs workspace: %w", err)
	}
	unitSize := int64(st.Frsize)
	if unitSize <= 0 {
		unitSize = int64(st.Bsize)
	}
	return blocksToFreeMB(uint64(st.Bavail), unitSize), nil
}

func blocksToFreeMB(bavail uint64, unitSize int64) int64 {
	if unitSize <= 0 {
		return 0
	}
	const mib = uint64(1 << 20)
	hi, lo := bits.Mul64(bavail, uint64(unitSize))
	if hi >= mib/2 { // The quotient would not fit a signed 64-bit count.
		return math.MaxInt64
	}
	freeMB, _ := bits.Div64(hi, lo, mib)
	return int64(freeMB)
}

func mapRootError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("%w: %v", ErrNotFound, err)
	case errors.Is(err, syscall.EISDIR), errors.Is(err, syscall.ENXIO):
		return fmt.Errorf("%w: %v", ErrNotRegularFile, err)
	case errors.Is(err, syscall.ELOOP),
		errors.Is(err, syscall.ENOTDIR),
		errors.Is(err, syscall.EINVAL),
		errors.Is(err, syscall.ENAMETOOLONG):
		return fmt.Errorf("%w: %v", ErrInvalidPath, err)
	default:
		// os.Root reports path escapes as path errors without a kernel errno.
		// Preserve actual I/O failures rather than matching an error string.
		_, pathErr := errors.AsType[*os.PathError](err)
		_, errno := errors.AsType[syscall.Errno](err)
		if pathErr && !errno && !errors.Is(err, os.ErrClosed) {
			return fmt.Errorf("%w: %v", ErrInvalidPath, err)
		}
		return err
	}
}
