// Package sandbox implements Container B's workspace containment, process
// execution, and HTTP RPC server using only the Go standard library.
package sandbox

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

const (
	// DefaultWorkspaceDir is the canonical workspace mountpoint in Container B.
	DefaultWorkspaceDir = "/workspace"

	dirPerm  os.FileMode = 0o755
	filePerm os.FileMode = 0o644

	maxTempCreateAttempts = 8
)

var (
	// ErrInvalidPath indicates a malformed path, invalid ID, path escape, or symlink escape.
	ErrInvalidPath = errors.New("invalid path")
	// ErrNotFound indicates the target file or directory does not exist.
	ErrNotFound = errors.New("not found")
	// ErrNotRegularFile indicates the target is a directory, FIFO, socket, device, or other non-regular file.
	ErrNotRegularFile = errors.New("not a regular file")
	// ErrTooLarge indicates a transfer exceeded its byte ceiling.
	ErrTooLarge = errors.New("size limit exceeded")
)

// Workspace provides symlink-safe, kernel-confined access to Container B's
// /workspace directory tree backed by Go 1.25+ os.Root.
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
	cleanDir := filepath.ToSlash(filepath.Clean(absDir))
	if cleanDir == "/" {
		return nil, fmt.Errorf("%w: workspace root cannot be /", ErrInvalidPath)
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
	if slashInfo, slashErr := os.Stat("/"); slashErr == nil && os.SameFile(rootInfo, slashInfo) {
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
		rootDir: cleanDir,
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
		prefix := w.rootDir + "/"
		if !strings.HasPrefix(cleaned, prefix) {
			return "", fmt.Errorf("%w: path outside workspace", ErrInvalidPath)
		}
		rel := strings.TrimPrefix(cleaned, prefix)
		if rel == "" || rel == ".." || strings.HasPrefix(rel, "../") {
			return "", fmt.Errorf("%w: path outside workspace", ErrInvalidPath)
		}
		return rel, nil
	}

	joined := path.Clean(path.Join("chats", chatID, rawPath))
	if joined == "" || joined == ".." || strings.HasPrefix(joined, "../") || strings.HasPrefix(joined, "/") {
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
	if err := w.EnsureChatDirs(chatID); err != nil {
		return nil, err
	}

	var relDir string
	if rawDir == "" {
		relDir = path.Join("chats", chatID)
	} else {
		var err error
		relDir, err = w.ResolvePath(chatID, rawDir)
		if err != nil {
			return nil, err
		}
	}

	f, err := w.root.OpenFile(relDir, os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, mapRootError(err)
	}

	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, mapRootError(err)
	}
	if !fi.IsDir() {
		_ = f.Close()
		return nil, fmt.Errorf("%w: target is not a directory", ErrInvalidPath)
	}
	return f, nil
}

// FileHandle wraps an open regular file for bounded streaming out of the
// workspace. MaxBytes holds the effective byte ceiling clamped to
// protocol.MaxFileDownloadBytes.
type FileHandle struct {
	File     *os.File
	Path     string
	Size     int64
	MaxBytes int64
}

// Close closes the underlying file descriptor.
func (h *FileHandle) Close() error {
	if h == nil || h.File == nil {
		return nil
	}
	return h.File.Close()
}

// CopyTo streams the file contents to dst enforcing strict limit + 1 overflow
// detection against h.MaxBytes (protecting against concurrent file growth).
func (h *FileHandle) CopyTo(dst io.Writer) (int64, error) {
	return CopyBounded(dst, h.File, h.MaxBytes)
}

// WriteFileAtomic streams up to maxBytes from r into a temp file inside a
// descriptor-pinned parent os.Root, calls Sync(), and atomically renames it to
// the target path using os.Root.Rename.
//
// Limits: maxBytes < 0 returns ErrTooLarge; maxBytes == 0 uses
// protocol.MaxFileUploadBytes; values above protocol.MaxFileUploadBytes are
// clamped to protocol.MaxFileUploadBytes. Existing symlinks and non-regular
// targets (directories, FIFOs, sockets, devices) are rejected.
func (w *Workspace) WriteFileAtomic(chatID, rawPath string, r io.Reader, maxBytes int64) (string, int64, error) {
	if err := w.EnsureChatDirs(chatID); err != nil {
		return "", 0, err
	}
	rel, err := w.resolveFilePath(chatID, rawPath)
	if err != nil {
		return "", 0, err
	}

	if maxBytes < 0 {
		return "", 0, fmt.Errorf("%w: negative upload limit", ErrTooLarge)
	}
	if maxBytes == 0 || maxBytes > protocol.MaxFileUploadBytes {
		maxBytes = protocol.MaxFileUploadBytes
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

	// Reject existing symlinks and non-regular targets (dirs, FIFOs, sockets, devices).
	if fi, statErr := parentRoot.Lstat(base); statErr == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return "", 0, fmt.Errorf("%w: destination is a symlink", ErrInvalidPath)
		}
		if !fi.Mode().IsRegular() {
			return "", 0, fmt.Errorf("%w: destination is %s", ErrNotRegularFile, fi.Mode().Type())
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return "", 0, mapRootError(statErr)
	}

	tmpFile, tmpName, err := createTempFile(parentRoot)
	if err != nil {
		return "", 0, err
	}

	committed := false
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if !committed {
			_ = parentRoot.Remove(tmpName)
		}
	}()

	written, copyErr := CopyBounded(tmpFile, r, maxBytes)
	if copyErr != nil {
		return "", 0, copyErr
	}
	if err := tmpFile.Sync(); err != nil {
		return "", 0, fmt.Errorf("sync temp file: %w", err)
	}

	// Verify the staging directory entry still refers to the exact synced inode.
	fdInfo, err := tmpFile.Stat()
	if err != nil {
		return "", 0, fmt.Errorf("stat temp file: %w", err)
	}
	entryInfo, err := parentRoot.Lstat(tmpName)
	if err != nil {
		return "", 0, fmt.Errorf("lstat temp file: %w", mapRootError(err))
	}
	if !os.SameFile(fdInfo, entryInfo) {
		return "", 0, errors.New("staging file replaced before commit")
	}

	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		return "", 0, fmt.Errorf("close temp file: %w", err)
	}
	tmpFile = nil

	if err := parentRoot.Rename(tmpName, base); err != nil {
		return "", 0, mapRootError(err)
	}
	committed = true
	return rel, written, nil
}

// OpenFileForRead opens a regular file inside the workspace for streaming back
// to Container A. It checks file type via metadata-only Stat before opening
// (avoiding device-driver open side effects), opens with O_NONBLOCK so any
// TOCTOU-swapped FIFO fails immediately, and re-validates regular-file mode and
// size on the open descriptor.
//
// Limits: maxBytes < 0 returns ErrTooLarge; maxBytes == 0 uses
// protocol.MaxFileDownloadBytes; values above protocol.MaxFileDownloadBytes are
// clamped to protocol.MaxFileDownloadBytes.
func (w *Workspace) OpenFileForRead(chatID, rawPath string, maxBytes int64) (*FileHandle, error) {
	if err := w.EnsureChatDirs(chatID); err != nil {
		return nil, err
	}
	rel, err := w.resolveFilePath(chatID, rawPath)
	if err != nil {
		return nil, err
	}

	if maxBytes < 0 {
		return nil, fmt.Errorf("%w: negative download limit", ErrTooLarge)
	}
	if maxBytes == 0 || maxBytes > protocol.MaxFileDownloadBytes {
		maxBytes = protocol.MaxFileDownloadBytes
	}

	// Pre-check type and size via metadata-only Stat so device nodes/FIFOs are never opened.
	preInfo, err := w.root.Stat(rel)
	if err != nil {
		return nil, mapRootError(err)
	}
	if !preInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: mode %s", ErrNotRegularFile, preInfo.Mode().Type())
	}
	if preInfo.Size() > maxBytes {
		return nil, fmt.Errorf("%w: file size %d exceeds %d bytes", ErrTooLarge, preInfo.Size(), maxBytes)
	}

	f, err := w.root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, mapRootError(err)
	}

	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, mapRootError(err)
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("%w: mode %s", ErrNotRegularFile, fi.Mode().Type())
	}
	if fi.Size() > maxBytes {
		_ = f.Close()
		return nil, fmt.Errorf("%w: file size %d exceeds %d bytes", ErrTooLarge, fi.Size(), maxBytes)
	}
	return &FileHandle{
		File:     f,
		Path:     rel,
		Size:     fi.Size(),
		MaxBytes: maxBytes,
	}, nil
}

// CreateSpoolFile creates a fresh regular file at chats/<chatID>/.tmp/tool_<callID>.txt
// inside a pinned .tmp os.Root and returns the open file along with its
// chat-relative spool path (".tmp/tool_<callID>.txt").
//
// Existing directories and existing regular spool files are rejected without
// being unlinked (preventing races between duplicate call IDs); planted
// symlinks or special files (such as FIFOs) are removed before O_EXCL creation.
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

	if fi, err := tmpRoot.Lstat(name); err == nil {
		switch {
		case fi.IsDir():
			return nil, "", fmt.Errorf("%w: spool path is a directory", ErrNotRegularFile)
		case fi.Mode().IsRegular():
			return nil, "", fmt.Errorf("%w: spool file already exists", ErrInvalidPath)
		default:
			if rmErr := tmpRoot.Remove(name); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return nil, "", mapRootError(rmErr)
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, "", mapRootError(err)
	}

	f, err := tmpRoot.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, filePerm)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil, "", fmt.Errorf("%w: spool file already exists", ErrInvalidPath)
		}
		return nil, "", mapRootError(err)
	}
	return f, chatRel, nil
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
	if unitSize <= 0 || bavail == 0 {
		return 0
	}
	const mib = uint64(1 << 20)
	hi, lo := bits.Mul64(bavail, uint64(unitSize))
	if hi >= mib {
		return math.MaxInt64
	}
	freeMB, _ := bits.Div64(hi, lo, mib)
	if freeMB > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(freeMB)
}

// CopyBounded copies from src to dst up to maxBytes and probes 1 additional
// byte (strict limit + 1 detection). It writes at most maxBytes to dst and
// returns ErrTooLarge if src contains more than maxBytes.
func CopyBounded(dst io.Writer, src io.Reader, maxBytes int64) (int64, error) {
	if maxBytes < 0 {
		return 0, fmt.Errorf("%w: negative byte limit", ErrTooLarge)
	}
	if src == nil {
		return 0, nil
	}

	n, err := io.Copy(dst, io.LimitReader(src, maxBytes))
	if err != nil {
		return n, err
	}
	if n == maxBytes {
		extra, extraErr := io.Copy(io.Discard, io.LimitReader(src, 1))
		if extra > 0 {
			return n, fmt.Errorf("%w: exceeds %d bytes", ErrTooLarge, maxBytes)
		}
		if extraErr != nil {
			return n, extraErr
		}
	}
	return n, nil
}

func createTempFile(parentRoot *os.Root) (*os.File, string, error) {
	var rnd [12]byte
	for range maxTempCreateAttempts {
		if _, err := rand.Read(rnd[:]); err != nil {
			return nil, "", fmt.Errorf("generate temp filename: %w", err)
		}
		name := ".tmp-upload-" + hex.EncodeToString(rnd[:])
		f, err := parentRoot.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, filePerm)
		if err == nil {
			return f, name, nil
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return nil, "", mapRootError(err)
	}
	return nil, "", errors.New("failed to allocate unique temp file")
}

func isPathEscapeError(err error) bool {
	for err != nil {
		inner := errors.Unwrap(err)
		if inner == nil {
			return err.Error() == "path escapes from parent"
		}
		err = inner
	}
	return false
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
	case isPathEscapeError(err):
		return fmt.Errorf("%w: %v", ErrInvalidPath, err)
	default:
		return err
	}
}
