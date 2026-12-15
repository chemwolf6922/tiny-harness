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

	maxTempCreateAttempts = 8
	maxSymlinkHops        = 8

	// Linux openat/linkat flags not exported by stdlib syscall.
	oPath           = 0x200000
	oTmpfile        = 0x400000 | syscall.O_DIRECTORY
	atFDCWD         = -100
	atSymlinkFollow = 0x400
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

// WriteFileAtomic streams up to maxBytes from r into an unnamed O_TMPFILE inode
// inside a descriptor-pinned parent os.Root (falling back to a named staging
// file only if the filesystem does not support O_TMPFILE), calls Sync(), and
// atomically commits it to the target path. New files are linked directly from
// the unnamed descriptor with zero staging pathname; existing regular files are
// replaced atomically via os.Root.Rename.
//
// Threat model note: Container B runs sandboxd and agent shell processes under
// the same non-root UID (cap_drop: [ALL], no CAP_SETUID), so any file in
// /workspace is already writable by the agent before and after WriteFileAtomic.
// Linux has no atomic linkat-replace primitive for O_TMPFILE, so overwrites and
// non-O_TMPFILE filesystems stage in the pinned parent os.Root and commit via
// os.Root.Rename, which guarantees workspace confinement (never following
// symlinks at source or destination) and crash/overflow atomicity.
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

	// Fail fast if the destination already exists as a symlink or non-regular file.
	if err := checkUploadTarget(parentRoot, base); err != nil {
		return "", 0, err
	}

	parentDir, err := parentRoot.OpenFile(".", os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return "", 0, mapRootError(err)
	}
	defer parentDir.Close()

	// Prefer Linux O_TMPFILE so the in-progress upload has no directory entry
	// during streaming/Sync and new files commit directly from the pinned inode.
	tmpFD, tmpErr := syscall.Openat(int(parentDir.Fd()), ".", os.O_WRONLY|oTmpfile|syscall.O_CLOEXEC, uint32(filePerm))
	runtime.KeepAlive(parentDir)
	if tmpErr == nil {
		written, err := commitUnnamedUpload(tmpFD, parentRoot, parentDir, base, r, maxBytes)
		if err != nil {
			return "", 0, err
		}
		return rel, written, nil
	}
	if !isTmpfileUnsupported(tmpErr) {
		return "", 0, mapRootError(tmpErr)
	}

	// Fallback for filesystems without O_TMPFILE support.
	written, err := commitNamedUpload(parentRoot, base, r, maxBytes)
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

func isTmpfileUnsupported(err error) bool {
	return errors.Is(err, syscall.EOPNOTSUPP) ||
		errors.Is(err, syscall.EISDIR) ||
		errors.Is(err, syscall.EINVAL) ||
		errors.Is(err, syscall.ENOSYS)
}

func commitUnnamedUpload(tmpFD int, parentRoot *os.Root, parentDir *os.File, base string, r io.Reader, maxBytes int64) (int64, error) {
	tmpFile := os.NewFile(uintptr(tmpFD), "upload-tmpfile")
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
	}()

	written, err := CopyBounded(tmpFile, r, maxBytes)
	if err != nil {
		return 0, err
	}
	if err := tmpFile.Sync(); err != nil {
		return 0, fmt.Errorf("sync temp file: %w", err)
	}

	// Fast path for new files: atomically link the unnamed inode straight to base.
	linkErr := linkFDIntoDir(tmpFile, parentDir, base)
	if linkErr != nil {
		if !errors.Is(linkErr, syscall.EEXIST) {
			return 0, mapRootError(linkErr)
		}
		// Destination exists: re-verify it is a regular file before replacing.
		if err := checkUploadTarget(parentRoot, base); err != nil {
			return 0, err
		}
		tmpName, err := linkFDUnique(tmpFile, parentDir)
		if err != nil {
			return 0, err
		}
		if err := parentRoot.Rename(tmpName, base); err != nil {
			_ = parentRoot.Remove(tmpName)
			return 0, mapRootError(err)
		}
	}

	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		return 0, fmt.Errorf("close temp file: %w", err)
	}
	tmpFile = nil
	return written, nil
}

func commitNamedUpload(parentRoot *os.Root, base string, r io.Reader, maxBytes int64) (int64, error) {
	tmpFile, tmpName, err := createTempFile(parentRoot)
	if err != nil {
		return 0, err
	}
	removeTmp := true
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if removeTmp {
			_ = parentRoot.Remove(tmpName)
		}
	}()

	written, err := CopyBounded(tmpFile, r, maxBytes)
	if err != nil {
		return 0, err
	}
	if err := tmpFile.Sync(); err != nil {
		return 0, fmt.Errorf("sync temp file: %w", err)
	}

	if err := checkUploadTarget(parentRoot, base); err != nil {
		return 0, err
	}

	// Keep tmpFile open through Rename so its inode stays pinned and verify
	// the staging entry still points to our synced inode before committing.
	fdInfo, err := tmpFile.Stat()
	if err != nil {
		return 0, fmt.Errorf("stat temp file: %w", err)
	}
	entryInfo, err := parentRoot.Lstat(tmpName)
	if err != nil {
		removeTmp = false
		return 0, fmt.Errorf("lstat temp file: %w", mapRootError(err))
	}
	if !os.SameFile(fdInfo, entryInfo) {
		removeTmp = false
		return 0, errors.New("staging file replaced before commit")
	}

	if err := parentRoot.Rename(tmpName, base); err != nil {
		return 0, mapRootError(err)
	}
	removeTmp = false

	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		return 0, fmt.Errorf("close temp file: %w", err)
	}
	tmpFile = nil
	return written, nil
}

// OpenFileForRead opens a regular file inside the workspace for streaming back
// to Container A. It pins the target inode via a metadata-only Linux O_PATH
// descriptor inside os.Root (following only safe in-workspace relative symlinks),
// validates regular-file mode and size on that pinned descriptor before opening
// the exact validated inode through /proc/self/fd/<fd> so device-open side
// effects and FIFO blocks cannot occur even under concurrent pathname swaps.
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
			target, rlErr := readlinkPinned(pf)
			_ = pf.Close()
			if rlErr != nil {
				return nil, mapRootError(rlErr)
			}
			if hops == maxSymlinkHops {
				return nil, fmt.Errorf("%w: too many levels of symbolic links", ErrInvalidPath)
			}
			if target == "" || strings.HasPrefix(target, "/") {
				return nil, fmt.Errorf("%w: absolute symlink not allowed", ErrInvalidPath)
			}
			// Preserve unresolved parent components so os.Root resolves any
			// symlinked parent directories before applying ".." in target.
			trimmed := strings.TrimRight(cur, "/")
			if lastSlash := strings.LastIndexByte(trimmed, '/'); lastSlash >= 0 {
				cur = trimmed[:lastSlash+1] + target
			} else {
				cur = target
			}
			continue
		}

		if !fi.Mode().IsRegular() {
			_ = pf.Close()
			return nil, fmt.Errorf("%w: mode %s", ErrNotRegularFile, fi.Mode().Type())
		}
		if fi.Size() > maxBytes {
			_ = pf.Close()
			return nil, fmt.Errorf("%w: file size %d exceeds %d bytes", ErrTooLarge, fi.Size(), maxBytes)
		}

		// Open the exact validated inode via /proc/self/fd/<fd> while pf remains open.
		procPath := fmt.Sprintf("/proc/self/fd/%d", pf.Fd())
		f, openErr := os.OpenFile(procPath, os.O_RDONLY|syscall.O_NONBLOCK, 0)
		runtime.KeepAlive(pf)
		_ = pf.Close()
		if openErr != nil {
			return nil, mapRootError(openErr)
		}

		openInfo, statErr := f.Stat()
		if statErr != nil {
			_ = f.Close()
			return nil, mapRootError(statErr)
		}
		if !openInfo.Mode().IsRegular() {
			_ = f.Close()
			return nil, fmt.Errorf("%w: mode %s", ErrNotRegularFile, openInfo.Mode().Type())
		}
		if openInfo.Size() > maxBytes {
			_ = f.Close()
			return nil, fmt.Errorf("%w: file size %d exceeds %d bytes", ErrTooLarge, openInfo.Size(), maxBytes)
		}
		return &FileHandle{
			File:     f,
			Path:     rel,
			Size:     openInfo.Size(),
			MaxBytes: maxBytes,
		}, nil
	}

	return nil, fmt.Errorf("%w: too many levels of symbolic links", ErrInvalidPath)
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
			if fi, statErr := tmpRoot.Lstat(name); statErr == nil && !fi.Mode().IsRegular() && fi.Mode()&os.ModeSymlink == 0 {
				return nil, "", fmt.Errorf("%w: spool path already exists as %s", ErrNotRegularFile, fi.Mode().Type())
			}
			return nil, "", fmt.Errorf("%w: spool path already exists", ErrInvalidPath)
		}
		return nil, "", mapRootError(err)
	}
	return f, chatRel, nil
}

// SeedFileIfMissing atomically creates a top-level file in the workspace root
// (such as AGENTS.md) from r if no entry currently exists at name. Existing
// files, directories, and symlinks are never overwritten or followed.
func (w *Workspace) SeedFileIfMissing(name string, r io.Reader, maxBytes int64) (bool, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\x00") {
		return false, fmt.Errorf("%w: invalid top-level filename", ErrInvalidPath)
	}
	if maxBytes < 0 {
		return false, fmt.Errorf("%w: negative seed limit", ErrTooLarge)
	}
	if maxBytes == 0 || maxBytes > protocol.MaxFileUploadBytes {
		maxBytes = protocol.MaxFileUploadBytes
	}

	if _, err := w.root.Lstat(name); err == nil {
		return false, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, mapRootError(err)
	}

	rootDir, err := w.root.OpenFile(".", os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return false, mapRootError(err)
	}
	defer rootDir.Close()

	tmpFD, tmpErr := syscall.Openat(int(rootDir.Fd()), ".", os.O_WRONLY|oTmpfile|syscall.O_CLOEXEC, uint32(filePerm))
	runtime.KeepAlive(rootDir)
	if tmpErr == nil {
		tmpFile := os.NewFile(uintptr(tmpFD), "seed-tmpfile")
		defer func() {
			if tmpFile != nil {
				_ = tmpFile.Close()
			}
		}()
		if _, err := CopyBounded(tmpFile, r, maxBytes); err != nil {
			return false, err
		}
		if err := tmpFile.Sync(); err != nil {
			return false, fmt.Errorf("sync seed file: %w", err)
		}
		if err := linkFDIntoDir(tmpFile, rootDir, name); err != nil {
			if errors.Is(err, syscall.EEXIST) {
				return false, nil
			}
			return false, mapRootError(err)
		}
		if err := tmpFile.Close(); err != nil {
			tmpFile = nil
			return false, fmt.Errorf("close seed file: %w", err)
		}
		tmpFile = nil
		return true, nil
	}
	if !isTmpfileUnsupported(tmpErr) {
		return false, mapRootError(tmpErr)
	}

	return seedNamedFallback(w.root, rootDir, name, r, maxBytes)
}

func seedNamedFallback(root *os.Root, rootDir *os.File, name string, r io.Reader, maxBytes int64) (bool, error) {
	tmpFile, tmpName, err := createTempFile(root)
	if err != nil {
		return false, err
	}
	fdInfo, statErr := tmpFile.Stat()
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if statErr == nil {
			if entryInfo, err := root.Lstat(tmpName); err == nil && os.SameFile(fdInfo, entryInfo) {
				_ = root.Remove(tmpName)
			}
		} else {
			_ = root.Remove(tmpName)
		}
	}()

	if _, err := CopyBounded(tmpFile, r, maxBytes); err != nil {
		return false, err
	}
	if err := tmpFile.Sync(); err != nil {
		return false, fmt.Errorf("sync seed file: %w", err)
	}

	// Link the pinned tmpFile descriptor rather than the mutable staging
	// pathname so concurrent replacement of tmpName can never publish
	// unrelated content under name.
	if err := linkFDIntoDir(tmpFile, rootDir, name); err != nil {
		if errors.Is(err, syscall.EEXIST) {
			return false, nil
		}
		return false, mapRootError(err)
	}
	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		return false, fmt.Errorf("close seed file: %w", err)
	}
	tmpFile = nil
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

func linkFDIntoDir(srcFile *os.File, parentDir *os.File, name string) error {
	procPath := fmt.Sprintf("/proc/self/fd/%d", srcFile.Fd())
	srcPtr, err := syscall.BytePtrFromString(procPath)
	if err != nil {
		return err
	}
	dstPtr, err := syscall.BytePtrFromString(name)
	if err != nil {
		return err
	}
	cwdFD := atFDCWD
	_, _, errno := syscall.Syscall6(
		syscall.SYS_LINKAT,
		uintptr(cwdFD),
		uintptr(unsafe.Pointer(srcPtr)),
		parentDir.Fd(),
		uintptr(unsafe.Pointer(dstPtr)),
		uintptr(atSymlinkFollow),
		0,
	)
	runtime.KeepAlive(srcFile)
	runtime.KeepAlive(parentDir)
	runtime.KeepAlive(srcPtr)
	runtime.KeepAlive(dstPtr)
	if errno != 0 {
		return errno
	}
	return nil
}

func linkFDUnique(srcFile *os.File, parentDir *os.File) (string, error) {
	var rnd [12]byte
	for range maxTempCreateAttempts {
		if _, err := rand.Read(rnd[:]); err != nil {
			return "", fmt.Errorf("generate temp filename: %w", err)
		}
		name := ".tmp-upload-" + hex.EncodeToString(rnd[:])
		err := linkFDIntoDir(srcFile, parentDir, name)
		if err == nil {
			return name, nil
		}
		if errors.Is(err, syscall.EEXIST) {
			continue
		}
		return "", mapRootError(err)
	}
	return "", errors.New("failed to allocate unique staging link")
}

func readlinkPinned(f *os.File) (string, error) {
	emptyPtr, err := syscall.BytePtrFromString("")
	if err != nil {
		return "", err
	}
	buf := make([]byte, 4096)
	for {
		r1, _, errno := syscall.Syscall6(
			syscall.SYS_READLINKAT,
			f.Fd(),
			uintptr(unsafe.Pointer(emptyPtr)),
			uintptr(unsafe.Pointer(&buf[0])),
			uintptr(len(buf)),
			0,
			0,
		)
		runtime.KeepAlive(f)
		runtime.KeepAlive(emptyPtr)
		if errno != 0 {
			return "", errno
		}
		n := int(r1)
		if n < len(buf) {
			return string(buf[:n]), nil
		}
		if len(buf) >= 65536 {
			return "", syscall.ENAMETOOLONG
		}
		buf = make([]byte, len(buf)*2)
	}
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
