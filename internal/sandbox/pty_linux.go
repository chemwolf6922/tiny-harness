//go:build linux

package sandbox

import (
	"fmt"
	"os"
	"runtime"
	"syscall"
	"unsafe"
)

// winsize mirrors Linux's struct winsize for TIOCSWINSZ.
type winsize struct {
	Row    uint16
	Col    uint16
	Xpixel uint16
	Ypixel uint16
}

// openPTY allocates a Linux pseudoterminal master/slave pair using only the
// Go standard library, unlocks the slave device, applies rows/cols via
// TIOCSWINSZ, and opens /dev/pts/<N> with O_NOCTTY so sandboxd never acquires
// a controlling terminal.
func openPTY(rows, cols int) (*os.File, *os.File, error) {
	if rows <= 0 || rows > maxPTYDimension || cols <= 0 || cols > maxPTYDimension {
		return nil, nil, fmt.Errorf("%w: invalid PTY size %dx%d", ErrInvalidRequest, rows, cols)
	}

	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|syscall.O_NOCTTY, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open /dev/ptmx: %w", err)
	}
	var slave *os.File
	ok := false
	defer func() {
		if !ok {
			if slave != nil {
				_ = slave.Close()
			}
			_ = master.Close()
		}
	}()

	var unlock int32
	if err := ioctlFile(master, syscall.TIOCSPTLCK, unsafe.Pointer(&unlock)); err != nil {
		return nil, nil, fmt.Errorf("unlock pty slave: %w", err)
	}
	runtime.KeepAlive(&unlock)

	var ptyno uint32
	if err := ioctlFile(master, syscall.TIOCGPTN, unsafe.Pointer(&ptyno)); err != nil {
		return nil, nil, fmt.Errorf("query pty slave number: %w", err)
	}
	runtime.KeepAlive(&ptyno)

	ws := winsize{
		Row: uint16(rows),
		Col: uint16(cols),
	}
	if err := ioctlFile(master, syscall.TIOCSWINSZ, unsafe.Pointer(&ws)); err != nil {
		return nil, nil, fmt.Errorf("set pty window size: %w", err)
	}
	runtime.KeepAlive(&ws)

	slavePath := fmt.Sprintf("/dev/pts/%d", ptyno)
	slave, err = os.OpenFile(slavePath, os.O_RDWR|syscall.O_NOCTTY, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open %s: %w", slavePath, err)
	}
	ok = true
	return master, slave, nil
}

// ioctlFile runs an ioctl through SyscallConn().Control so Go does not switch
// the file descriptor out of its runtime netpoller (unlike calling f.Fd()).
func ioctlFile(f *os.File, req uintptr, arg unsafe.Pointer) error {
	raw, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var ioctlErr error
	if err := raw.Control(func(fd uintptr) {
		_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, fd, req, uintptr(arg))
		if errno != 0 {
			ioctlErr = errno
		}
	}); err != nil {
		return err
	}
	return ioctlErr
}
