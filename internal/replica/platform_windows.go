package replica

import (
	"errors"
	"os"
	"syscall"
)

func lockStore(path string) (*os.File, error) {
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	handle, err := syscall.CreateFile(name, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
		syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(handle), path), nil
}

// Windows supports local fixture testing. Linux is the deployment platform.
func syncDir(string) error { return nil }

func cloneImage(_, _ *os.File) error {
	return errors.New("reflink staging requires Linux")
}
