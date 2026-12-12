package symbol

import (
	"bufio"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// readCopy loads the disk copy at path and returns it with the time it was
// saved.
func readCopy(path string) (*List, time.Time, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, time.Time{}, err
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, time.Time{}, err
	}
	l := NewList(strings.Split(string(data), "\n")) // the symbols share data's memory
	if l.Len() == 0 {
		return nil, time.Time{}, errors.New(filepath.Base(path) + " holds no symbols")
	}
	return l, info.ModTime(), nil
}

// writeCopy saves l to path, one symbol per line. It writes path.tmp, syncs
// it and renames it over path, so a crash leaves the old copy or the new
// one, never half of one.
func writeCopy(path string, l *List) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	for _, e := range l.entries {
		_, _ = w.WriteString(e.exact) // a failed write fails the Flush too
		_ = w.WriteByte('\n')
	}
	err = w.Flush()
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}
