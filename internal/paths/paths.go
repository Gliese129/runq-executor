package paths

import (
	"fmt"
	"os"
	"path/filepath"
)

type Paths struct {
	DataDir    string
	DBPath     string
	SocketPath string
	PIDPath    string
	LogDir     string
}

func Resolve() (Paths, error) {
	dataDir := os.Getenv("RUNQD_DATA_DIR")
	if dataDir == "" {
		if os.Geteuid() == 0 {
			dataDir = "/var/lib/runqd"
		} else {
			home, err := os.UserHomeDir()
			if err != nil {
				return Paths{}, fmt.Errorf("resolve home directory: %w", err)
			}
			dataDir = filepath.Join(home, ".local", "share", "runqd")
		}
	}
	dataDir, err := filepath.Abs(dataDir)
	if err != nil {
		return Paths{}, fmt.Errorf("resolve data directory: %w", err)
	}
	p := FromDataDir(filepath.Clean(dataDir))
	if socket := os.Getenv("RUNQD_SOCKET"); socket != "" {
		p.SocketPath, err = filepath.Abs(socket)
		if err != nil {
			return Paths{}, fmt.Errorf("resolve socket path: %w", err)
		}
		p.SocketPath = filepath.Clean(p.SocketPath)
	}
	return p, nil
}

func FromDataDir(dataDir string) Paths {
	return Paths{
		DataDir:    dataDir,
		DBPath:     filepath.Join(dataDir, "runqd.db"),
		SocketPath: filepath.Join(dataDir, "runqd.sock"),
		PIDPath:    filepath.Join(dataDir, "runqd.pid"),
		LogDir:     filepath.Join(dataDir, "logs"),
	}
}
