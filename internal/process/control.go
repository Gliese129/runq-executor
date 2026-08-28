package process

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type Controller interface {
	Alive(pid int, expectedStart time.Time) bool
	StopGroup(pid int) error
	ContinueGroup(pid int) error
	TerminateGroup(pid int) error
	KillGroup(pid int) error
	DiskFree(path string) (int64, error)
}

type UnixController struct{}

func (UnixController) Alive(pid int, expectedStart time.Time) bool {
	if pid <= 0 {
		return false
	}
	proc, err := os.FindProcess(pid)
	if err != nil || proc.Signal(syscall.Signal(0)) != nil {
		return false
	}
	if expectedStart.IsZero() {
		return true
	}
	actual, err := linuxProcessStart(pid)
	if err != nil {
		return true
	}
	delta := actual.Sub(expectedStart)
	return delta >= -10*time.Second && delta <= 10*time.Second
}

func (UnixController) StopGroup(pid int) error {
	return signalGroup(pid, syscall.SIGSTOP)
}

func (UnixController) ContinueGroup(pid int) error {
	return signalGroup(pid, syscall.SIGCONT)
}

func (UnixController) TerminateGroup(pid int) error {
	return signalGroup(pid, syscall.SIGTERM)
}

func (UnixController) KillGroup(pid int) error {
	return signalGroup(pid, syscall.SIGKILL)
}

func signalGroup(pid int, signal syscall.Signal) error {
	if pid <= 0 {
		return fmt.Errorf("invalid pid %d", pid)
	}
	pgid, err := syscall.Getpgid(pid)
	if err != nil {
		return fmt.Errorf("get process group for pid %d: %w", pid, err)
	}
	if err := syscall.Kill(-pgid, signal); err != nil {
		return fmt.Errorf("signal process group %d with %s: %w", pgid, signal, err)
	}
	return nil
}

func (UnixController) DiskFree(path string) (int64, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return 0, fmt.Errorf("stat filesystem %s: %w", path, err)
	}
	return int64(stat.Bavail) * int64(stat.Bsize), nil
}

func linuxProcessStart(pid int) (time.Time, error) {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return time.Time{}, err
	}
	line := string(stat)
	end := strings.LastIndex(line, ")")
	if end < 0 || end+2 >= len(line) {
		return time.Time{}, errors.New("malformed process stat")
	}
	fields := strings.Fields(line[end+2:])
	if len(fields) < 20 {
		return time.Time{}, errors.New("short process stat")
	}
	ticks, err := strconv.ParseInt(fields[19], 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	boot, err := linuxBootTime()
	if err != nil {
		return time.Time{}, err
	}
	const ticksPerSecond = int64(100)
	return time.Unix(boot+ticks/ticksPerSecond, (ticks%ticksPerSecond)*(int64(time.Second)/ticksPerSecond)), nil
}

func linuxBootTime() (int64, error) {
	file, err := os.Open("/proc/stat")
	if err != nil {
		return 0, err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 2 && fields[0] == "btime" {
			return strconv.ParseInt(fields[1], 10, 64)
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, err
	}
	return 0, errors.New("boot time not found")
}
