package resource

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type GPUState struct {
	Index     int    `json:"index"`
	Name      string `json:"name"`
	MemTotal  int    `json:"mem_total"`
	MemFree   int    `json:"mem_free"`
	UtilPct   int    `json:"util_pct"`
	AttemptID string `json:"attempt_id,omitempty"`
}

type Info struct {
	Index   int
	Name    string
	MemFree int
	MemUsed int
	UtilPct int
}

type Allocator interface {
	Allocate(n int, attemptID string) ([]int, error)
	Reserve(indices []int, attemptID string) error
	Release(attemptID string)
	Status() []GPUState
	FreeCount() int
	TotalCount() int
}

type Pool struct {
	mu   sync.Mutex
	gpus map[int]*GPUState
}

func New(infos []Info) *Pool {
	p := &Pool{gpus: make(map[int]*GPUState, len(infos))}
	for _, info := range infos {
		p.gpus[info.Index] = &GPUState{Index: info.Index, Name: info.Name, MemTotal: info.MemFree + info.MemUsed, MemFree: info.MemFree, UtilPct: info.UtilPct}
	}
	return p
}

func Detect(ctx context.Context) ([]Info, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "nvidia-smi", "--query-gpu=index,name,memory.free,memory.used,utilization.gpu", "--format=csv,noheader,nounits").Output()
	if err != nil {
		return nil, fmt.Errorf("nvidia-smi: %w", err)
	}
	return Parse(string(out))
}

func Parse(output string) ([]Info, error) {
	r := csv.NewReader(strings.NewReader(strings.TrimSpace(output)))
	r.TrimLeadingSpace = true
	var infos []Info
	for {
		record, err := r.Read()
		if err == io.EOF {
			return infos, nil
		}
		if err != nil {
			return nil, fmt.Errorf("parse nvidia-smi output: %w", err)
		}
		if len(record) == 1 && strings.TrimSpace(record[0]) == "" {
			continue
		}
		if len(record) != 5 {
			return nil, fmt.Errorf("parse nvidia-smi output: expected 5 fields, got %d", len(record))
		}
		values := make([]int, 4)
		for i, source := range []string{record[0], record[2], record[3], record[4]} {
			values[i], err = strconv.Atoi(strings.TrimSpace(source))
			if err != nil {
				return nil, fmt.Errorf("parse nvidia-smi integer %q: %w", source, err)
			}
		}
		infos = append(infos, Info{Index: values[0], Name: strings.TrimSpace(record[1]), MemFree: values[1], MemUsed: values[2], UtilPct: values[3]})
	}
}

func (p *Pool) Allocate(n int, attemptID string) ([]int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if n < 0 {
		return nil, fmt.Errorf("negative GPU request %d", n)
	}
	indices := p.sortedLocked()
	free := make([]int, 0, len(indices))
	for _, idx := range indices {
		if p.gpus[idx].AttemptID == "" {
			free = append(free, idx)
		}
	}
	if len(free) < n {
		return nil, fmt.Errorf("not enough free GPUs: requested %d, available %d", n, len(free))
	}
	allocated := append([]int(nil), free[:n]...)
	for _, idx := range allocated {
		p.gpus[idx].AttemptID = attemptID
	}
	return allocated, nil
}

func (p *Pool) Reserve(indices []int, attemptID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, idx := range indices {
		gpu, ok := p.gpus[idx]
		if !ok {
			return fmt.Errorf("GPU %d does not exist", idx)
		}
		if gpu.AttemptID != "" && gpu.AttemptID != attemptID {
			return fmt.Errorf("GPU %d is owned by %s", idx, gpu.AttemptID)
		}
	}
	for _, idx := range indices {
		p.gpus[idx].AttemptID = attemptID
	}
	return nil
}

func (p *Pool) Release(attemptID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, gpu := range p.gpus {
		if gpu.AttemptID == attemptID {
			gpu.AttemptID = ""
		}
	}
}

func (p *Pool) Status() []GPUState {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]GPUState, 0, len(p.gpus))
	for _, gpu := range p.gpus {
		out = append(out, *gpu)
	}
	slices.SortFunc(out, func(a, b GPUState) int { return a.Index - b.Index })
	return out
}

func (p *Pool) FreeCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, gpu := range p.gpus {
		if gpu.AttemptID == "" {
			n++
		}
	}
	return n
}

func (p *Pool) TotalCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.gpus)
}

func (p *Pool) sortedLocked() []int {
	indices := make([]int, 0, len(p.gpus))
	for idx := range p.gpus {
		indices = append(indices, idx)
	}
	slices.Sort(indices)
	return indices
}

type Mock struct{ *Pool }

func NewMock(count int) *Mock {
	infos := make([]Info, count)
	for i := range infos {
		infos[i] = Info{Index: i, Name: "MockGPU", MemFree: 80_000}
	}
	return &Mock{Pool: New(infos)}
}
