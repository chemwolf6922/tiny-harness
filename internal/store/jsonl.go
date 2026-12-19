//go:build linux

// Package store owns the harness's private session journals and frozen images.
package store

import (
	"bufio"
	"crypto/rand"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"golang.org/x/sys/unix"
)

var ErrLocked = errors.New("harness data directory is already in use")

// ErrPersistence leaves durable intake unfinished until storage is recovered.
var ErrPersistence = errors.New("store: persistence failure")

type Message struct {
	TurnID      string           `json:"turn_id"`
	Role        string           `json:"role"`
	Model       string           `json:"model,omitempty"`
	Text        string           `json:"text,omitempty"`
	MediaRefs   []string         `json:"media_refs,omitempty"`
	ToolCalls   []ToolCall       `json:"tool_calls,omitempty"`
	ToolResults []ToolResult     `json:"tool_results,omitempty"`
	OpaqueItems []jsontext.Value `json:"opaque_items,omitempty"`
	Usage       jsontext.Value   `json:"usage,omitzero"`
	// Unanchored marks active replies whose original input was compacted.
	// Keep their exact output usage, but do not reuse the old input count.
	Unanchored bool `json:"-"`
}

type ToolCall struct {
	CallID    string `json:"call_id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type ToolResult struct {
	CallID string `json:"call_id"`
	Output string `json:"output"`
}

type recordHeader struct {
	Type string `json:"type"`
	Seq  uint64 `json:"seq"`
	TS   int64  `json:"ts"`
}

type Record struct {
	recordHeader
	Message
	Checkpoint *Checkpoint `json:"-"`
}

func (m Message) valid() bool {
	if m.TurnID == "" || (m.Usage != nil && m.Usage.Kind() != '{') {
		return false
	}
	switch m.Role {
	case "user":
		return len(m.ToolCalls) == 0 && len(m.OpaqueItems) == 0 && len(m.ToolResults) == 0
	case "tool":
		if len(m.ToolCalls) != 0 || len(m.OpaqueItems) != 0 || len(m.ToolResults) == 0 {
			return false
		}
		for _, result := range m.ToolResults {
			if result.CallID == "" {
				return false
			}
		}
	case "assistant":
		if m.Model == "" || len(m.ToolResults) != 0 {
			return false
		}
		for _, call := range m.ToolCalls {
			if call.CallID == "" || call.Name == "" {
				return false
			}
		}
		for _, item := range m.OpaqueItems {
			if item.Kind() != '{' {
				return false
			}
		}
	default:
		return false
	}
	return true
}

type Store struct {
	mu       sync.RWMutex // Close waits for in-flight file operations.
	lock     *os.File
	dir      *os.File
	journals sync.Map // chat ID -> *journal
	media    *os.File
	mediaMu  sync.Mutex // Serializes publication through the one staging file.
}

type journal struct {
	mu sync.Mutex
	position
	round     ToolRound
	inbox     inbox
	err       error
	completed uint64
	through   uint64
}

type position struct {
	seq  uint64
	size int64
}

// Open takes the writer lock before inspecting or repairing any journals.
func Open(dir string) (*Store, error) {
	data, err := os.OpenFile(dir, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, errors.New("cannot open harness data directory")
	}
	defer data.Close()
	lock, _, err := openRegular(data, ".harness.lock", os.O_RDWR|os.O_CREATE)
	if err != nil {
		return nil, fmt.Errorf("open harness lock: %w", err)
	}
	s := &Store{lock: lock}
	if err := s.init(data); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) init(data *os.File) error {
	if err := unix.Flock(int(s.lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) {
			return ErrLocked
		}
		return fmt.Errorf("lock harness data directory: %w", err)
	}
	for _, name := range []string{"sessions", "media"} {
		if err := unix.Mkdirat(int(data.Fd()), name, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
			return fmt.Errorf("create %s directory: %w", name, err)
		}
	}
	if err := probeAndSync(data); err != nil {
		return fmt.Errorf("check harness data directory: %w", err)
	}
	if err := s.openMedia(data); err != nil {
		return fmt.Errorf("check media directory: %w", err)
	}
	dir, err := openAt(data, "sessions", os.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return fmt.Errorf("open sessions directory: %w", err)
	}
	s.dir = dir
	// A previous writer may have crashed between syncing a new journal and
	// syncing its directory entry. Make recovered names durable before use.
	if err := probeAndSync(dir); err != nil {
		return fmt.Errorf("check sessions directory: %w", err)
	}
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return errors.New("cannot list session journals")
	}
	for _, name := range names {
		chatID, ok := strings.CutSuffix(name, ".jsonl")
		if !ok {
			continue
		}
		if err := protocol.ValidateChatID(chatID); err != nil {
			return err
		}
		if err := s.recoverJournal(chatID); err != nil {
			return fmt.Errorf("recover session journal: %w", err)
		}
	}
	return nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lock == nil {
		return nil
	}
	var err error
	if s.dir != nil {
		err = s.dir.Close()
	}
	if s.media != nil {
		err = errors.Join(err, s.media.Close())
	}
	err = errors.Join(err, s.lock.Close())
	s.lock = nil
	return err
}

// All names are single components relative to a pinned directory.
func openAt(dir *os.File, name string, flags int) (*os.File, error) {
	fd, err := unix.Openat(int(dir.Fd()), name, flags|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0o600)
	runtime.KeepAlive(dir)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func probeAndSync(dir *os.File) error {
	name := ".startup-" + rand.Text()
	probe, err := openAt(dir, name, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		return fmt.Errorf("create write probe: %w", err)
	}
	if err := errors.Join(probe.Close(), unix.Unlinkat(int(dir.Fd()), name, 0)); err != nil {
		return fmt.Errorf("clean up write probe: %w", err)
	}
	return dir.Sync()
}

func openRegular(dir *os.File, name string, flags int) (*os.File, int64, error) {
	file, err := openAt(dir, name, flags)
	if err != nil {
		return nil, 0, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 ||
		info.Sys().(*syscall.Stat_t).Nlink != 1 {
		file.Close()
		return nil, 0, errors.New("expected a private regular file")
	}
	return file, info.Size(), nil
}

func (s *Store) recoverJournal(chatID string) error {
	file, size, err := openRegular(s.dir, chatID+".jsonl", os.O_RDWR)
	if err != nil {
		return err
	}
	defer file.Close()
	j := new(journal)
	pos, err := scan(file, chatID, &j.inbox, func(rec Record) error {
		if rec.Checkpoint != nil {
			if j.round.Pending() {
				return errors.New("compaction interrupts a tool round")
			}
			j.through = rec.Checkpoint.ThroughSeq
			return nil
		}
		if rec.Role == "assistant" && len(rec.ToolCalls) == 0 {
			j.completed = rec.Seq
		}
		return j.round.Add(rec.Message)
	})
	if err != nil {
		return err
	}
	if pos.size < size {
		if err := file.Truncate(pos.size); err != nil {
			return errors.New("cannot trim incomplete journal record")
		}
	}
	if err := file.Sync(); err != nil {
		return errors.New("cannot sync recovered journal")
	}
	j.position = pos
	s.journals.Store(chatID, j)
	if j.round.Pending() {
		// The command may already have run. Close the round without retrying it.
		_, err = s.Append(chatID, j.round.interrupted())
	}
	return err
}

func scan(r io.Reader, chatID string, inbox *inbox, visit func(Record) error) (position, error) {
	reader := bufio.NewReader(r)
	var pos position
	var completed, through uint64
	for {
		line, err := reader.ReadBytes('\n')
		if err == io.EOF {
			// Only a newline commits a record. Leave any torn tail out of pos.
			return pos, nil
		}
		if err != nil {
			return position{}, fmt.Errorf("read journal: %w", err)
		}
		var h recordHeader
		if json.Unmarshal(line, &h) != nil || h.Seq != pos.seq+1 || h.TS <= 0 {
			return position{}, fmt.Errorf("invalid journal record at byte %d", pos.size)
		}
		switch h.Type {
		case "message":
			var rec Record
			if json.Unmarshal(line, &rec, json.RejectUnknownMembers(true)) != nil || !rec.Message.valid() {
				return position{}, fmt.Errorf("invalid message record at byte %d", pos.size)
			}
			if err := visit(rec); err != nil {
				return position{}, err
			}
			if rec.Role == "assistant" && len(rec.ToolCalls) == 0 {
				completed = rec.Seq
			}
		case "compaction":
			var rec checkpointRecord
			if json.Unmarshal(line, &rec, json.RejectUnknownMembers(true)) != nil ||
				!rec.Checkpoint.valid() || rec.ThroughSeq != completed || rec.ThroughSeq <= through {
				return position{}, fmt.Errorf("invalid compaction record at byte %d", pos.size)
			}
			through = rec.ThroughSeq
			if err := visit(Record{recordHeader: h, Checkpoint: &rec.Checkpoint}); err != nil {
				return position{}, err
			}
		case "turn_intake":
			// Intake is validated on append and recovery, never model input.
			if inbox != nil {
				var rec intakeRecord
				if json.Unmarshal(line, &rec, json.RejectUnknownMembers(true)) != nil || !rec.valid(chatID) {
					return position{}, fmt.Errorf("invalid intake record at byte %d", pos.size)
				}
				if err := inbox.check(rec); err != nil {
					return position{}, fmt.Errorf("invalid intake at byte %d: %w", pos.size, err)
				}
				inbox.commit(rec)
			}
		default:
			return position{}, fmt.Errorf("unknown journal record at byte %d", pos.size)
		}
		pos.seq = h.Seq
		pos.size += int64(len(line))
	}
}

func (s *Store) journal(chatID string) (*journal, error) {
	if s.lock == nil {
		return nil, os.ErrClosed
	}
	if err := protocol.ValidateChatID(chatID); err != nil {
		return nil, err
	}
	value, _ := s.journals.LoadOrStore(chatID, &journal{})
	return value.(*journal), nil
}

func (j *journal) open(dir *os.File, chatID string, flags int) (*os.File, error) {
	file, size, err := openRegular(dir, chatID+".jsonl", flags)
	if err != nil {
		return nil, fmt.Errorf("open session journal: %w", err)
	}
	if size != j.size {
		file.Close()
		return nil, errors.New("session journal size changed")
	}
	return file, nil
}

// Append assigns the next chat-local sequence number and syncs the record
// before returning it. An uncertain write blocks further use until recovery.
func (s *Store) Append(chatID string, msg Message) (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, err := s.journal(chatID)
	if err != nil {
		return 0, err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return 0, j.err
	}
	if !msg.valid() {
		return 0, errors.New("invalid session message")
	}
	// An invalid batch or failed append must not consume any pending calls.
	next := j.round
	next.pending = maps.Clone(next.pending)
	if err := next.Add(msg); err != nil {
		return 0, err
	}
	rec := Record{recordHeader: j.header("message"), Message: msg}
	if err := j.write(s.dir, chatID, rec); err != nil {
		return 0, err
	}
	j.round = next
	if msg.Role == "assistant" && len(msg.ToolCalls) == 0 {
		j.completed = j.seq
	}
	return j.seq, nil
}

func (j *journal) header(kind string) recordHeader {
	return recordHeader{Type: kind, Seq: j.seq + 1, TS: time.Now().Unix()}
}

func (j *journal) write(dir *os.File, chatID string, rec any) error {
	line, err := json.Marshal(rec, jsontext.PreserveRawStrings(true))
	if err != nil {
		return errors.New("cannot encode journal record")
	}
	line = append(line, '\n')
	flags := os.O_WRONLY | os.O_APPEND
	if j.size == 0 {
		flags |= os.O_CREATE
	}
	file, err := j.open(dir, chatID, flags)
	if err != nil {
		return err
	}
	if _, err = file.Write(line); err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err == nil && j.size == 0 {
		err = dir.Sync()
	}
	if err != nil {
		j.err = fmt.Errorf("persist session journal: %w", err)
		return j.err
	}
	j.seq++
	j.size += int64(len(line))
	return nil
}

func (s *Store) snapshot(chatID string) (*os.File, position, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, err := s.journal(chatID)
	if err != nil {
		return nil, position{}, err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil || j.size == 0 {
		return nil, position{}, j.err
	}
	file, err := j.open(s.dir, chatID, os.O_RDONLY)
	return file, j.position, err
}

// Replay streams only model messages from a fixed journal prefix. Intake
// records share the sequence but are never part of the conversation.
func (s *Store) Replay(chatID string, visit func(Record) error) error {
	return s.replay(chatID, func(rec Record) error {
		if rec.Checkpoint != nil {
			return nil
		}
		return visit(rec)
	})
}

func (s *Store) replay(chatID string, visit func(Record) error) error {
	file, end, err := s.snapshot(chatID)
	if err != nil || file == nil {
		return err
	}
	defer file.Close()
	pos, err := scan(io.NewSectionReader(file, 0, end.size), chatID, nil, visit)
	if err != nil {
		return err
	}
	if pos != end {
		return errors.New("incomplete session journal")
	}
	return nil
}
