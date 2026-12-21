package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// FilePersister keeps the Raft state and snapshot in one file in a
// directory, so a server survives a real process crash or power loss.
//
// The file is:
//
//	"FLOTRAFT" magic, uint32 version,
//	uint64 Raft state length, Raft state,
//	uint64 snapshot length, snapshot,
//	uint32 CRC-32C of everything before it
//
// Save writes a new file next to the old one, fsyncs it, renames it over the
// old one and fsyncs the directory. Only after all four does Save return,
// and Raft replies to an RPC only after Save returns, so a vote or a log
// entry is never acknowledged before it is on disk. A crash at any moment
// leaves the old file or the new one, never a mix, and the checksum catches
// a file damaged some other way.
type FilePersister struct {
	dir string

	mu        sync.Mutex
	raftState []byte
	snapshot  []byte
	closed    bool

	// syncFile and syncDir are the fsync calls, replaceable in tests to
	// simulate a disk that fails.
	syncFile func(*os.File) error
	syncDir  func(string) error
}

const (
	stateFileName = "raft.state"
	stateMagic    = "FLOTRAFT"
	stateVersion  = 1
	tempPrefix    = ".raft.state.tmp-"
)

// ErrCorruptState is returned when the state file exists but fails its
// checks. Starting with empty state instead would be unsafe: the server
// could vote twice in a term it already voted in, so a human has to look.
var ErrCorruptState = errors.New("raft: corrupt state file")

// ErrClosed is returned by Save after Close.
var ErrClosed = errors.New("raft: persister is closed")

// OpenFilePersister opens the state in dir, creating dir if needed. A
// missing state file means a new server with empty state. Leftover
// temporary files from a crash during Save are removed.
func OpenFilePersister(dir string) (*FilePersister, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), tempPrefix) {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
				return nil, err
			}
		}
	}
	p := &FilePersister{dir: dir, syncFile: (*os.File).Sync, syncDir: syncDir}
	data, err := os.ReadFile(filepath.Join(dir, stateFileName))
	if errors.Is(err, os.ErrNotExist) {
		return p, nil
	}
	if err != nil {
		return nil, err
	}
	if p.raftState, p.snapshot, err = decodeStateFile(data); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Join(dir, stateFileName), err)
	}
	return p, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

func encodeStateFile(raftState, snapshot []byte) []byte {
	buf := make([]byte, 0, len(stateMagic)+4+8+len(raftState)+8+len(snapshot)+4)
	buf = append(buf, stateMagic...)
	buf = binary.LittleEndian.AppendUint32(buf, stateVersion)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(raftState)))
	buf = append(buf, raftState...)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(snapshot)))
	buf = append(buf, snapshot...)
	return binary.LittleEndian.AppendUint32(buf, crc32.Checksum(buf, castagnoli))
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func decodeStateFile(data []byte) (raftState, snapshot []byte, err error) {
	const fixed = len(stateMagic) + 4 + 8 + 8 + 4
	if len(data) < fixed {
		return nil, nil, fmt.Errorf("%w: %d bytes is too short", ErrCorruptState, len(data))
	}
	body, sum := data[:len(data)-4], binary.LittleEndian.Uint32(data[len(data)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return nil, nil, fmt.Errorf("%w: checksum mismatch", ErrCorruptState)
	}
	if string(body[:len(stateMagic)]) != stateMagic {
		return nil, nil, fmt.Errorf("%w: wrong magic", ErrCorruptState)
	}
	rest := body[len(stateMagic):]
	if v := binary.LittleEndian.Uint32(rest); v != stateVersion {
		return nil, nil, fmt.Errorf("%w: version %d, this build reads %d", ErrCorruptState, v, stateVersion)
	}
	rest = rest[4:]
	take := func() ([]byte, bool) {
		if len(rest) < 8 {
			return nil, false
		}
		n := binary.LittleEndian.Uint64(rest)
		rest = rest[8:]
		if n > uint64(len(rest)) {
			return nil, false
		}
		b := rest[:n:n]
		rest = rest[n:]
		return b, true
	}
	raftState, ok1 := take()
	snapshot, ok2 := take()
	if !ok1 || !ok2 || len(rest) != 0 {
		return nil, nil, fmt.Errorf("%w: lengths don't match the file size", ErrCorruptState)
	}
	return clone(raftState), clone(snapshot), nil
}

// Save makes raftState and snapshot durable, then returns.
func (p *FilePersister) Save(raftState, snapshot []byte) (err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrClosed
	}
	tmp, err := os.CreateTemp(p.dir, tempPrefix+"*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}
	}()
	if _, err = tmp.Write(encodeStateFile(raftState, snapshot)); err != nil {
		return err
	}
	if err = p.syncFile(tmp); err != nil {
		return fmt.Errorf("raft: fsync state: %w", err)
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), filepath.Join(p.dir, stateFileName)); err != nil {
		return err
	}
	if err = p.syncDir(p.dir); err != nil {
		// The new file is in place but the rename may not survive a power
		// cut, so the caller must not act as if it were saved.
		return fmt.Errorf("raft: fsync state directory: %w", err)
	}
	p.raftState = clone(raftState)
	p.snapshot = clone(snapshot)
	return nil
}

// ReadRaftState returns a copy of the saved Raft state, or nil.
func (p *FilePersister) ReadRaftState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return clone(p.raftState)
}

// ReadSnapshot returns a copy of the saved snapshot, or nil.
func (p *FilePersister) ReadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return clone(p.snapshot)
}

// RaftStateSize reports the size of the saved Raft state.
func (p *FilePersister) RaftStateSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.raftState)
}

// Close stops further saves. It waits for a Save in progress to finish,
// which is how tests model a process that dies right after a write.
func (p *FilePersister) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	return nil
}
