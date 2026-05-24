package consensus

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/vmihailenco/msgpack/v5"
	"sleepy-hotstuff/src/communication/sender"
	"sleepy-hotstuff/src/config"
	"sleepy-hotstuff/src/cryptolib"
	"sleepy-hotstuff/src/db"
	"sleepy-hotstuff/src/message"
	"sleepy-hotstuff/src/utils"
)

// PBFT wire types and persisted state.

type PBFTMessageType int

const (
	PBFTClientRequest PBFTMessageType = iota + 1
	PBFTPrePrepare
	PBFTPrepare
	PBFTCommit
	PBFTCheckpoint
	PBFTViewChange
	PBFTNewView
	PBFTStateTransferRequest
	PBFTStateTransferResponse
)

const (
	pbftBroadcastTarget   int64 = -1
	pbftPersistedStateKey       = "pbftState"
)

const (
	PBFTClientReplyProtocol  = "PBFT"
	PBFTClientReplyCommitted = "committed"

	PBFTApplicationResultCommitted = "committed"

	pbftExecutionLogWindow = 10
)

type PBFTOptions struct {
	ID                 int64
	NumReplicas        int
	Faults             int
	MaxBatchSize       int
	CheckpointInterval int
	WatermarkWindow    int
	RequestTimeout     time.Duration
	EvalMode           int
	EnablePersistence  bool
}

// PBFTStateSnapshot is the repository's state-transfer payload. It carries the
// executed batch history so the benchmark payment state can be rebuilt locally.
type PBFTStateSnapshot struct {
	ExecutedSeq     int
	ExecutedBatches [][][]byte
}

// PBFTApplicationResult is the deterministic application receipt returned to
// clients in this benchmark harness. The consensus log remains the source of
// ordering truth; this result binds the reply to the executed client operation.
type PBFTApplicationResult struct {
	Status          string
	RequestDigest   []byte
	ClientID        int64
	Timestamp       int64
	OperationDigest []byte
	HasTransaction  bool
	Transaction     message.Transaction
}

type PBFTMessage struct {
	Type          PBFTMessageType
	View          int
	Seq           int
	Digest        []byte
	StateDigest   []byte
	StateSnapshot PBFTStateSnapshot
	Batch         [][]byte
	Source        int64
	Noop          bool

	CheckpointProof   PBFTCheckpointProof
	Prepared          []PBFTPreparedProof
	SignedViewChanges []PBFTSignedMessage
	PrePrepares       []PBFTMessage
}

type PBFTSignedMessage struct {
	Message PBFTMessage
	Signed  message.MessageWithSignature
}

type PBFTOutbound struct {
	Target  int64
	Message PBFTMessage
}

type PBFTLogEntry struct {
	View                    int
	Seq                     int
	Digest                  []byte
	Batch                   [][]byte
	PrePrepare              *PBFTMessage
	PrePrepareSigned        *PBFTSignedMessage
	PrePrepareNewViewSigned *PBFTSignedMessage
	PreparesSigned          map[int64]PBFTSignedMessage
	CommitsSigned           map[int64]PBFTSignedMessage
	Prepared                bool
	Committed               bool
	Executed                bool
}

type PBFTCheckpointProof struct {
	Seq            int
	StateDigest    []byte
	SignedMessages []PBFTSignedMessage
}

type PBFTPreparedProof struct {
	View             int
	Seq              int
	Digest           []byte
	Batch            [][]byte
	Noop             bool
	PrePrepareSigned PBFTSignedMessage
	NewViewSigned    PBFTSignedMessage
	SignedPrepares   []PBFTSignedMessage
}

type PBFTPersistentState struct {
	View                   int
	NextSeq                int
	LowWatermark           int
	HighWatermark          int
	StableSeq              int
	StableDigest           []byte
	StateDigest            []byte
	ExecutedSeq            int
	ExecutedBatches        [][][]byte
	Pending                [][]byte
	PendingDigests         map[string]bool
	PendingClientDigests   map[string]bool
	PendingSince           int64
	InViewChange           bool
	ViewChangeTimeoutNanos int64
	Log                    []PBFTPersistentLogEntry
	OrphanPreparesSigned   []PBFTPersistentDigestSignedMessages
	OrphanCommitsSigned    []PBFTPersistentDigestSignedMessages
	CheckpointsSigned      []PBFTPersistentCheckpointSignedMessages
	CheckpointSnapshots    []PBFTPersistentCheckpointSnapshot
	ViewChangesSigned      []PBFTPersistentViewSignedMessages
	SentNewViews           []int
	PendingNewView         *PBFTMessage
	PendingNewViewSigned   *PBFTSignedMessage
	PendingCheckpointProof PBFTCheckpointProof
	ExecutedClientReplies  map[string]message.ClientReply
	ClientLastTimestamp    map[int64]int64
}

type PBFTPersistentLogEntry struct {
	View  int
	Seq   int
	Entry PBFTLogEntry
}

type PBFTPersistentDigestSignedMessages struct {
	View     int
	Seq      int
	Digest   []byte
	Messages map[int64]PBFTSignedMessage
}

type PBFTPersistentCheckpointSignedMessages struct {
	Seq         int
	StateDigest []byte
	Messages    map[int64]PBFTSignedMessage
}

type PBFTPersistentCheckpointSnapshot struct {
	Seq         int
	StateDigest []byte
	Snapshot    PBFTStateSnapshot
}

type PBFTPersistentViewSignedMessages struct {
	View     int
	Messages map[int64]PBFTSignedMessage
}

func (s *PBFTPersistentState) Serialize() ([]byte, error) {
	return msgpack.Marshal(s)
}

func (s *PBFTPersistentState) Deserialize(input []byte) error {
	return msgpack.Unmarshal(input, s)
}

type pbftLogKey struct {
	view int
	seq  int
}

type pbftDigestLogKey struct {
	view   int
	seq    int
	digest string
}

type pbftCheckpointKey struct {
	seq    int
	digest string
}

type PBFTReplica struct {
	mu sync.Mutex

	id                 int64
	n                  int
	f                  int
	view               int
	nextSeq            int
	maxBatchSize       int
	checkpointInterval int
	watermarkWindow    int
	lowWatermark       int
	highWatermark      int
	requestTimeout     time.Duration
	viewChangeTimeout  time.Duration
	evalMode           int
	inViewChange       bool

	pending              [][]byte
	pendingDigests       map[string]bool
	pendingClientDigests map[string]bool
	pendingSince         int64

	log                    map[pbftLogKey]*PBFTLogEntry
	committedBySeq         map[int]*PBFTLogEntry
	orphanPreparesSigned   map[pbftDigestLogKey]map[int64]PBFTSignedMessage
	orphanCommitsSigned    map[pbftDigestLogKey]map[int64]PBFTSignedMessage
	checkpointsSigned      map[pbftCheckpointKey]map[int64]PBFTSignedMessage
	checkpointSnapshots    map[pbftCheckpointKey]PBFTStateSnapshot
	viewChangesSigned      map[int]map[int64]PBFTSignedMessage
	sentNewView            map[int]bool
	pendingNewView         *PBFTMessage
	pendingNewViewSigned   *PBFTSignedMessage
	pendingCheckpointProof PBFTCheckpointProof

	executedClientReplies map[string]message.ClientReply
	clientLastTimestamp   map[int64]int64

	executedSeq     int
	executedBatches [][][]byte
	stateDigest     []byte
	stableSeq       int
	stableDigest    []byte

	curOPS      int
	totalOPS    int
	beginTime   int64
	genesisTime int64

	persistenceEnabled bool
}

var (
	pbftDefaultMu      sync.RWMutex
	pbftDefaultReplica *PBFTReplica
	pbftReplies        = newPBFTClientReplyRegistry()
)

type pbftClientReplyRegistry struct {
	mu      sync.Mutex
	waiters map[string][]chan message.ClientReply
	replies map[string]message.ClientReply
}

type pbftExecutionLogTX struct {
	ID        int64
	TX        message.Transaction
	Timestamp int64
}

type pbftExecutionLogBlock struct {
	View   int
	Height int
	TXS    []pbftExecutionLogTX
}

// Replica construction and persistence.

func NewPBFTReplica(opts PBFTOptions) *PBFTReplica {
	if opts.NumReplicas <= 0 {
		opts.NumReplicas = 1
	}
	if opts.Faults == 0 && opts.NumReplicas > 1 {
		opts.Faults = (opts.NumReplicas - 1) / 3
	}
	if opts.MaxBatchSize <= 0 {
		opts.MaxBatchSize = 1
	}
	if opts.CheckpointInterval <= 0 {
		opts.CheckpointInterval = 100
	}
	if opts.WatermarkWindow <= 0 {
		opts.WatermarkWindow = 200
	}
	if opts.RequestTimeout <= 0 {
		opts.RequestTimeout = 5 * time.Second
	}
	now := utils.MakeTimestamp()
	genesisDigest := pbftGenesisDigest()
	return &PBFTReplica{
		id:                    opts.ID,
		n:                     opts.NumReplicas,
		f:                     opts.Faults,
		nextSeq:               1,
		maxBatchSize:          opts.MaxBatchSize,
		checkpointInterval:    opts.CheckpointInterval,
		watermarkWindow:       opts.WatermarkWindow,
		highWatermark:         opts.WatermarkWindow,
		requestTimeout:        opts.RequestTimeout,
		viewChangeTimeout:     opts.RequestTimeout,
		evalMode:              opts.EvalMode,
		pendingDigests:        make(map[string]bool),
		pendingClientDigests:  make(map[string]bool),
		log:                   make(map[pbftLogKey]*PBFTLogEntry),
		committedBySeq:        make(map[int]*PBFTLogEntry),
		orphanPreparesSigned:  make(map[pbftDigestLogKey]map[int64]PBFTSignedMessage),
		orphanCommitsSigned:   make(map[pbftDigestLogKey]map[int64]PBFTSignedMessage),
		checkpointsSigned:     make(map[pbftCheckpointKey]map[int64]PBFTSignedMessage),
		checkpointSnapshots:   make(map[pbftCheckpointKey]PBFTStateSnapshot),
		viewChangesSigned:     make(map[int]map[int64]PBFTSignedMessage),
		sentNewView:           make(map[int]bool),
		executedClientReplies: make(map[string]message.ClientReply),
		clientLastTimestamp:   make(map[int64]int64),
		stateDigest:           append([]byte(nil), genesisDigest...),
		stableDigest:          append([]byte(nil), genesisDigest...),
		beginTime:             now,
		genesisTime:           now,
		persistenceEnabled:    opts.EnablePersistence,
	}
}

func InitPBFT(opts PBFTOptions) error {
	if opts.NumReplicas == 0 {
		return errors.New("PBFT requires at least one replica")
	}
	if opts.NumReplicas < 3*opts.Faults+1 {
		return fmt.Errorf("PBFT requires n >= 3f+1, got n=%d f=%d", opts.NumReplicas, opts.Faults)
	}
	r := NewPBFTReplica(opts)
	if opts.EnablePersistence {
		var state PBFTPersistentState
		if err := db.RecoverValue(pbftPersistedStateKey, &state); err == nil {
			if err := r.RestorePersistedState(state); err != nil {
				return fmt.Errorf("PBFT persisted state is invalid: %w", err)
			}
			log.Printf("recovered PBFT state at view=%d executed=%d stable=%d", state.View, state.ExecutedSeq, state.StableSeq)
		} else {
			log.Printf("no reusable PBFT persisted state: %v", err)
			r.PersistState()
		}
	}
	pbftDefaultMu.Lock()
	pbftDefaultReplica = r
	pbftDefaultMu.Unlock()
	cryptolib.StartECDSA(opts.ID)
	log.Printf("running PBFT with n=%d f=%d primary=%d", opts.NumReplicas, opts.Faults, r.Primary(0))
	return nil
}

func DefaultPBFTReplica() *PBFTReplica {
	pbftDefaultMu.RLock()
	defer pbftDefaultMu.RUnlock()
	return pbftDefaultReplica
}

func (r *PBFTReplica) PersistState() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.persistStateLocked()
}

func (r *PBFTReplica) ExportPersistedState() PBFTPersistentState {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.exportPersistedStateLocked()
}

func (r *PBFTReplica) RestorePersistedState(state PBFTPersistentState) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.restorePersistedStateLocked(state)
}

func (r *PBFTReplica) persistStateLocked() {
	if !r.persistenceEnabled {
		return
	}
	state := r.exportPersistedStateLocked()
	db.PersistValue(pbftPersistedStateKey, &state, db.PersistCritical)
}

func (r *PBFTReplica) exportPersistedStateLocked() PBFTPersistentState {
	state := PBFTPersistentState{
		View:                   r.view,
		NextSeq:                r.nextSeq,
		LowWatermark:           r.lowWatermark,
		HighWatermark:          r.highWatermark,
		StableSeq:              r.stableSeq,
		StableDigest:           append([]byte(nil), r.stableDigest...),
		StateDigest:            append([]byte(nil), r.stateDigest...),
		ExecutedSeq:            r.executedSeq,
		ExecutedBatches:        clonePBFTBatches(r.executedBatches),
		Pending:                clonePBFTBatch(r.pending),
		PendingDigests:         clonePBFTBoolMap(r.pendingDigests),
		PendingClientDigests:   clonePBFTBoolMap(r.pendingClientDigests),
		PendingSince:           r.pendingSince,
		InViewChange:           r.inViewChange,
		ViewChangeTimeoutNanos: int64(r.viewChangeTimeout),
		SentNewViews:           pbftSortedSentViews(r.sentNewView),
		PendingCheckpointProof: clonePBFTCheckpointProof(r.pendingCheckpointProof),
		ExecutedClientReplies:  clonePBFTClientReplies(r.executedClientReplies),
		ClientLastTimestamp:    clonePBFTClientTimestamps(r.clientLastTimestamp),
	}
	if r.pendingNewView != nil {
		msg := clonePBFTMessage(*r.pendingNewView)
		state.PendingNewView = &msg
	}
	if r.pendingNewViewSigned != nil {
		signed := clonePBFTSignedMessage(*r.pendingNewViewSigned)
		state.PendingNewViewSigned = &signed
	}
	for key, entry := range r.log {
		if entry == nil {
			continue
		}
		state.Log = append(state.Log, PBFTPersistentLogEntry{View: key.view, Seq: key.seq, Entry: *clonePBFTLogEntry(entry)})
	}
	sort.Slice(state.Log, func(i, j int) bool {
		if state.Log[i].View == state.Log[j].View {
			return state.Log[i].Seq < state.Log[j].Seq
		}
		return state.Log[i].View < state.Log[j].View
	})
	state.OrphanPreparesSigned = exportPBFTDigestSignedMessages(r.orphanPreparesSigned)
	state.OrphanCommitsSigned = exportPBFTDigestSignedMessages(r.orphanCommitsSigned)
	state.CheckpointsSigned = exportPBFTCheckpointSignedMessages(r.checkpointsSigned)
	state.CheckpointSnapshots = exportPBFTCheckpointSnapshots(r.checkpointSnapshots)
	state.ViewChangesSigned = exportPBFTViewSignedMessages(r.viewChangesSigned)
	return state
}

func (r *PBFTReplica) restorePersistedStateLocked(state PBFTPersistentState) error {
	snapshot := PBFTStateSnapshot{ExecutedSeq: state.ExecutedSeq, ExecutedBatches: state.ExecutedBatches}
	stateDigest := PBFTDigestStateSnapshot(snapshot)
	if len(stateDigest) == 0 {
		return errors.New("invalid executed state snapshot")
	}
	if len(state.StateDigest) > 0 && !bytes.Equal(state.StateDigest, stateDigest) {
		return errors.New("state digest does not match executed batches")
	}
	if state.StableSeq > state.ExecutedSeq {
		return errors.New("stable checkpoint is ahead of executed state")
	}
	stableDigest := state.StableDigest
	if len(stableDigest) == 0 {
		stableDigest = pbftDigestExecutedPrefix(state.ExecutedBatches, state.StableSeq)
	}
	if !bytes.Equal(stableDigest, pbftDigestExecutedPrefix(state.ExecutedBatches, state.StableSeq)) {
		return errors.New("stable checkpoint digest does not match executed state")
	}

	r.view = state.View
	r.nextSeq = state.NextSeq
	if r.nextSeq <= state.ExecutedSeq {
		r.nextSeq = state.ExecutedSeq + 1
	}
	r.lowWatermark = state.LowWatermark
	if r.lowWatermark < state.StableSeq {
		r.lowWatermark = state.StableSeq
	}
	r.highWatermark = state.HighWatermark
	if r.highWatermark <= r.lowWatermark {
		r.highWatermark = r.lowWatermark + r.watermarkWindow
	}
	r.stableSeq = state.StableSeq
	r.stableDigest = append([]byte(nil), stableDigest...)
	r.executedSeq = state.ExecutedSeq
	r.executedBatches = clonePBFTBatches(state.ExecutedBatches)
	r.stateDigest = append([]byte(nil), stateDigest...)
	r.pending = clonePBFTBatch(state.Pending)
	r.pendingDigests = clonePBFTBoolMap(state.PendingDigests)
	r.pendingClientDigests = clonePBFTBoolMap(state.PendingClientDigests)
	r.pendingSince = state.PendingSince
	r.inViewChange = state.InViewChange
	r.viewChangeTimeout = time.Duration(state.ViewChangeTimeoutNanos)
	if r.viewChangeTimeout <= 0 {
		r.viewChangeTimeout = r.requestTimeout
	}

	r.log = make(map[pbftLogKey]*PBFTLogEntry)
	r.committedBySeq = make(map[int]*PBFTLogEntry)
	for _, item := range state.Log {
		entry := clonePBFTLogEntry(&item.Entry)
		if entry.View == 0 && item.View != 0 {
			entry.View = item.View
		}
		if entry.Seq == 0 && item.Seq != 0 {
			entry.Seq = item.Seq
		}
		key := pbftLogKey{view: item.View, seq: item.Seq}
		r.log[key] = entry
		if entry.Committed {
			r.committedBySeq[entry.Seq] = entry
		}
	}
	r.orphanPreparesSigned = importPBFTDigestSignedMessages(state.OrphanPreparesSigned)
	r.orphanCommitsSigned = importPBFTDigestSignedMessages(state.OrphanCommitsSigned)
	r.checkpointsSigned = importPBFTCheckpointSignedMessages(state.CheckpointsSigned)
	r.checkpointSnapshots = importPBFTCheckpointSnapshots(state.CheckpointSnapshots)
	r.viewChangesSigned = importPBFTViewSignedMessages(state.ViewChangesSigned)
	r.sentNewView = make(map[int]bool)
	for _, view := range state.SentNewViews {
		r.sentNewView[view] = true
	}
	r.pendingNewView = nil
	if state.PendingNewView != nil {
		msg := clonePBFTMessage(*state.PendingNewView)
		r.pendingNewView = &msg
	}
	r.pendingNewViewSigned = nil
	if state.PendingNewViewSigned != nil {
		signed := clonePBFTSignedMessage(*state.PendingNewViewSigned)
		r.pendingNewViewSigned = &signed
	}
	r.pendingCheckpointProof = clonePBFTCheckpointProof(state.PendingCheckpointProof)
	r.executedClientReplies = clonePBFTClientReplies(state.ExecutedClientReplies)
	r.clientLastTimestamp = clonePBFTClientTimestamps(state.ClientLastTimestamp)
	if len(r.executedClientReplies) == 0 || len(r.clientLastTimestamp) == 0 {
		r.rebuildClientProgressFromSnapshotLocked()
	}
	return nil
}

// Digests and client reply waiters.

func PBFTDigestRequest(request []byte) []byte {
	return hashPBFTParts(request)
}

func PBFTDigestBatch(batch [][]byte) []byte {
	h := sha256.New()
	for _, item := range batch {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(item)))
		h.Write(size[:])
		h.Write(item)
	}
	return h.Sum(nil)
}

func PBFTDigestStateSnapshot(snapshot PBFTStateSnapshot) []byte {
	if snapshot.ExecutedSeq != len(snapshot.ExecutedBatches) {
		return nil
	}
	return pbftDigestExecutedPrefix(snapshot.ExecutedBatches, snapshot.ExecutedSeq)
}

func pbftDigestExecutedPrefix(batches [][][]byte, seq int) []byte {
	if seq < 0 || seq > len(batches) {
		return nil
	}
	digest := hashPBFTParts([]byte("genesis"))
	for i := 0; i < seq; i++ {
		digest = hashPBFTParts(digest, utils.IntToBytes(i+1), PBFTDigestBatch(batches[i]))
	}
	return digest
}

func newPBFTClientReplyRegistry() *pbftClientReplyRegistry {
	return &pbftClientReplyRegistry{
		waiters: make(map[string][]chan message.ClientReply),
		replies: make(map[string]message.ClientReply),
	}
}

func WaitForPBFTClientReply(request []byte, timeout time.Duration) (message.ClientReply, bool) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	key := string(PBFTDigestRequest(request))
	ch := make(chan message.ClientReply, 1)

	pbftReplies.mu.Lock()
	if reply, ok := pbftReplies.replies[key]; ok {
		pbftReplies.mu.Unlock()
		return reply, true
	}
	pbftReplies.waiters[key] = append(pbftReplies.waiters[key], ch)
	pbftReplies.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case reply := <-ch:
		return reply, true
	case <-timer.C:
		unregisterPBFTClientReplyWaiter(key, ch)
		return message.ClientReply{}, false
	}
}

func WaitForPBFTClientReplies(requests [][]byte, timeout time.Duration) ([]message.ClientReply, bool) {
	if len(requests) == 0 {
		return nil, true
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	deadline := time.Now().Add(timeout)
	replies := make([]message.ClientReply, 0, len(requests))
	for _, request := range requests {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return replies, false
		}
		reply, ok := WaitForPBFTClientReply(request, remaining)
		if !ok {
			return replies, false
		}
		replies = append(replies, reply)
	}
	return replies, true
}

func PBFTBuildApplicationResult(request []byte) []byte {
	result := PBFTApplicationResult{
		Status:          PBFTApplicationResultCommitted,
		RequestDigest:   PBFTDigestRequest(request),
		OperationDigest: PBFTDigestRequest(request),
	}
	if clientRequest, _, ok := decodePBFTClientRequest(request); ok {
		result.ClientID = clientRequest.ID
		result.Timestamp = clientRequest.TS
		result.OperationDigest = hashPBFTParts(clientRequest.OP)
		var tx message.Transaction
		if len(clientRequest.OP) > 0 && tx.Deserialize(clientRequest.OP) == nil {
			result.HasTransaction = true
			result.Transaction = tx
		}
	}
	encoded, err := msgpack.Marshal(result)
	if err != nil {
		return result.RequestDigest
	}
	return encoded
}

func unregisterPBFTClientReplyWaiter(key string, ch chan message.ClientReply) {
	pbftReplies.mu.Lock()
	defer pbftReplies.mu.Unlock()
	waiters := pbftReplies.waiters[key]
	for i, waiter := range waiters {
		if waiter == ch {
			pbftReplies.waiters[key] = append(waiters[:i], waiters[i+1:]...)
			break
		}
	}
	if len(pbftReplies.waiters[key]) == 0 {
		delete(pbftReplies.waiters, key)
	}
}

func notifyPBFTClientReply(reply message.ClientReply) {
	key := string(reply.RequestDigest)
	pbftReplies.mu.Lock()
	pbftReplies.replies[key] = reply
	waiters := pbftReplies.waiters[key]
	delete(pbftReplies.waiters, key)
	pbftReplies.mu.Unlock()

	for _, waiter := range waiters {
		select {
		case waiter <- reply:
		default:
		}
	}
}

func (m PBFTMessage) Serialize() ([]byte, error) {
	return msgpack.Marshal(m)
}

func DeserializePBFTMessage(input []byte) (PBFTMessage, error) {
	var msg PBFTMessage
	err := msgpack.Unmarshal(input, &msg)
	return msg, err
}

func (r *PBFTReplica) Primary(view int) int64 {
	if r.n == 0 {
		return 0
	}
	return int64(view % r.n)
}

func (r *PBFTReplica) IsPrimary() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.primaryLocked()
}

// Client request intake and batching.

func (r *PBFTReplica) SubmitClientBatch(batch [][]byte) []PBFTOutbound {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.submitClientBatchLocked(batch)
	r.persistStateLocked()
	return out
}

func (r *PBFTReplica) submitClientBatchLocked(batch [][]byte) []PBFTOutbound {
	validated := make([][]byte, 0, len(batch))
	lastByClient := r.cloneClientLastTimestampLocked()
	for _, request := range batch {
		if reply, ok := r.cachedClientReplyLocked(request); ok {
			notifyPBFTClientReply(reply)
			continue
		}
		if !r.acceptClientRequestTimestampLocked(request, lastByClient) {
			continue
		}
		digest := string(PBFTDigestRequest(request))
		if r.pendingClientDigests[digest] {
			continue
		}
		r.pendingClientDigests[digest] = true
		validated = append(validated, request)
	}
	if len(validated) == 0 {
		return nil
	}
	return r.submitBatchLocked(validated)
}

func (r *PBFTReplica) submitBatchLocked(batch [][]byte) []PBFTOutbound {
	if len(batch) == 0 {
		return nil
	}
	r.enqueueBatchLocked(batch)
	if r.primaryLocked() {
		return nil
	}
	return []PBFTOutbound{sendPBFTTo(r.Primary(r.view), PBFTMessage{
		Type:   PBFTClientRequest,
		View:   r.view,
		Batch:  clonePBFTBatch(batch),
		Source: r.id,
	})}
}

func (r *PBFTReplica) cachedClientReplyLocked(request []byte) (message.ClientReply, bool) {
	reply, ok := r.executedClientReplies[string(PBFTDigestRequest(request))]
	return reply, ok
}

func (r *PBFTReplica) cloneClientLastTimestampLocked() map[int64]int64 {
	lastByClient := make(map[int64]int64, len(r.clientLastTimestamp))
	for clientID, timestamp := range r.clientLastTimestamp {
		lastByClient[clientID] = timestamp
	}
	return lastByClient
}

func (r *PBFTReplica) acceptClientRequestTimestampLocked(request []byte, lastByClient map[int64]int64) bool {
	clientRequest, _, ok := decodePBFTClientRequest(request)
	if !ok || !validPBFTClientRequest(request) {
		return false
	}
	last, exists := lastByClient[clientRequest.ID]
	if exists && clientRequest.TS <= last {
		return false
	}
	lastByClient[clientRequest.ID] = clientRequest.TS
	return true
}

func validPBFTClientRequest(request []byte) bool {
	clientRequest, signed, ok := decodePBFTClientRequest(request)
	if !ok || clientRequest.ID < 0 || clientRequest.TS <= 0 || len(clientRequest.OP) == 0 || len(signed.Sig) == 0 {
		return false
	}
	return verifyPBFTSignature(clientRequest.ID, signed.Msg, signed.Sig)
}

func decodePBFTClientRequest(request []byte) (message.ClientRequest, message.MessageWithSignature, bool) {
	signed := message.DeserializeMessageWithSignature(request)
	if len(signed.Msg) == 0 {
		return message.ClientRequest{}, signed, false
	}
	clientRequest, err := message.DeserializeClientRequestStrict(signed.Msg)
	if err != nil {
		return message.ClientRequest{}, signed, false
	}
	return clientRequest, signed, true
}

func (r *PBFTReplica) PendingLen() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pending)
}

// Replica message dispatch and inspection.

func (r *PBFTReplica) ProposeNextBatch() []PBFTOutbound {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.primaryLocked() || r.inViewChange || len(r.pending) == 0 || !r.inWatermarkLocked(r.nextSeq) {
		return nil
	}
	size := r.maxBatchSize
	if len(r.pending) < size {
		size = len(r.pending)
	}
	batch := clonePBFTBatch(r.pending[:size])
	r.pending = r.pending[size:]
	out := r.proposeBatchLocked(r.nextSeq, batch)
	r.persistStateLocked()
	return out
}

func (r *PBFTReplica) handleMessageLocked(msg PBFTMessage, signed *PBFTSignedMessage) []PBFTOutbound {
	if msg.Type != PBFTClientRequest && signed == nil {
		return nil
	}
	var out []PBFTOutbound
	switch msg.Type {
	case PBFTClientRequest:
		out = append(out, r.submitClientBatchLocked(msg.Batch)...)
	case PBFTPrePrepare:
		r.handleNormalCaseMessageLocked(msg, &out, signed)
	case PBFTPrepare:
		r.handleNormalCaseMessageLocked(msg, &out, signed)
	case PBFTCommit:
		r.handleNormalCaseMessageLocked(msg, &out, signed)
	case PBFTCheckpoint:
		r.handleCheckpointLocked(msg, signed)
	case PBFTViewChange:
		r.handleViewChangeLocked(msg, &out, signed)
	case PBFTNewView:
		r.handleNewViewLocked(msg, &out, signed)
	case PBFTStateTransferRequest:
		r.handleStateTransferRequestLocked(msg, &out)
	case PBFTStateTransferResponse:
		r.handleStateTransferResponseLocked(msg, &out)
	}
	return out
}

func (r *PBFTReplica) HandleSignedMessage(signed message.MessageWithSignature) []PBFTOutbound {
	msg, err := DeserializePBFTMessage(signed.Msg)
	if err != nil {
		return nil
	}
	if !r.verifySignedPBFTMessage(msg, signed) {
		return nil
	}
	cert := newPBFTSignedMessage(msg, signed)
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.handleMessageLocked(msg, &cert)
	r.persistStateLocked()
	return out
}

func (r *PBFTReplica) HasPrePrepare(view int, seq int) bool {
	return r.logEntryMatches(view, seq, func(entry *PBFTLogEntry) bool { return entry.PrePrepare != nil })
}

func (r *PBFTReplica) EntryDigest(view int, seq int) []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	if entry := r.log[pbftLogKey{view: view, seq: seq}]; entry != nil {
		return append([]byte(nil), entry.Digest...)
	}
	return nil
}

func (r *PBFTReplica) IsPrepared(view int, seq int) bool {
	return r.logEntryMatches(view, seq, func(entry *PBFTLogEntry) bool { return entry.Prepared })
}

func (r *PBFTReplica) IsCommitted(view int, seq int) bool {
	return r.logEntryMatches(view, seq, func(entry *PBFTLogEntry) bool { return entry.Committed })
}

func (r *PBFTReplica) ExecutedSeq() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.executedSeq
}

func (r *PBFTReplica) ExecutedBatches() [][][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return clonePBFTBatches(r.executedBatches)
}

func (r *PBFTReplica) StableCheckpointSeq() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stableSeq
}

func (r *PBFTReplica) LowWatermark() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lowWatermark
}

func (r *PBFTReplica) HighWatermark() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.highWatermark
}

func (r *PBFTReplica) HasLogEntry(view int, seq int) bool {
	return r.logEntryMatches(view, seq, func(*PBFTLogEntry) bool { return true })
}

func (r *PBFTReplica) logEntryMatches(view int, seq int, match func(*PBFTLogEntry) bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := r.log[pbftLogKey{view: view, seq: seq}]
	return entry != nil && match(entry)
}

// Checkpoints and watermarks.

func (r *PBFTReplica) handleCheckpointLocked(msg PBFTMessage, signed *PBFTSignedMessage) {
	if !r.validReplicaIDLocked(msg.Source) || msg.Seq <= r.stableSeq || len(msg.StateDigest) == 0 {
		return
	}
	r.recordCheckpointLocked(msg, signed)
	r.maybeStableCheckpointLocked(msg.Seq, msg.StateDigest)
}

func (r *PBFTReplica) newCheckpointLocked(seq int) PBFTMessage {
	return PBFTMessage{
		Type:        PBFTCheckpoint,
		View:        r.view,
		Seq:         seq,
		StateDigest: append([]byte(nil), r.stateDigest...),
		Source:      r.id,
	}
}

func (r *PBFTReplica) stateSnapshotLocked() PBFTStateSnapshot {
	return PBFTStateSnapshot{
		ExecutedSeq:     r.executedSeq,
		ExecutedBatches: clonePBFTBatches(r.executedBatches),
	}
}

func (r *PBFTReplica) storeCheckpointSnapshotLocked(seq int, digest []byte, snapshot PBFTStateSnapshot) {
	if !bytes.Equal(PBFTDigestStateSnapshot(snapshot), digest) {
		return
	}
	key := pbftCheckpointKey{seq: seq, digest: string(digest)}
	r.checkpointSnapshots[key] = clonePBFTStateSnapshot(snapshot)
}

func (r *PBFTReplica) recordCheckpointLocked(msg PBFTMessage, signed *PBFTSignedMessage) {
	key := pbftCheckpointKey{seq: msg.Seq, digest: string(msg.StateDigest)}
	if signed != nil {
		ensurePBFTSourceMap(r.checkpointsSigned, key)[msg.Source] = clonePBFTSignedMessage(*signed)
	}
}

func (r *PBFTReplica) maybeStableCheckpointLocked(seq int, digest []byte) {
	key := pbftCheckpointKey{seq: seq, digest: string(digest)}
	if len(r.checkpointsSigned[key]) < 2*r.f+1 || seq <= r.stableSeq {
		return
	}
	snapshot, ok := r.localCheckpointSnapshotLocked(seq, digest)
	if !ok {
		return
	}
	r.storeCheckpointSnapshotLocked(seq, digest, snapshot)
	r.stableSeq = seq
	r.stableDigest = append([]byte(nil), digest...)
	r.lowWatermark = seq
	r.highWatermark = seq + r.watermarkWindow
	r.cleanupStableCheckpointLocked(seq)
}

func (r *PBFTReplica) localCheckpointSnapshotLocked(seq int, digest []byte) (PBFTStateSnapshot, bool) {
	if seq < 0 || seq > r.executedSeq || seq > len(r.executedBatches) {
		return PBFTStateSnapshot{}, false
	}
	snapshot := PBFTStateSnapshot{
		ExecutedSeq:     seq,
		ExecutedBatches: clonePBFTBatches(r.executedBatches[:seq]),
	}
	if !bytes.Equal(PBFTDigestStateSnapshot(snapshot), digest) {
		return PBFTStateSnapshot{}, false
	}
	return snapshot, true
}

func (r *PBFTReplica) cleanupStableCheckpointLocked(seq int) {
	for key := range r.log {
		if key.seq <= seq {
			delete(r.log, key)
		}
	}
	for committedSeq := range r.committedBySeq {
		if committedSeq <= seq {
			delete(r.committedBySeq, committedSeq)
		}
	}
	for key := range r.orphanPreparesSigned {
		if key.seq <= seq {
			delete(r.orphanPreparesSigned, key)
		}
	}
	for key := range r.orphanCommitsSigned {
		if key.seq <= seq {
			delete(r.orphanCommitsSigned, key)
		}
	}
	for key := range r.checkpointsSigned {
		if key.seq < seq {
			delete(r.checkpointsSigned, key)
		}
	}
	for key := range r.checkpointSnapshots {
		if key.seq < seq {
			delete(r.checkpointSnapshots, key)
		}
	}
}

func (r *PBFTReplica) checkpointProofLocked(seq int, digest []byte) PBFTCheckpointProof {
	key := pbftCheckpointKey{seq: seq, digest: string(digest)}
	signed := make([]PBFTSignedMessage, 0, len(r.checkpointsSigned[key]))
	for _, msg := range r.checkpointsSigned[key] {
		signed = append(signed, clonePBFTSignedMessage(msg))
	}
	sort.Slice(signed, func(i, j int) bool { return signed[i].Message.Source < signed[j].Message.Source })
	if len(signed) > 2*r.f+1 {
		signed = signed[:2*r.f+1]
	}
	return PBFTCheckpointProof{
		Seq:            seq,
		StateDigest:    append([]byte(nil), digest...),
		SignedMessages: clonePBFTSignedMessages(signed),
	}
}

// View change and new-view.

func (r *PBFTReplica) StartViewChange(newView int) []PBFTOutbound {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.startViewChangeLocked(newView)
	r.persistStateLocked()
	return out
}

func (r *PBFTReplica) MaybeStartViewChange(now int64) []PBFTOutbound {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pendingSince == 0 || r.requestTimeout <= 0 {
		return nil
	}
	timeout := r.requestTimeout
	if r.inViewChange && r.viewChangeTimeout > 0 {
		timeout = r.viewChangeTimeout
	}
	if time.Duration(now-r.pendingSince)*time.Millisecond < timeout {
		return nil
	}
	if r.inViewChange {
		out := r.startViewChangeLocked(r.view + 1)
		r.persistStateLocked()
		return out
	}
	if r.primaryLocked() {
		return nil
	}
	out := r.startViewChangeLocked(r.view + 1)
	r.persistStateLocked()
	return out
}

func (r *PBFTReplica) startViewChangeLocked(newView int) []PBFTOutbound {
	if newView <= r.view {
		newView = r.view + 1
	}
	if r.inViewChange {
		if r.viewChangeTimeout <= 0 {
			r.viewChangeTimeout = r.requestTimeout
		}
		r.viewChangeTimeout *= 2
	} else {
		r.viewChangeTimeout = r.requestTimeout
	}
	msg := r.newViewChangeLocked(newView)
	r.view = newView
	r.inViewChange = true
	r.pendingSince = utils.MakeTimestamp()
	r.recordViewChangeLocked(msg, r.signPBFTMessageLocked(msg))
	return []PBFTOutbound{broadcastPBFT(msg)}
}

func (r *PBFTReplica) handleViewChangeLocked(msg PBFTMessage, out *[]PBFTOutbound, signed *PBFTSignedMessage) {
	if msg.Type != PBFTViewChange || !r.validReplicaIDLocked(msg.Source) || msg.View < r.view {
		return
	}
	if !r.validViewChangeLocked(msg) {
		return
	}
	r.recordViewChangeLocked(msg, signed)
	if msg.View > r.view && !r.inViewChange && len(r.viewChangesSigned[msg.View]) >= r.f+1 {
		*out = append(*out, r.startViewChangeLocked(msg.View)...)
	}
	if r.Primary(msg.View) != r.id || r.sentNewView[msg.View] || len(r.viewChangesSigned[msg.View]) < 2*r.f+1 {
		return
	}
	newView := r.newNewViewLocked(msg.View)
	if len(newView.SignedViewChanges) < 2*r.f+1 {
		return
	}
	viewChanges := r.viewChangesFromNewViewLocked(newView)
	if len(viewChanges) < 2*r.f+1 {
		return
	}
	signedNewView := r.signPBFTMessageLocked(newView)
	if !r.installStableCheckpointFromViewChangesLocked(viewChanges) {
		pending := clonePBFTMessage(newView)
		r.pendingNewView = &pending
		if signedNewView != nil {
			copiedSigned := clonePBFTSignedMessage(*signedNewView)
			r.pendingNewViewSigned = &copiedSigned
		} else {
			r.pendingNewViewSigned = nil
		}
		if proof, ok := r.highestStableCheckpointProofInViewChangesLocked(viewChanges); ok {
			r.pendingCheckpointProof = clonePBFTCheckpointProof(proof)
			*out = append(*out, r.stateTransferRequestsLocked(proof)...)
		}
		return
	}
	r.sentNewView[msg.View] = true
	r.view = msg.View
	r.inViewChange = false
	r.installNewViewPrePreparesLocked(newView.PrePrepares, out, signedNewView)
	*out = append(*out, broadcastPBFT(newView))
}

func (r *PBFTReplica) handleNewViewLocked(msg PBFTMessage, out *[]PBFTOutbound, signed *PBFTSignedMessage) {
	if msg.Type != PBFTNewView || msg.Source != r.Primary(msg.View) || msg.View < r.view {
		return
	}
	if signed == nil {
		return
	}
	if !r.verifyNewViewLocked(msg) {
		return
	}
	viewChanges := r.viewChangesFromNewViewLocked(msg)
	if !r.installStableCheckpointFromViewChangesLocked(viewChanges) {
		pending := clonePBFTMessage(msg)
		r.pendingNewView = &pending
		if signed != nil {
			copiedSigned := clonePBFTSignedMessage(*signed)
			r.pendingNewViewSigned = &copiedSigned
		} else {
			r.pendingNewViewSigned = nil
		}
		if proof, ok := r.highestStableCheckpointProofInViewChangesLocked(viewChanges); ok {
			r.pendingCheckpointProof = clonePBFTCheckpointProof(proof)
			*out = append(*out, r.stateTransferRequestsLocked(proof)...)
		}
		return
	}
	r.finishInstallNewViewLocked(msg, signed, out)
}

func (r *PBFTReplica) finishInstallNewViewLocked(msg PBFTMessage, signed *PBFTSignedMessage, out *[]PBFTOutbound) {
	r.releaseRequestsNotCarriedIntoNewViewLocked(msg)
	r.view = msg.View
	r.inViewChange = false
	r.viewChangeTimeout = r.requestTimeout
	if len(msg.PrePrepares) > 0 || len(r.pending) > 0 {
		r.pendingSince = utils.MakeTimestamp()
	} else {
		r.pendingSince = 0
	}
	for _, signedVC := range msg.SignedViewChanges {
		vc, ok := r.messageFromSignedPBFTMessage(signedVC)
		if ok {
			r.recordViewChangeLocked(vc, &signedVC)
		}
	}
	r.installNewViewPrePreparesLocked(msg.PrePrepares, out, signed)
}

// Requests proposed in an old view but not certified into NEW-VIEW must be
// eligible for client retransmission under the next primary.
func (r *PBFTReplica) releaseRequestsNotCarriedIntoNewViewLocked(msg PBFTMessage) {
	carried := make(map[int][]byte, len(msg.PrePrepares))
	for _, pp := range msg.PrePrepares {
		carried[pp.Seq] = append([]byte(nil), pp.Digest...)
	}
	for key, entry := range r.log {
		if key.view >= msg.View || entry == nil || entry.PrePrepare == nil || entry.PrePrepare.Noop ||
			entry.Prepared || entry.Committed || entry.Executed {
			continue
		}
		if digest, ok := carried[entry.Seq]; ok && bytes.Equal(digest, entry.Digest) {
			continue
		}
		r.releaseBatchDedupIfNotPendingLocked(entry.Batch)
		delete(r.log, key)
		orphanKey := pbftDigestLogKey{view: key.view, seq: key.seq, digest: string(entry.Digest)}
		delete(r.orphanPreparesSigned, orphanKey)
		delete(r.orphanCommitsSigned, orphanKey)
	}
}

func (r *PBFTReplica) releaseBatchDedupIfNotPendingLocked(batch [][]byte) {
	if len(batch) == 0 {
		return
	}
	if !r.pendingContainsBatchLocked(batch) {
		delete(r.pendingDigests, string(PBFTDigestBatch(batch)))
	}
	for _, request := range batch {
		if !r.pendingContainsRequestLocked(request) {
			delete(r.pendingClientDigests, string(PBFTDigestRequest(request)))
		}
	}
}

func (r *PBFTReplica) pendingContainsBatchLocked(batch [][]byte) bool {
	if len(batch) == 0 || len(r.pending) < len(batch) {
		return false
	}
	for i := 0; i+len(batch) <= len(r.pending); i++ {
		if equalPBFTBatch(r.pending[i:i+len(batch)], batch) {
			return true
		}
	}
	return false
}

func (r *PBFTReplica) pendingContainsRequestLocked(request []byte) bool {
	for _, pending := range r.pending {
		if bytes.Equal(pending, request) {
			return true
		}
	}
	return false
}

func (r *PBFTReplica) newViewChangeLocked(newView int) PBFTMessage {
	prepared := r.collectPreparedProofsLocked()
	return PBFTMessage{
		Type:            PBFTViewChange,
		View:            newView,
		Seq:             r.stableSeq,
		StateDigest:     append([]byte(nil), r.stableDigest...),
		Source:          r.id,
		CheckpointProof: r.checkpointProofLocked(r.stableSeq, r.stableDigest),
		Prepared:        prepared,
	}
}

func (r *PBFTReplica) collectPreparedProofsLocked() []PBFTPreparedProof {
	proofs := make([]PBFTPreparedProof, 0)
	for _, entry := range r.log {
		if entry == nil || !entry.Prepared || entry.PrePrepare == nil || entry.Seq <= r.stableSeq {
			continue
		}
		signedPrepares := make([]PBFTSignedMessage, 0, len(entry.PreparesSigned))
		for _, signed := range entry.PreparesSigned {
			signedPrepares = append(signedPrepares, clonePBFTSignedMessage(signed))
		}
		sort.Slice(signedPrepares, func(i, j int) bool { return signedPrepares[i].Message.Source < signedPrepares[j].Message.Source })
		hasCertifiedPrePrepare := entry.PrePrepareSigned != nil || entry.PrePrepareNewViewSigned != nil
		if !hasCertifiedPrePrepare || len(signedPrepares) < 2*r.f {
			continue
		}
		var signedPrePrepare PBFTSignedMessage
		if entry.PrePrepareSigned != nil {
			signedPrePrepare = clonePBFTSignedMessage(*entry.PrePrepareSigned)
		}
		var signedNewView PBFTSignedMessage
		if entry.PrePrepareNewViewSigned != nil {
			signedNewView = clonePBFTSignedMessage(*entry.PrePrepareNewViewSigned)
		}
		proofs = append(proofs, PBFTPreparedProof{
			View:             entry.View,
			Seq:              entry.Seq,
			Digest:           append([]byte(nil), entry.Digest...),
			Batch:            clonePBFTBatch(entry.Batch),
			Noop:             entry.PrePrepare.Noop,
			PrePrepareSigned: signedPrePrepare,
			NewViewSigned:    signedNewView,
			SignedPrepares:   clonePBFTSignedMessages(signedPrepares),
		})
	}
	sort.Slice(proofs, func(i, j int) bool {
		if proofs[i].Seq == proofs[j].Seq {
			return proofs[i].View < proofs[j].View
		}
		return proofs[i].Seq < proofs[j].Seq
	})
	return proofs
}

func (r *PBFTReplica) recordViewChangeLocked(msg PBFTMessage, signed *PBFTSignedMessage) {
	if msg.Type != PBFTViewChange || !r.validReplicaIDLocked(msg.Source) {
		return
	}
	if signed != nil {
		ensurePBFTSourceMap(r.viewChangesSigned, msg.View)[msg.Source] = clonePBFTSignedMessage(*signed)
	}
}

func (r *PBFTReplica) newNewViewLocked(view int) PBFTMessage {
	signedViewChanges := r.signedViewChangeSetLocked(view)
	viewChanges := r.viewChangesFromSignedViewChangesLocked(signedViewChanges)
	prePrepares := r.buildNewViewPrePreparesLocked(viewChanges, view)
	return PBFTMessage{
		Type:              PBFTNewView,
		View:              view,
		Source:            r.id,
		SignedViewChanges: signedViewChanges,
		PrePrepares:       prePrepares,
	}
}

func (r *PBFTReplica) signedViewChangeSetLocked(view int) []PBFTSignedMessage {
	msgs := make([]PBFTSignedMessage, 0, len(r.viewChangesSigned[view]))
	for _, msg := range r.viewChangesSigned[view] {
		msgs = append(msgs, clonePBFTSignedMessage(msg))
	}
	sort.Slice(msgs, func(i, j int) bool { return msgs[i].Message.Source < msgs[j].Message.Source })
	if len(msgs) > 2*r.f+1 {
		msgs = msgs[:2*r.f+1]
	}
	return msgs
}

func (r *PBFTReplica) buildNewViewPrePreparesLocked(viewChanges []PBFTMessage, view int) []PBFTMessage {
	stableSeq := r.highestStableCheckpointInViewChangesLocked(viewChanges)
	selected := make(map[int]PBFTPreparedProof)
	maxSeq := stableSeq
	for _, vc := range viewChanges {
		for _, proof := range vc.Prepared {
			if proof.Seq <= stableSeq || !r.validPreparedProofLocked(proof) {
				continue
			}
			current, exists := selected[proof.Seq]
			if !exists || proof.View > current.View {
				selected[proof.Seq] = proof
			}
			if proof.Seq > maxSeq {
				maxSeq = proof.Seq
			}
		}
	}
	prePrepares := make([]PBFTMessage, 0)
	for seq := stableSeq + 1; seq <= maxSeq; seq++ {
		if proof, exists := selected[seq]; exists {
			prePrepares = append(prePrepares, PBFTMessage{
				Type:   PBFTPrePrepare,
				View:   view,
				Seq:    seq,
				Digest: append([]byte(nil), proof.Digest...),
				Batch:  clonePBFTBatch(proof.Batch),
				Source: r.Primary(view),
				Noop:   proof.Noop,
			})
			continue
		}
		prePrepares = append(prePrepares, PBFTMessage{
			Type:   PBFTPrePrepare,
			View:   view,
			Seq:    seq,
			Digest: PBFTDigestBatch(nil),
			Source: r.Primary(view),
			Noop:   true,
		})
	}
	return prePrepares
}

func (r *PBFTReplica) verifyNewViewLocked(msg PBFTMessage) bool {
	viewChanges := r.viewChangesFromNewViewLocked(msg)
	if len(viewChanges) < 2*r.f+1 {
		return false
	}
	seen := make(map[int64]bool)
	for _, vc := range viewChanges {
		if vc.Type != PBFTViewChange || vc.View != msg.View || !r.validReplicaIDLocked(vc.Source) || seen[vc.Source] {
			return false
		}
		if !r.validViewChangeLocked(vc) {
			return false
		}
		seen[vc.Source] = true
	}
	expected := r.buildNewViewPrePreparesLocked(viewChanges, msg.View)
	if len(expected) != len(msg.PrePrepares) {
		return false
	}
	for i := range expected {
		if !equalPBFTPrePrepare(expected[i], msg.PrePrepares[i]) {
			return false
		}
	}
	return true
}

func (r *PBFTReplica) validViewChangeLocked(msg PBFTMessage) bool {
	if msg.Type != PBFTViewChange || !r.validReplicaIDLocked(msg.Source) {
		return false
	}
	if msg.Seq != msg.CheckpointProof.Seq || !bytes.Equal(msg.StateDigest, msg.CheckpointProof.StateDigest) {
		return false
	}
	if !r.validCheckpointProofLocked(msg.CheckpointProof) {
		return false
	}
	highWatermark := msg.CheckpointProof.Seq + r.watermarkWindow
	for _, proof := range msg.Prepared {
		if proof.View >= msg.View || proof.Seq <= msg.CheckpointProof.Seq || proof.Seq > highWatermark {
			return false
		}
		if !r.validPreparedProofLocked(proof) {
			return false
		}
	}
	return true
}

func (r *PBFTReplica) viewChangesFromNewViewLocked(msg PBFTMessage) []PBFTMessage {
	return r.viewChangesFromSignedViewChangesLocked(msg.SignedViewChanges)
}

func (r *PBFTReplica) viewChangesFromSignedViewChangesLocked(signedViewChanges []PBFTSignedMessage) []PBFTMessage {
	viewChanges := make([]PBFTMessage, 0, len(signedViewChanges))
	for _, signed := range signedViewChanges {
		vc, ok := r.messageFromSignedPBFTMessage(signed)
		if !ok {
			return nil
		}
		viewChanges = append(viewChanges, vc)
	}
	sort.Slice(viewChanges, func(i, j int) bool { return viewChanges[i].Source < viewChanges[j].Source })
	return viewChanges
}

func (r *PBFTReplica) highestStableCheckpointInViewChangesLocked(viewChanges []PBFTMessage) int {
	stable := 0
	for _, vc := range viewChanges {
		if vc.CheckpointProof.Seq > stable && r.validCheckpointProofLocked(vc.CheckpointProof) {
			stable = vc.CheckpointProof.Seq
		}
	}
	return stable
}

func (r *PBFTReplica) highestStableCheckpointProofInViewChangesLocked(viewChanges []PBFTMessage) (PBFTCheckpointProof, bool) {
	best := PBFTCheckpointProof{}
	for _, vc := range viewChanges {
		proof := vc.CheckpointProof
		if proof.Seq > best.Seq && r.validCheckpointProofLocked(proof) {
			best = clonePBFTCheckpointProof(proof)
		}
	}
	return best, best.Seq > 0
}

// State transfer.

func (r *PBFTReplica) stateTransferRequestsLocked(proof PBFTCheckpointProof) []PBFTOutbound {
	msgs, ok := r.checkpointProofMessagesLocked(proof)
	if !ok {
		return nil
	}
	out := make([]PBFTOutbound, 0, len(msgs))
	seen := make(map[int64]bool)
	for _, checkpoint := range msgs {
		if checkpoint.Source == r.id || seen[checkpoint.Source] {
			continue
		}
		seen[checkpoint.Source] = true
		out = append(out, sendPBFTTo(checkpoint.Source, PBFTMessage{
			Type:        PBFTStateTransferRequest,
			View:        r.view,
			Seq:         proof.Seq,
			StateDigest: append([]byte(nil), proof.StateDigest...),
			Source:      r.id,
		}))
	}
	return out
}

func (r *PBFTReplica) installStableCheckpointFromViewChangesLocked(viewChanges []PBFTMessage) bool {
	bestSeq := r.stableSeq
	var bestDigest []byte
	bestProof := PBFTCheckpointProof{}
	for _, vc := range viewChanges {
		proof := vc.CheckpointProof
		if proof.Seq > bestSeq && r.validCheckpointProofLocked(proof) {
			bestSeq = proof.Seq
			bestDigest = append([]byte(nil), proof.StateDigest...)
			bestProof = clonePBFTCheckpointProof(proof)
		}
	}
	if bestSeq <= r.stableSeq || len(bestDigest) == 0 {
		return true
	}
	return r.installStableCheckpointProofLocked(bestProof)
}

func (r *PBFTReplica) installStableCheckpointProofLocked(proof PBFTCheckpointProof) bool {
	if !r.validCheckpointProofLocked(proof) {
		return false
	}
	if proof.Seq <= r.stableSeq {
		return true
	}
	if r.executedSeq < proof.Seq {
		snapshot, ok := r.checkpointProofSnapshotLocked(proof)
		if !ok {
			return false
		}
		r.installStateSnapshotLocked(snapshot, proof.StateDigest)
	}
	r.stableSeq = proof.Seq
	r.stableDigest = append([]byte(nil), proof.StateDigest...)
	r.lowWatermark = proof.Seq
	r.highWatermark = proof.Seq + r.watermarkWindow
	r.cleanupStableCheckpointLocked(proof.Seq)
	return true
}

func (r *PBFTReplica) checkpointProofSnapshotLocked(proof PBFTCheckpointProof) (PBFTStateSnapshot, bool) {
	if proof.Seq == 0 {
		return PBFTStateSnapshot{}, true
	}
	key := pbftCheckpointKey{seq: proof.Seq, digest: string(proof.StateDigest)}
	if snapshot, ok := r.checkpointSnapshots[key]; ok && bytes.Equal(PBFTDigestStateSnapshot(snapshot), proof.StateDigest) {
		return clonePBFTStateSnapshot(snapshot), true
	}
	return PBFTStateSnapshot{}, false
}

func (r *PBFTReplica) checkpointProofMessagesLocked(proof PBFTCheckpointProof) ([]PBFTMessage, bool) {
	msgs := make([]PBFTMessage, 0, len(proof.SignedMessages))
	for _, signed := range proof.SignedMessages {
		msg, ok := r.messageFromSignedPBFTMessage(signed)
		if !ok {
			return nil, false
		}
		msgs = append(msgs, msg)
	}
	return msgs, true
}

func (r *PBFTReplica) installStateSnapshotLocked(snapshot PBFTStateSnapshot, digest []byte) {
	r.executedSeq = snapshot.ExecutedSeq
	r.executedBatches = clonePBFTBatches(snapshot.ExecutedBatches)
	r.stateDigest = append([]byte(nil), digest...)
	r.rebuildClientProgressFromSnapshotLocked()
	for _, batch := range snapshot.ExecutedBatches {
		r.removeBatchFromPendingLocked(batch)
	}
}

func (r *PBFTReplica) handleStateTransferRequestLocked(msg PBFTMessage, out *[]PBFTOutbound) {
	if msg.Type != PBFTStateTransferRequest || !r.validReplicaIDLocked(msg.Source) || msg.Seq <= 0 || len(msg.StateDigest) == 0 {
		return
	}
	key := pbftCheckpointKey{seq: msg.Seq, digest: string(msg.StateDigest)}
	snapshot, ok := r.checkpointSnapshots[key]
	if !ok || !bytes.Equal(PBFTDigestStateSnapshot(snapshot), msg.StateDigest) {
		return
	}
	*out = append(*out, sendPBFTTo(msg.Source, PBFTMessage{
		Type:          PBFTStateTransferResponse,
		View:          r.view,
		Seq:           msg.Seq,
		StateDigest:   append([]byte(nil), msg.StateDigest...),
		StateSnapshot: clonePBFTStateSnapshot(snapshot),
		Source:        r.id,
	}))
}

func (r *PBFTReplica) handleStateTransferResponseLocked(msg PBFTMessage, out *[]PBFTOutbound) {
	if msg.Type != PBFTStateTransferResponse || !r.validReplicaIDLocked(msg.Source) || msg.Seq <= 0 ||
		len(msg.StateDigest) == 0 || !bytes.Equal(PBFTDigestStateSnapshot(msg.StateSnapshot), msg.StateDigest) {
		return
	}
	if r.pendingNewView == nil || msg.Seq != r.pendingCheckpointProof.Seq ||
		!bytes.Equal(msg.StateDigest, r.pendingCheckpointProof.StateDigest) ||
		!r.checkpointProofHasSourceLocked(r.pendingCheckpointProof, msg.Source) {
		r.storeCheckpointSnapshotLocked(msg.Seq, msg.StateDigest, msg.StateSnapshot)
		return
	}
	r.storeCheckpointSnapshotLocked(msg.Seq, msg.StateDigest, msg.StateSnapshot)
	if !r.installStableCheckpointProofLocked(r.pendingCheckpointProof) {
		return
	}
	pending := clonePBFTMessage(*r.pendingNewView)
	var signed *PBFTSignedMessage
	if r.pendingNewViewSigned != nil {
		copiedSigned := clonePBFTSignedMessage(*r.pendingNewViewSigned)
		signed = &copiedSigned
	}
	r.pendingNewView = nil
	r.pendingNewViewSigned = nil
	r.pendingCheckpointProof = PBFTCheckpointProof{}
	r.finishInstallNewViewLocked(pending, signed, out)
	if pending.Source == r.id && r.Primary(pending.View) == r.id && !r.sentNewView[pending.View] {
		r.sentNewView[pending.View] = true
		*out = append(*out, broadcastPBFT(pending))
	}
}

func (r *PBFTReplica) checkpointProofHasSourceLocked(proof PBFTCheckpointProof, source int64) bool {
	msgs, ok := r.checkpointProofMessagesLocked(proof)
	if !ok {
		return false
	}
	for _, checkpoint := range msgs {
		if checkpoint.Source == source {
			return true
		}
	}
	return false
}

func (r *PBFTReplica) rebuildClientProgressFromSnapshotLocked() {
	r.executedClientReplies = make(map[string]message.ClientReply)
	r.clientLastTimestamp = make(map[int64]int64)
	for i, batch := range r.executedBatches {
		seq := i + 1
		for _, request := range batch {
			r.cacheClientReplyLocked(r.view, seq, request)
		}
	}
}

func (r *PBFTReplica) validCheckpointProofLocked(proof PBFTCheckpointProof) bool {
	if proof.Seq == 0 {
		return len(proof.SignedMessages) == 0 &&
			(len(proof.StateDigest) == 0 || bytes.Equal(proof.StateDigest, pbftGenesisDigest()))
	}
	if len(proof.StateDigest) == 0 {
		return false
	}
	return r.validSignedCheckpointProofLocked(proof)
}

func pbftGenesisDigest() []byte {
	return PBFTDigestStateSnapshot(PBFTStateSnapshot{})
}

func (r *PBFTReplica) validSignedCheckpointProofLocked(proof PBFTCheckpointProof) bool {
	if len(proof.SignedMessages) < 2*r.f+1 {
		return false
	}
	seen := make(map[int64]bool)
	for _, signed := range proof.SignedMessages {
		msg, ok := r.messageFromSignedPBFTMessage(signed)
		if !ok || msg.Type != PBFTCheckpoint || msg.Seq != proof.Seq ||
			!bytes.Equal(msg.StateDigest, proof.StateDigest) || !r.validReplicaIDLocked(msg.Source) ||
			seen[msg.Source] {
			return false
		}
		seen[msg.Source] = true
	}
	return len(seen) >= 2*r.f+1
}

func (r *PBFTReplica) prePrepareFromPreparedProofLocked(proof PBFTPreparedProof) (PBFTMessage, bool) {
	if prePrepare, ok := r.messageFromSignedPBFTMessage(proof.PrePrepareSigned); ok {
		return prePrepare, true
	}
	newView, ok := r.messageFromSignedPBFTMessage(proof.NewViewSigned)
	if !ok || newView.Type != PBFTNewView || newView.View != proof.View || newView.Source != r.Primary(proof.View) {
		return PBFTMessage{}, false
	}
	if !r.verifyNewViewLocked(newView) {
		return PBFTMessage{}, false
	}
	candidate := PBFTMessage{
		Type:   PBFTPrePrepare,
		View:   proof.View,
		Seq:    proof.Seq,
		Digest: append([]byte(nil), proof.Digest...),
		Batch:  clonePBFTBatch(proof.Batch),
		Source: r.Primary(proof.View),
		Noop:   proof.Noop,
	}
	for _, prePrepare := range newView.PrePrepares {
		if equalPBFTPrePrepare(prePrepare, candidate) {
			return prePrepare, true
		}
	}
	return PBFTMessage{}, false
}

func (r *PBFTReplica) validPreparedProofLocked(proof PBFTPreparedProof) bool {
	prePrepare, ok := r.prePrepareFromPreparedProofLocked(proof)
	if !ok {
		return false
	}
	prepares := make([]PBFTMessage, 0, len(proof.SignedPrepares))
	for _, signed := range proof.SignedPrepares {
		prepare, ok := r.messageFromSignedPBFTMessage(signed)
		if !ok {
			return false
		}
		prepares = append(prepares, prepare)
	}
	if proof.Seq <= 0 || prePrepare.Type != PBFTPrePrepare || prePrepare.View != proof.View ||
		prePrepare.Seq != proof.Seq || prePrepare.Source != r.Primary(proof.View) {
		return false
	}
	if !validPBFTPrePreparePayload(prePrepare) || !equalPBFTBatch(prePrepare.Batch, proof.Batch) {
		return false
	}
	if !r.validPBFTPrePrepareRequestsLocked(prePrepare, true) {
		return false
	}
	if !bytes.Equal(prePrepare.Digest, proof.Digest) || !bytes.Equal(proof.Digest, PBFTDigestBatch(proof.Batch)) {
		return false
	}
	if proof.Noop != prePrepare.Noop {
		return false
	}
	seen := make(map[int64]bool)
	for _, prepare := range prepares {
		if prepare.Type != PBFTPrepare || prepare.View != proof.View || prepare.Seq != proof.Seq ||
			!bytes.Equal(prepare.Digest, proof.Digest) || prepare.Source == r.Primary(proof.View) ||
			!r.validReplicaIDLocked(prepare.Source) || seen[prepare.Source] {
			return false
		}
		seen[prepare.Source] = true
	}
	return len(seen) >= 2*r.f
}

func (r *PBFTReplica) installNewViewPrePreparesLocked(prePrepares []PBFTMessage, out *[]PBFTOutbound, newViewSigned *PBFTSignedMessage) {
	maxSeq := r.lowWatermark
	for _, pp := range prePrepares {
		if pp.Seq > maxSeq {
			maxSeq = pp.Seq
		}
		r.handlePrePrepareLocked(pp, out, true, nil, newViewSigned)
	}
	if r.nextSeq <= maxSeq {
		r.nextSeq = maxSeq + 1
	}
}

func (r *PBFTReplica) validReplicaIDLocked(source int64) bool {
	return source >= 0 && source < int64(r.n)
}

func (r *PBFTReplica) primaryLocked() bool {
	return r.id == r.Primary(r.view)
}

func (r *PBFTReplica) inWatermarkLocked(seq int) bool {
	return seq > r.lowWatermark && seq <= r.highWatermark
}

// Runtime adapter and experiment logging.

func (r *PBFTReplica) evaluateLocked(lenOPS int, seq int) {
	if r.evalMode == 0 {
		return
	}
	r.totalOPS += lenOPS
	if r.curOPS+lenOPS < r.maxBatchSize {
		r.curOPS += lenOPS
		return
	}
	processed := r.curOPS + lenOPS
	r.curOPS = 0
	endTime := utils.MakeTimestamp()
	lat, _ := utils.Int64ToInt(endTime - r.beginTime)
	throughput := 0
	if lat > 0 {
		throughput = 1000 * processed / lat
	}
	clockTime, _ := utils.Int64ToInt(endTime - r.genesisTime)
	log.Printf("[Replica] Processed %d (ops=%d, clockTime=%d ms, seq=%v) operations using %d ms. Throughput %d tx/s.",
		r.totalOPS, lenOPS, clockTime, seq, lat, throughput)
	r.beginTime = endTime
}

func HandlePBFTClientRequest(request []byte) {
	if curStatus.Get() == SLEEPING {
		return
	}
	r := DefaultPBFTReplica()
	if r == nil {
		return
	}
	dispatchPBFT(r.SubmitClientBatch([][]byte{request}))
}

func SubmitPBFTClientRequestAndWait(request []byte, timeout time.Duration) (message.ClientReply, bool) {
	HandlePBFTClientRequest(request)
	return WaitForPBFTClientReply(request, timeout)
}

func HandlePBFTBatchRequest(requests [][]byte) {
	if curStatus.Get() == SLEEPING {
		return
	}
	r := DefaultPBFTReplica()
	if r == nil {
		return
	}
	dispatchPBFT(r.SubmitClientBatch(requests))
}

func SubmitPBFTBatchRequestAndWait(requests [][]byte, timeout time.Duration) ([]message.ClientReply, bool) {
	HandlePBFTBatchRequest(requests)
	return WaitForPBFTClientReplies(requests, timeout)
}

func StartPBFTRequestMonitor() {
	for {
		if curStatus.Get() == SLEEPING {
			return
		}
		r := DefaultPBFTReplica()
		if r == nil {
			return
		}
		dispatchPBFT(r.MaybeStartViewChange(utils.MakeTimestamp()))
		if r.IsPrimary() {
			dispatchPBFT(r.ProposeNextBatch())
		}
		time.Sleep(time.Duration(config.FetchSleepTimer()) * time.Millisecond)
	}
}

func HandlePBFTByteMsg(inputMsg []byte) {
	if curStatus.Get() == SLEEPING {
		return
	}
	signed := message.DeserializeMessageWithSignature(inputMsg)
	r := DefaultPBFTReplica()
	if r == nil {
		return
	}
	dispatchPBFT(r.HandleSignedMessage(signed))
}

func dispatchPBFT(out []PBFTOutbound) {
	for _, item := range out {
		msgbyte, err := item.Message.Serialize()
		if err != nil {
			log.Printf("[PBFT] failed to serialize outbound message: %v", err)
			continue
		}
		if item.Target == pbftBroadcastTarget {
			sender.RBCByteBroadcast(msgbyte)
		} else {
			sender.SendToNode(msgbyte, item.Target, message.HotStuff)
		}
	}
}

func GetPBFTSeq() int {
	r := DefaultPBFTReplica()
	if r == nil {
		return 0
	}
	return r.ExecutedSeq()
}

func (r *PBFTReplica) logPBFTExecutedBlockchainLocked(height int) {
	log.Printf("[!!!] Ready to output a value for height %d", height)
	start := height - pbftExecutionLogWindow + 1
	if start < 1 {
		start = 1
	}
	for seq := start; seq <= height && seq <= len(r.executedBatches); seq++ {
		view := r.view
		if entry := r.committedBySeq[seq]; entry != nil {
			view = entry.View
		}
		logPBFTExecutedBlock(view, seq, r.executedBatches[seq-1])
	}
}

func logPBFTExecutedBlock(view int, height int, batch [][]byte) {
	txs := make([]pbftExecutionLogTX, 0, len(batch))
	for _, raw := range batch {
		signed := message.DeserializeMessageWithSignature(raw)
		clientRequest, err := message.DeserializeClientRequestStrict(signed.Msg)
		if err != nil {
			continue
		}
		tx := message.Transaction{}
		_ = tx.Deserialize(clientRequest.OP)
		txs = append(txs, pbftExecutionLogTX{
			ID:        clientRequest.ID,
			TX:        tx,
			Timestamp: clientRequest.TS,
		})
	}
	jsonData, err := json.Marshal(pbftExecutionLogBlock{
		View:   view,
		Height: height,
		TXS:    txs,
	})
	if err != nil {
		log.Printf("[PBFT] failed to format executed block at height %d: %v", height, err)
		return
	}
	log.Println(string(jsonData))
}

func broadcastPBFT(msg PBFTMessage) PBFTOutbound {
	return PBFTOutbound{Target: pbftBroadcastTarget, Message: msg}
}

func sendPBFTTo(target int64, msg PBFTMessage) PBFTOutbound {
	return PBFTOutbound{Target: target, Message: msg}
}

func ensurePBFTSourceMap[K comparable, V any](values map[K]map[int64]V, key K) map[int64]V {
	if values[key] == nil {
		values[key] = make(map[int64]V)
	}
	return values[key]
}

// Clone, export, and validation helpers.

func clonePBFTBatch(batch [][]byte) [][]byte {
	if batch == nil {
		return nil
	}
	out := make([][]byte, len(batch))
	for i, item := range batch {
		out[i] = append([]byte(nil), item...)
	}
	return out
}

func clonePBFTBatches(batches [][][]byte) [][][]byte {
	if batches == nil {
		return nil
	}
	out := make([][][]byte, len(batches))
	for i, batch := range batches {
		out[i] = clonePBFTBatch(batch)
	}
	return out
}

func clonePBFTStateSnapshot(snapshot PBFTStateSnapshot) PBFTStateSnapshot {
	return PBFTStateSnapshot{
		ExecutedSeq:     snapshot.ExecutedSeq,
		ExecutedBatches: clonePBFTBatches(snapshot.ExecutedBatches),
	}
}

func clonePBFTLogEntry(entry *PBFTLogEntry) *PBFTLogEntry {
	if entry == nil {
		return nil
	}
	out := &PBFTLogEntry{
		View:           entry.View,
		Seq:            entry.Seq,
		Digest:         append([]byte(nil), entry.Digest...),
		Batch:          clonePBFTBatch(entry.Batch),
		PreparesSigned: clonePBFTSignedMessageMap(entry.PreparesSigned),
		CommitsSigned:  clonePBFTSignedMessageMap(entry.CommitsSigned),
		Prepared:       entry.Prepared,
		Committed:      entry.Committed,
		Executed:       entry.Executed,
	}
	if entry.PrePrepare != nil {
		msg := clonePBFTMessage(*entry.PrePrepare)
		out.PrePrepare = &msg
	}
	if entry.PrePrepareSigned != nil {
		signed := clonePBFTSignedMessage(*entry.PrePrepareSigned)
		out.PrePrepareSigned = &signed
	}
	if entry.PrePrepareNewViewSigned != nil {
		signed := clonePBFTSignedMessage(*entry.PrePrepareNewViewSigned)
		out.PrePrepareNewViewSigned = &signed
	}
	return out
}

func clonePBFTBoolMap(in map[string]bool) map[string]bool {
	out := make(map[string]bool, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func clonePBFTClientTimestamps(in map[int64]int64) map[int64]int64 {
	out := make(map[int64]int64, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func clonePBFTClientReplies(in map[string]message.ClientReply) map[string]message.ClientReply {
	out := make(map[string]message.ClientReply, len(in))
	for key, value := range in {
		value.RequestDigest = append([]byte(nil), value.RequestDigest...)
		value.Result = append([]byte(nil), value.Result...)
		out[key] = value
	}
	return out
}

func clonePBFTSignedMessageMap(in map[int64]PBFTSignedMessage) map[int64]PBFTSignedMessage {
	out := make(map[int64]PBFTSignedMessage, len(in))
	for source, msg := range in {
		out[source] = clonePBFTSignedMessage(msg)
	}
	return out
}

func equalPBFTBatch(a [][]byte, b [][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytes.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func clonePBFTMessage(msg PBFTMessage) PBFTMessage {
	msg.Digest = append([]byte(nil), msg.Digest...)
	msg.StateDigest = append([]byte(nil), msg.StateDigest...)
	msg.StateSnapshot = clonePBFTStateSnapshot(msg.StateSnapshot)
	msg.Batch = clonePBFTBatch(msg.Batch)
	msg.CheckpointProof = clonePBFTCheckpointProof(msg.CheckpointProof)
	msg.Prepared = clonePBFTPreparedProofs(msg.Prepared)
	msg.SignedViewChanges = clonePBFTSignedMessages(msg.SignedViewChanges)
	msg.PrePrepares = clonePBFTMessages(msg.PrePrepares)
	return msg
}

func clonePBFTMessages(msgs []PBFTMessage) []PBFTMessage {
	if msgs == nil {
		return nil
	}
	out := make([]PBFTMessage, len(msgs))
	for i, msg := range msgs {
		out[i] = clonePBFTMessage(msg)
	}
	return out
}

func clonePBFTCheckpointProof(proof PBFTCheckpointProof) PBFTCheckpointProof {
	return PBFTCheckpointProof{
		Seq:            proof.Seq,
		StateDigest:    append([]byte(nil), proof.StateDigest...),
		SignedMessages: clonePBFTSignedMessages(proof.SignedMessages),
	}
}

func clonePBFTPreparedProofs(proofs []PBFTPreparedProof) []PBFTPreparedProof {
	if proofs == nil {
		return nil
	}
	out := make([]PBFTPreparedProof, len(proofs))
	for i, proof := range proofs {
		out[i] = PBFTPreparedProof{
			View:             proof.View,
			Seq:              proof.Seq,
			Digest:           append([]byte(nil), proof.Digest...),
			Batch:            clonePBFTBatch(proof.Batch),
			Noop:             proof.Noop,
			PrePrepareSigned: clonePBFTSignedMessage(proof.PrePrepareSigned),
			NewViewSigned:    clonePBFTSignedMessage(proof.NewViewSigned),
			SignedPrepares:   clonePBFTSignedMessages(proof.SignedPrepares),
		}
	}
	return out
}

func clonePBFTSignedMessage(signed PBFTSignedMessage) PBFTSignedMessage {
	return PBFTSignedMessage{
		Message: clonePBFTMessage(signed.Message),
		Signed: message.MessageWithSignature{
			Msg: append([]byte(nil), signed.Signed.Msg...),
			Sig: append([]byte(nil), signed.Signed.Sig...),
		},
	}
}

func clonePBFTSignedMessages(msgs []PBFTSignedMessage) []PBFTSignedMessage {
	if msgs == nil {
		return nil
	}
	out := make([]PBFTSignedMessage, len(msgs))
	for i, msg := range msgs {
		out[i] = clonePBFTSignedMessage(msg)
	}
	return out
}

func exportPBFTDigestSignedMessages(in map[pbftDigestLogKey]map[int64]PBFTSignedMessage) []PBFTPersistentDigestSignedMessages {
	out := make([]PBFTPersistentDigestSignedMessages, 0, len(in))
	for key, messages := range in {
		out = append(out, PBFTPersistentDigestSignedMessages{
			View:     key.view,
			Seq:      key.seq,
			Digest:   []byte(key.digest),
			Messages: clonePBFTSignedMessageMap(messages),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].View != out[j].View {
			return out[i].View < out[j].View
		}
		if out[i].Seq != out[j].Seq {
			return out[i].Seq < out[j].Seq
		}
		return bytes.Compare(out[i].Digest, out[j].Digest) < 0
	})
	return out
}

func importPBFTDigestSignedMessages(in []PBFTPersistentDigestSignedMessages) map[pbftDigestLogKey]map[int64]PBFTSignedMessage {
	out := make(map[pbftDigestLogKey]map[int64]PBFTSignedMessage, len(in))
	for _, item := range in {
		key := pbftDigestLogKey{view: item.View, seq: item.Seq, digest: string(item.Digest)}
		out[key] = clonePBFTSignedMessageMap(item.Messages)
	}
	return out
}

func exportPBFTCheckpointSignedMessages(in map[pbftCheckpointKey]map[int64]PBFTSignedMessage) []PBFTPersistentCheckpointSignedMessages {
	out := make([]PBFTPersistentCheckpointSignedMessages, 0, len(in))
	for key, messages := range in {
		out = append(out, PBFTPersistentCheckpointSignedMessages{
			Seq:         key.seq,
			StateDigest: []byte(key.digest),
			Messages:    clonePBFTSignedMessageMap(messages),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Seq != out[j].Seq {
			return out[i].Seq < out[j].Seq
		}
		return bytes.Compare(out[i].StateDigest, out[j].StateDigest) < 0
	})
	return out
}

func importPBFTCheckpointSignedMessages(in []PBFTPersistentCheckpointSignedMessages) map[pbftCheckpointKey]map[int64]PBFTSignedMessage {
	out := make(map[pbftCheckpointKey]map[int64]PBFTSignedMessage, len(in))
	for _, item := range in {
		key := pbftCheckpointKey{seq: item.Seq, digest: string(item.StateDigest)}
		out[key] = clonePBFTSignedMessageMap(item.Messages)
	}
	return out
}

func exportPBFTCheckpointSnapshots(in map[pbftCheckpointKey]PBFTStateSnapshot) []PBFTPersistentCheckpointSnapshot {
	out := make([]PBFTPersistentCheckpointSnapshot, 0, len(in))
	for key, snapshot := range in {
		out = append(out, PBFTPersistentCheckpointSnapshot{
			Seq:         key.seq,
			StateDigest: []byte(key.digest),
			Snapshot:    clonePBFTStateSnapshot(snapshot),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Seq != out[j].Seq {
			return out[i].Seq < out[j].Seq
		}
		return bytes.Compare(out[i].StateDigest, out[j].StateDigest) < 0
	})
	return out
}

func importPBFTCheckpointSnapshots(in []PBFTPersistentCheckpointSnapshot) map[pbftCheckpointKey]PBFTStateSnapshot {
	out := make(map[pbftCheckpointKey]PBFTStateSnapshot, len(in))
	for _, item := range in {
		if !bytes.Equal(PBFTDigestStateSnapshot(item.Snapshot), item.StateDigest) {
			continue
		}
		key := pbftCheckpointKey{seq: item.Seq, digest: string(item.StateDigest)}
		out[key] = clonePBFTStateSnapshot(item.Snapshot)
	}
	return out
}

func exportPBFTViewSignedMessages(in map[int]map[int64]PBFTSignedMessage) []PBFTPersistentViewSignedMessages {
	out := make([]PBFTPersistentViewSignedMessages, 0, len(in))
	for view, messages := range in {
		out = append(out, PBFTPersistentViewSignedMessages{View: view, Messages: clonePBFTSignedMessageMap(messages)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].View < out[j].View })
	return out
}

func importPBFTViewSignedMessages(in []PBFTPersistentViewSignedMessages) map[int]map[int64]PBFTSignedMessage {
	out := make(map[int]map[int64]PBFTSignedMessage, len(in))
	for _, item := range in {
		out[item.View] = clonePBFTSignedMessageMap(item.Messages)
	}
	return out
}

func pbftSortedSentViews(in map[int]bool) []int {
	out := make([]int, 0, len(in))
	for view, sent := range in {
		if sent {
			out = append(out, view)
		}
	}
	sort.Ints(out)
	return out
}

func newPBFTSignedMessage(msg PBFTMessage, signed message.MessageWithSignature) PBFTSignedMessage {
	return PBFTSignedMessage{
		Message: clonePBFTMessage(msg),
		Signed: message.MessageWithSignature{
			Msg: append([]byte(nil), signed.Msg...),
			Sig: append([]byte(nil), signed.Sig...),
		},
	}
}

func equalPBFTPrePrepare(a PBFTMessage, b PBFTMessage) bool {
	if a.Type != b.Type || a.View != b.View || a.Seq != b.Seq || a.Source != b.Source || a.Noop != b.Noop {
		return false
	}
	return bytes.Equal(a.Digest, b.Digest) && equalPBFTBatch(a.Batch, b.Batch)
}

func (r *PBFTReplica) signPBFTMessageLocked(msg PBFTMessage) (signed *PBFTSignedMessage) {
	encoded, err := msg.Serialize()
	if err != nil {
		return nil
	}
	defer func() {
		if recover() != nil {
			signed = nil
		}
	}()
	envelope := message.MessageWithSignature{
		Msg: encoded,
		Sig: cryptolib.GenSig(r.id, encoded),
	}
	if len(envelope.Sig) == 0 {
		return nil
	}
	cert := newPBFTSignedMessage(msg, envelope)
	return &cert
}

func (r *PBFTReplica) messageFromSignedPBFTMessage(signed PBFTSignedMessage) (PBFTMessage, bool) {
	msg, err := DeserializePBFTMessage(signed.Signed.Msg)
	if err != nil || !r.verifySignedPBFTMessage(msg, signed.Signed) {
		return PBFTMessage{}, false
	}
	return msg, true
}

func (r *PBFTReplica) verifySignedPBFTMessage(msg PBFTMessage, signed message.MessageWithSignature) (ok bool) {
	if !r.validReplicaIDForSignature(msg.Source) || len(signed.Sig) == 0 {
		return false
	}
	return verifyPBFTSignature(msg.Source, signed.Msg, signed.Sig)
}

func (r *PBFTReplica) validReplicaIDForSignature(source int64) bool {
	return source >= 0 && source < int64(r.n)
}

func verifyPBFTSignature(source int64, msg []byte, sig []byte) (ok bool) {
	if len(msg) == 0 || len(sig) == 0 {
		return false
	}
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	return cryptolib.VerifySig(source, msg, sig)
}

func hashPBFTParts(parts ...[]byte) []byte {
	h := sha256.New()
	for _, part := range parts {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(part)))
		h.Write(size[:])
		h.Write(part)
	}
	return h.Sum(nil)
}

// Normal-case helpers.

func (r *PBFTReplica) proposeBatchLocked(seq int, batch [][]byte) []PBFTOutbound {
	if !r.inWatermarkLocked(seq) {
		return nil
	}
	if entry := r.log[pbftLogKey{view: r.view, seq: seq}]; entry != nil && entry.PrePrepare != nil {
		return nil
	}
	digest := PBFTDigestBatch(batch)
	msg := PBFTMessage{
		Type:   PBFTPrePrepare,
		View:   r.view,
		Seq:    seq,
		Digest: digest,
		Batch:  clonePBFTBatch(batch),
		Source: r.id,
	}
	entry := r.entryLocked(r.view, seq, digest)
	entry.PrePrepare = &msg
	if signed := r.signPBFTMessageLocked(msg); signed != nil {
		entry.PrePrepareSigned = signed
	}
	entry.Batch = clonePBFTBatch(batch)
	r.nextSeq = seq + 1
	return []PBFTOutbound{broadcastPBFT(msg)}
}

func validPBFTPrePreparePayload(msg PBFTMessage) bool {
	if msg.Noop {
		return len(msg.Batch) == 0 && bytes.Equal(msg.Digest, PBFTDigestBatch(nil))
	}
	return len(msg.Batch) > 0 && bytes.Equal(msg.Digest, PBFTDigestBatch(msg.Batch))
}

func (r *PBFTReplica) validPBFTPrePrepareRequestsLocked(msg PBFTMessage, allowCached bool) bool {
	if msg.Noop {
		return true
	}
	lastByClient := r.cloneClientLastTimestampLocked()
	for _, request := range msg.Batch {
		if allowCached {
			if _, ok := r.cachedClientReplyLocked(request); ok {
				continue
			}
		}
		if !r.acceptClientRequestTimestampLocked(request, lastByClient) {
			return false
		}
	}
	return true
}

func (r *PBFTReplica) recordPrepareLocked(msg PBFTMessage, signed *PBFTSignedMessage) {
	entry := r.log[pbftLogKey{view: msg.View, seq: msg.Seq}]
	if entry == nil || !bytes.Equal(entry.Digest, msg.Digest) {
		return
	}
	if signed != nil {
		entry.PreparesSigned[msg.Source] = clonePBFTSignedMessage(*signed)
	}
}

func (r *PBFTReplica) recordCommitLocked(msg PBFTMessage, signed *PBFTSignedMessage) {
	entry := r.log[pbftLogKey{view: msg.View, seq: msg.Seq}]
	if entry == nil || !bytes.Equal(entry.Digest, msg.Digest) {
		return
	}
	if signed != nil {
		entry.CommitsSigned[msg.Source] = clonePBFTSignedMessage(*signed)
	}
}

func (r *PBFTReplica) maybePreparedLocked(entry *PBFTLogEntry, out *[]PBFTOutbound) {
	if entry == nil || entry.Prepared || entry.PrePrepare == nil {
		return
	}
	if len(entry.PreparesSigned) < 2*r.f {
		return
	}
	entry.Prepared = true
	commit := PBFTMessage{Type: PBFTCommit, View: entry.View, Seq: entry.Seq, Digest: append([]byte(nil), entry.Digest...), Source: r.id}
	r.recordCommitLocked(commit, r.signPBFTMessageLocked(commit))
	*out = append(*out, broadcastPBFT(commit))
	r.maybeCommitLocked(entry, out)
}

func (r *PBFTReplica) maybeCommitLocked(entry *PBFTLogEntry, out *[]PBFTOutbound) {
	if entry == nil || entry.Committed || !entry.Prepared {
		return
	}
	if len(entry.CommitsSigned) < 2*r.f+1 {
		return
	}
	entry.Committed = true
	r.committedBySeq[entry.Seq] = entry
	r.executeReadyLocked(out)
}

func (r *PBFTReplica) executeReadyLocked(out *[]PBFTOutbound) {
	for {
		next := r.executedSeq + 1
		entry := r.committedBySeq[next]
		if entry == nil || entry.Executed {
			r.stopRequestTimerIfIdleLocked()
			return
		}
		entry.Executed = true
		r.executedSeq = next
		r.stateDigest = hashPBFTParts(r.stateDigest, utils.IntToBytes(next), entry.Digest)
		r.executedBatches = append(r.executedBatches, clonePBFTBatch(entry.Batch))
		r.removeBatchFromPendingLocked(entry.Batch)
		r.evaluateLocked(len(entry.Batch), entry.Seq)
		r.logPBFTExecutedBlockchainLocked(entry.Seq)
		r.notifyClientRepliesLocked(entry)
		if r.checkpointInterval > 0 && next%r.checkpointInterval == 0 {
			snapshot := r.stateSnapshotLocked()
			checkpoint := r.newCheckpointLocked(next)
			r.storeCheckpointSnapshotLocked(next, checkpoint.StateDigest, snapshot)
			r.recordCheckpointLocked(checkpoint, r.signPBFTMessageLocked(checkpoint))
			*out = append(*out, broadcastPBFT(checkpoint))
			r.maybeStableCheckpointLocked(next, checkpoint.StateDigest)
		}
	}
}

func (r *PBFTReplica) notifyClientRepliesLocked(entry *PBFTLogEntry) {
	for _, request := range entry.Batch {
		reply := r.cacheClientReplyLocked(entry.View, entry.Seq, request)
		notifyPBFTClientReply(reply)
	}
}

func (r *PBFTReplica) cacheClientReplyLocked(view int, seq int, request []byte) message.ClientReply {
	reply := message.ClientReply{
		Protocol:      PBFTClientReplyProtocol,
		ReplicaID:     r.id,
		View:          view,
		Seq:           seq,
		RequestDigest: PBFTDigestRequest(request),
		Status:        PBFTClientReplyCommitted,
		Result:        PBFTBuildApplicationResult(request),
	}
	r.executedClientReplies[string(reply.RequestDigest)] = reply
	if clientRequest, _, ok := decodePBFTClientRequest(request); ok {
		if clientRequest.TS > r.clientLastTimestamp[clientRequest.ID] {
			r.clientLastTimestamp[clientRequest.ID] = clientRequest.TS
		}
	}
	return reply
}

func (r *PBFTReplica) entryLocked(view int, seq int, digest []byte) *PBFTLogEntry {
	key := pbftLogKey{view: view, seq: seq}
	if entry := r.log[key]; entry != nil {
		return entry
	}
	entry := &PBFTLogEntry{
		View:           view,
		Seq:            seq,
		Digest:         append([]byte(nil), digest...),
		PreparesSigned: make(map[int64]PBFTSignedMessage),
		CommitsSigned:  make(map[int64]PBFTSignedMessage),
	}
	r.log[key] = entry
	return entry
}

func (r *PBFTReplica) enqueueBatchLocked(batch [][]byte) {
	if len(batch) == 0 {
		return
	}
	digest := string(PBFTDigestBatch(batch))
	if r.pendingDigests[digest] {
		return
	}
	r.ensureRequestTimerLocked()
	r.pending = append(r.pending, clonePBFTBatch(batch)...)
	r.pendingDigests[digest] = true
}

func (r *PBFTReplica) removeBatchFromPendingLocked(batch [][]byte) {
	digest := string(PBFTDigestBatch(batch))
	delete(r.pendingDigests, digest)
	for _, request := range batch {
		delete(r.pendingClientDigests, string(PBFTDigestRequest(request)))
	}
	if len(batch) == 0 || len(r.pending) == 0 {
		return
	}
	for i := 0; i+len(batch) <= len(r.pending); i++ {
		if equalPBFTBatch(r.pending[i:i+len(batch)], batch) {
			r.pending = append(r.pending[:i], r.pending[i+len(batch):]...)
			r.stopRequestTimerIfIdleLocked()
			return
		}
	}
}

func (r *PBFTReplica) ensureRequestTimerLocked() {
	if r.pendingSince == 0 {
		r.pendingSince = utils.MakeTimestamp()
	}
}

func (r *PBFTReplica) stopRequestTimerIfIdleLocked() {
	if !r.hasPendingRequestWorkLocked() {
		r.pendingSince = 0
	}
}

func (r *PBFTReplica) hasPendingRequestWorkLocked() bool {
	if len(r.pending) > 0 {
		return true
	}
	for _, entry := range r.log {
		if entry == nil || entry.PrePrepare == nil || entry.PrePrepare.Noop || entry.Executed {
			continue
		}
		return true
	}
	return false
}

func (r *PBFTReplica) storeOrphanPrepareLocked(msg PBFTMessage, signed *PBFTSignedMessage) {
	if signed == nil {
		return
	}
	key := pbftDigestLogKey{view: msg.View, seq: msg.Seq, digest: string(msg.Digest)}
	ensurePBFTSourceMap(r.orphanPreparesSigned, key)[msg.Source] = clonePBFTSignedMessage(*signed)
}

func (r *PBFTReplica) storeOrphanCommitLocked(msg PBFTMessage, signed *PBFTSignedMessage) {
	if signed == nil {
		return
	}
	key := pbftDigestLogKey{view: msg.View, seq: msg.Seq, digest: string(msg.Digest)}
	ensurePBFTSourceMap(r.orphanCommitsSigned, key)[msg.Source] = clonePBFTSignedMessage(*signed)
}

func (r *PBFTReplica) mergeOrphansLocked(entry *PBFTLogEntry) {
	key := pbftDigestLogKey{view: entry.View, seq: entry.Seq, digest: string(entry.Digest)}
	for source, signed := range r.orphanPreparesSigned[key] {
		entry.PreparesSigned[source] = clonePBFTSignedMessage(signed)
	}
	for source, signed := range r.orphanCommitsSigned[key] {
		entry.CommitsSigned[source] = clonePBFTSignedMessage(signed)
	}
	delete(r.orphanPreparesSigned, key)
	delete(r.orphanCommitsSigned, key)
}

// Normal-case protocol.

func (r *PBFTReplica) handleNormalCaseMessageLocked(msg PBFTMessage, out *[]PBFTOutbound, signed *PBFTSignedMessage) {
	switch msg.Type {
	case PBFTPrePrepare:
		r.handlePrePrepareLocked(msg, out, false, signed, nil)
	case PBFTPrepare:
		r.handlePrepareLocked(msg, out, signed)
	case PBFTCommit:
		r.handleCommitLocked(msg, out, signed)
	}
}

// Stage 1: PRE-PREPARE records the primary's proposed batch and emits PREPARE.
func (r *PBFTReplica) handlePrePrepareLocked(msg PBFTMessage, out *[]PBFTOutbound, fromNewView bool, signed *PBFTSignedMessage, newViewSigned *PBFTSignedMessage) {
	if r.inViewChange && !fromNewView {
		return
	}
	if msg.Source != r.Primary(msg.View) || msg.View != r.view {
		return
	}
	if !r.inWatermarkLocked(msg.Seq) {
		return
	}
	if !validPBFTPrePreparePayload(msg) {
		return
	}
	if !r.validPBFTPrePrepareRequestsLocked(msg, fromNewView) {
		return
	}
	key := pbftLogKey{view: msg.View, seq: msg.Seq}
	entry := r.log[key]
	if entry != nil && entry.PrePrepare != nil {
		if !bytes.Equal(entry.Digest, msg.Digest) {
			return
		}
		return
	}
	entry = r.entryLocked(msg.View, msg.Seq, msg.Digest)
	copied := msg
	copied.Batch = clonePBFTBatch(msg.Batch)
	entry.PrePrepare = &copied
	if signed != nil {
		copiedSigned := clonePBFTSignedMessage(*signed)
		entry.PrePrepareSigned = &copiedSigned
	}
	if newViewSigned != nil {
		copiedSigned := clonePBFTSignedMessage(*newViewSigned)
		entry.PrePrepareNewViewSigned = &copiedSigned
	}
	entry.Batch = clonePBFTBatch(msg.Batch)
	if !msg.Noop {
		r.ensureRequestTimerLocked()
	}
	r.mergeOrphansLocked(entry)

	if r.id != r.Primary(msg.View) {
		prepare := PBFTMessage{Type: PBFTPrepare, View: msg.View, Seq: msg.Seq, Digest: append([]byte(nil), msg.Digest...), Source: r.id}
		r.recordPrepareLocked(prepare, r.signPBFTMessageLocked(prepare))
		*out = append(*out, broadcastPBFT(prepare))
	}
	r.maybePreparedLocked(entry, out)
}

// Stage 2: PREPARE forms the prepared certificate and emits COMMIT.
func (r *PBFTReplica) handlePrepareLocked(msg PBFTMessage, out *[]PBFTOutbound, signed *PBFTSignedMessage) {
	if r.inViewChange {
		return
	}
	if msg.View != r.view || !r.validReplicaIDLocked(msg.Source) || msg.Source == r.Primary(msg.View) {
		return
	}
	if !r.inWatermarkLocked(msg.Seq) {
		return
	}
	entry := r.log[pbftLogKey{view: msg.View, seq: msg.Seq}]
	if entry == nil || entry.PrePrepare == nil {
		r.storeOrphanPrepareLocked(msg, signed)
		return
	}
	if !bytes.Equal(entry.Digest, msg.Digest) {
		return
	}
	r.recordPrepareLocked(msg, signed)
	r.maybePreparedLocked(entry, out)
}

// Stage 3: COMMIT forms the local commit certificate and executes in order.
func (r *PBFTReplica) handleCommitLocked(msg PBFTMessage, out *[]PBFTOutbound, signed *PBFTSignedMessage) {
	if r.inViewChange {
		return
	}
	if msg.View != r.view || !r.validReplicaIDLocked(msg.Source) {
		return
	}
	if !r.inWatermarkLocked(msg.Seq) {
		return
	}
	entry := r.log[pbftLogKey{view: msg.View, seq: msg.Seq}]
	if entry == nil || entry.PrePrepare == nil {
		r.storeOrphanCommitLocked(msg, signed)
		return
	}
	if !bytes.Equal(entry.Digest, msg.Digest) {
		return
	}
	r.recordCommitLocked(msg, signed)
	r.maybeCommitLocked(entry, out)
}
