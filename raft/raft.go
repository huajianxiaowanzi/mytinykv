// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raft

import (
	"errors"
	"math/rand"

	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// None is a placeholder node ID used when there is no leader.
const None uint64 = 0

// StateType represents the role of a node in a cluster.
type StateType uint64

const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
)

var stmap = [...]string{
	"StateFollower",
	"StateCandidate",
	"StateLeader",
}

func (st StateType) String() string {
	return stmap[uint64(st)]
}

// ErrProposalDropped is returned when the proposal is ignored by some cases,
// so that the proposer can be notified and fail fast.
var ErrProposalDropped = errors.New("raft proposal dropped")

// Config contains the parameters to start a raft.
type Config struct {
	// ID is the identity of the local raft. ID cannot be 0.
	ID uint64

	// peers contains the IDs of all nodes (including self) in the raft cluster. It
	// should only be set when starting a new raft cluster. Restarting raft from
	// previous configuration will panic if peers is set. peer is private and only
	// used for testing right now.
	peers []uint64

	// ElectionTick is the number of Node.Tick invocations that must pass between
	// elections. That is, if a follower does not receive any message from the
	// leader of current term before ElectionTick has elapsed, it will become
	// candidate and start an election. ElectionTick must be greater than
	// HeartbeatTick. We suggest ElectionTick = 10 * HeartbeatTick to avoid
	// unnecessary leader switching.
	ElectionTick int
	// HeartbeatTick is the number of Node.Tick invocations that must pass between
	// heartbeats. That is, a leader sends heartbeat messages to maintain its
	// leadership every HeartbeatTick ticks.
	HeartbeatTick int

	// Storage is the storage for raft. raft generates entries and states to be
	// stored in storage. raft reads the persisted entries and states out of
	// Storage when it needs. raft reads out the previous state and configuration
	// out of storage when restarting.
	Storage Storage
	// Applied is the last applied index. It should only be set when restarting
	// raft. raft will not return entries to the application smaller or equal to
	// Applied. If Applied is unset when restarting, raft might return previous
	// applied entries. This is a very application dependent configuration.
	Applied uint64
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("cannot use none as id")
	}

	if c.HeartbeatTick <= 0 {
		return errors.New("heartbeat tick must be greater than 0")
	}

	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("election tick must be greater than heartbeat tick")
	}

	if c.Storage == nil {
		return errors.New("storage cannot be nil")
	}

	return nil
}

// Progress represents a follower’s progress in the view of the leader. Leader maintains
// progresses of all followers, and sends entries to the follower based on its progress.
type Progress struct {
	Match, Next uint64
}

type Raft struct {
	id uint64

	Term uint64
	Vote uint64

	// the log
	RaftLog *RaftLog

	// log replication progress of each peers
	Prs map[uint64]*Progress

	// this peer's role
	State StateType

	// votes records
	votes map[uint64]bool

	// msgs need to send
	msgs []pb.Message

	// the leader id
	Lead uint64

	// heartbeat interval, should send
	heartbeatTimeout int
	// baseline of election interval
	electionTimeout int

	electionTimeoutRandomized int
	// number of ticks since it reached last heartbeatTimeout.
	// only leader keeps heartbeatElapsed.
	heartbeatElapsed int
	// Ticks since it reached last electionTimeout when it is leader or candidate.
	// Number of ticks since it reached last electionTimeout or received a
	// valid message from current leader when it is a follower.
	electionElapsed int

	// leadTransferee is id of the leader transfer target when its value is not zero.
	// Follow the procedure defined in section 3.10 of Raft phd thesis.
	// (https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)
	// (Used in 3A leader transfer)
	leadTransferee  uint64
	transferElapsed int // 用于计时 transfer 的时间

	// Only one conf change may be pending (in the log, but not yet
	// applied) at a time. This is enforced via PendingConfIndex, which
	// is set to a value >= the log index of the latest pending
	// configuration change (if any). Config changes are only allowed to
	// be proposed if the leader's applied index is greater than this
	// value.
	// (Used in 3A conf change)
	PendingConfIndex uint64
}

// newRaft return a raft peer with the given config
func newRaft(c *Config) *Raft {
	if err := c.validate(); err != nil {
		panic(err.Error())
	}
	// Your Code Here (2A).
	hs, conState, _ := c.Storage.InitialState()
	if c.peers == nil { //NOTE 不加这个过不了2B测试。 如果没有指定 peers，就从 Storage 中恢复 peers。 新集群开始时有c.peers, 重启就得从配置中恢复peers信息，ApplyConfChange 返回值，动态变化
		c.peers = conState.Nodes // ConfState 每次配置变更（AddNode/RemoveNode）后更新
	}
	raft := &Raft{
		id:               c.ID,
		RaftLog:          newLog(c.Storage),
		Prs:              make(map[uint64]*Progress),
		votes:            make(map[uint64]bool),
		heartbeatTimeout: c.HeartbeatTick,
		electionTimeout:  c.ElectionTick,
		electionElapsed:  c.ElectionTick + rand.Intn(c.ElectionTick), // 随机超时
		State:            StateFollower,
		Term:             hs.Term, // NOTE: 从 Storage 中恢复 term 和 vote
		Vote:             hs.Vote, // TestLeaderSyncFollowerLog2AB 测试用例要求重启后恢复之前的 vote
	}
	for _, peer := range c.peers {
		raft.Prs[peer] = &Progress{
			Match: 0,
			Next:  1,
		}
	}
	return raft
}

// sendAppend sends an append RPC with new entries (if any) and the
// current commit index to the given peer. Returns true if a message was sent.
func (r *Raft) sendAppend(to uint64) bool {
	// Your Code Here (2A).
	prevLogIndex := r.Prs[to].Next - 1            // NOTE: 重点！！！ 发送 AppendEntries 消息时，PrevLogIndex 是 follower 上日志不匹配的 index 的前一个位置
	prevTerm, err := r.RaftLog.Term(prevLogIndex) // 获取任期失败，说明日志已经被压缩，需要发送快照过来
	if err != nil {
		r.sendSnapshot(to)
		return false
	}

	m := pb.Message{
		MsgType: pb.MessageType_MsgAppend,
		To:      to,
		From:    r.id,
		Term:    r.Term,
		LogTerm: prevTerm, // NOTE follower收到append消息后会检查这个 prevTerm 是否和自己日志中 prevLogIndex 位置的日志 term 匹配，来判断日志是否匹配
		Index:   prevLogIndex,
		Commit:  r.RaftLog.committed, // NOTE  Leader 通过 Commit 字段告诉 Follower 哪些日志可以安全应用了
		Entries: make([]*pb.Entry, 0),
	}
	// 期望覆盖或者追加到 follower 上的日志集合
	nextEntries := r.RaftLog.entries[r.Prs[to].Next-r.RaftLog.dummyIndex:]
	for i := range nextEntries {
		m.Entries = append(m.Entries, &nextEntries[i])
	}
	r.msgs = append(r.msgs, m)
	return true
}

func (r *Raft) sendSnapshot(to uint64) {
	snapshot, err := r.RaftLog.storage.Snapshot() // 从持久化存储中获取最近的快照
	if err != nil {
		// 生成 Snapshot 的工作是由 region worker 异步执行的，如果 Snapshot 还没有准备好
		// 此时会返回 ErrSnapshotTemporarilyUnavailable 错误，此时 leader 应该放弃本次 Snapshot Request
		// 等待下一次再请求 storage 获取 snapshot（通常来说会在下一次 heartbeat response 的时候发送 snapshot）
		return
	}
	r.msgs = append(r.msgs, pb.Message{
		MsgType:  pb.MessageType_MsgSnapshot,
		From:     r.id,
		To:       to,
		Term:     r.Term,
		Snapshot: &snapshot,
	})
	r.Prs[to].Next = snapshot.Metadata.Index + 1
}

// sendHeartbeat sends a heartbeat RPC to the given peer.
func (r *Raft) sendHeartbeat(to uint64) {
	// Your Code Here (2A).
	m := pb.Message{
		MsgType: pb.MessageType_MsgHeartbeat,
		To:      to,
		From:    r.id,
		Term:    r.Term,
		Commit:  r.RaftLog.committed, // NOTE Leader 通过 Commit 字段告诉 Follower 哪些日志可以安全应用了
	}
	r.msgs = append(r.msgs, m)
	return
}

func (r *Raft) broadcastRequestVote() {
	// 发起投票
	if len(r.Prs) == 1 { // 只有自己一个节点，直接当选 leader
		r.becomeLeader()
		return
	}
	lastIndex := r.RaftLog.LastIndex()
	lastTerm, _ := r.RaftLog.Term(lastIndex)
	for id := range r.Prs {
		if id == r.id {
			continue
		}
		m := pb.Message{
			MsgType: pb.MessageType_MsgRequestVote,
			To:      id,
			From:    r.id,
			Term:    r.Term,
			Index:   lastIndex, // candidate 最后日志的 index
			LogTerm: lastTerm,  // candidate 最后日志的 term
		}
		r.msgs = append(r.msgs, m)
	}
}

// tick advances the internal logical clock by a single tick.
func (r *Raft) tick() {
	// Your Code Here (2A).
	r.heartbeatElapsed += 1
	r.electionElapsed += 1

	switch r.State {
	case StateFollower:
		if r.electionElapsed >= r.electionTimeoutRandomized { // 超时出发点选举， 讲msghup消息写入step， step里进行处理
			r.Step(pb.Message{
				MsgType: pb.MessageType_MsgHup,
				From:    r.id,
			})
		}
	case StateCandidate:
		if r.electionElapsed >= r.electionTimeoutRandomized { // NOTE: 使用随机超时时间
			r.Step(pb.Message{
				MsgType: pb.MessageType_MsgHup,
				From:    r.id,
			})
		}
	case StateLeader:
		if r.heartbeatElapsed >= r.heartbeatTimeout {
			for id := range r.Prs {
				if id == r.id {
					continue
				}
				r.sendHeartbeat(id)
			}
			r.heartbeatElapsed = 0
		}
	}
}

// becomeFollower transform this peer's state to Follower
func (r *Raft) becomeFollower(term uint64, lead uint64) {
	// Your Code Here (2A).
	r.Lead = lead
	r.Term = term
	r.State = StateFollower
	r.electionElapsed = 0
	r.electionTimeoutRandomized = r.electionTimeout + rand.Intn(r.electionTimeout) // NOTE 每次转换为 follower 都要重新随机化选举超时时间
	r.heartbeatElapsed = 0
	r.Vote = None // NOTE 转换为 follower 后重置投票记录, 不然无法通过测试 TestLeaderCycle2AA

}

// becomeCandidate transform this peer's state to candidate
func (r *Raft) becomeCandidate() {
	// Your Code Here (2A).
	r.Term += 1
	r.Vote = r.id
	r.State = StateCandidate
	r.electionElapsed = 0
	r.electionTimeoutRandomized = r.electionTimeout + rand.Intn(r.electionTimeout)
	r.heartbeatElapsed = 0
	r.votes = make(map[uint64]bool)
	r.votes[r.id] = true
}

// becomeLeader transform this peer's state to leader
// NOTE 不用发送心跳
func (r *Raft) becomeLeader() {
	// Your Code Here (2A).
	// NOTE: Leader should propose a noop entry on its term
	r.State = StateLeader
	r.Lead = r.id
	r.heartbeatElapsed = 0
	r.electionElapsed = 0

	for id := range r.Prs {
		if id == r.id {
			// Leader 自己：Match = LastIndex（已有日志都确认）
			r.Prs[id].Next = r.RaftLog.LastIndex() + 1
			r.Prs[id].Match = r.RaftLog.LastIndex()
		} else {
			// 其他节点：Match = 0（待确认）
			r.Prs[id].Next = r.RaftLog.LastIndex() + 1
			r.Prs[id].Match = 0
		}
	}
	r.Step(pb.Message{MsgType: pb.MessageType_MsgPropose, Entries: []*pb.Entry{{}}}) // NOTE leader 当选后追加一个空日志, 让日志复制机制把这个空日志复制到 follower 上, 以此来提交之前的日志, 通过测试 TestLeaderCycle2AA
}

// Step the entrance of handle message, see `MessageType`
// on `eraftpb.proto` for what msgs should be handled
func (r *Raft) Step(m pb.Message) error {
	// Your Code Here (2A).
	switch r.State {
	case StateFollower:
		switch m.MsgType {
		case pb.MessageType_MsgRequestVote:
			r.handleRequestVote(m)
		case pb.MessageType_MsgAppend:
			r.handleAppendEntries(m)
		case pb.MessageType_MsgHeartbeat:
			r.handleHeartbeat(m)
		case pb.MessageType_MsgSnapshot:
			r.handleSnapshot(m)
		case pb.MessageType_MsgHup:
			r.becomeCandidate()
			r.broadcastRequestVote()
		case pb.MessageType_MsgTimeoutNow: // 收到leader发来的立即开始选举
			r.handleTimeoutNowRequest(m) // MessageType_MsgHup
		case pb.MessageType_MsgTransferLeader:
			//Local Msg，用于上层请求转移 Leader
			//要求领导转移其领导权
			// 非 leader 收到领导权禅让消息，需要转发给 leader
			if r.Lead != None {
				m.To = r.Lead
				r.msgs = append(r.msgs, m)
			}
		}
	case StateCandidate:
		switch m.MsgType {
		case pb.MessageType_MsgRequestVote:
			r.handleRequestVote(m)
		case pb.MessageType_MsgRequestVoteResponse:
			r.handleRequestVoteResponse(m)
		case pb.MessageType_MsgAppend:
			r.handleAppendEntries(m)
		case pb.MessageType_MsgHeartbeat:
			r.handleHeartbeat(m)
		case pb.MessageType_MsgSnapshot:
			r.handleSnapshot(m)
		case pb.MessageType_MsgHup:
			r.becomeCandidate()
			r.broadcastRequestVote()
		case pb.MessageType_MsgTransferLeader:
			//Local Msg，用于上层请求转移 Leader
			//要求领导转移其领导权
			// 非 leader 收到领导权禅让消息，需要转发给 leader
			if r.Lead != None {
				m.To = r.Lead
				r.msgs = append(r.msgs, m)
			}
		}
	case StateLeader:
		switch m.MsgType {
		case pb.MessageType_MsgRequestVote:
			r.handleRequestVote(m)
		case pb.MessageType_MsgPropose: // NOTE: leader 收到 MsgPropose 消息后追加日志并广播给 follower
			r.handlePropose(m)
		case pb.MessageType_MsgAppendResponse: // NOTE: leader 收到 MsgAppendResponse 消息后更新 follower 的进度，并根据 follower 的进度进行日志提交
			r.handleAppendResponse(m)
		case pb.MessageType_MsgAppend:
			r.handleAppendEntries(m)
		case pb.MessageType_MsgHeartbeat:
			r.handleHeartbeat(m)
		case pb.MessageType_MsgHeartbeatResponse: // NOTE leader 收到心跳回复，如果回复拒绝了，说明 follower 的 term 比 leader 大了，leader 要变成 follower；如果回复接受了，说明 follower 的日志落后了，leader 继续发送 AppendEntries 消息
			r.handleHeartbeatResponse(m)
		case pb.MessageType_MsgSnapshot:
			r.handleSnapshot(m)
		case pb.MessageType_MsgTransferLeader: // 上层发给leader，要求其禅让
			r.handleTransferLeader(m)
		case pb.MessageType_MsgBeat: // NOTE: leader 收到 MsgBeat 消息后向所有 follower 发送心跳, 供测试使用
			// 向所有 follower 发送心跳
			for id := range r.Prs {
				if id != r.id {
					r.sendHeartbeat(id)
				}
			}
		}
	}
	return nil
}

func (r *Raft) handleTransferLeader(m pb.Message) {
	// 判断消息发送者是否在集群中
	if _, ok := r.Prs[m.From]; !ok {
		return
	}
	// 如果要禅让给leader自己，拒绝。 m.From 就是要新leader
	if m.From == r.id {
		return
	}
	// 判断是否有转让流程正在进行，如果是相同节点的转让流程就返回，否则的话终止上一个转让流程
	if r.leadTransferee != None {
		if r.leadTransferee == m.From { // 此前就有 这个禅让请求，所有停止第二个禅让。
			return
		}
		r.leadTransferee = None // 丢弃之前的 禅让请求
	}
	r.leadTransferee = m.From
	r.transferElapsed = 0
	if r.Prs[m.From].Match == r.RaftLog.LastIndex() { // 发送者的日志和leader相同， 直接禅让
		r.sendTimeoutNow(m.From)
	} else {
		r.sendAppend(m.From) // 同步新日志，Leader在接收到日志复制的response的时候继续禅让
	}
}

// 3A
func (r *Raft) sendTimeoutNow(to uint64) {
	// 发送任期超时消息， follower收到这个消息，立马开始选举
	r.msgs = append(r.msgs, pb.Message{MsgType: pb.MessageType_MsgTimeoutNow, From: r.id, To: to})
}

// 3A
func (r *Raft) handleTimeoutNowRequest(m pb.Message) {
	if _, ok := r.Prs[r.id]; !ok {
		return
	}
	// 直接发起选举
	r.Step(pb.Message{MsgType: pb.MessageType_MsgHup})
}

func (r *Raft) handleAppendResponse(m pb.Message) {
	if m.Term > r.Term {
		r.becomeFollower(m.Term, r.Lead)
		return
	}
	if m.Reject {
		// Follower 拒绝，日志不匹配，根据 follower 返回的 index 更新 Next
		// follower 返回的是可能匹配的位置的前一个，所以 Next = m.Index + 1
		r.Prs[m.From].Next = m.Index + 1
		r.sendAppend(m.From) // 重新发送 AppendEntries 消息
		return
	}
	// Follower 接受了，更新 Match 和 Next
	r.Prs[m.From].Next = m.Index + 1
	r.Prs[m.From].Match = m.Index
	// 检查是否可以推进 committed
	oldCommitted := r.RaftLog.committed
	r.updateCommit()
	if r.RaftLog.committed > oldCommitted {
		r.broadcastAppendEntry() // NOTE committed 发生变化了，说明有新的日志可以提交了，广播 AppendEntries 消息让 follower 也提交
	}

	// 3A
	// 由于follower 的日志不是最新的，所以leader没法禅让，leader给follower append日志，当leader收到 append的响应时， 继续禅让
	if r.leadTransferee == m.From && r.Prs[m.From].Match == r.RaftLog.LastIndex() {
		// AppendEntryResponse 回复来自 leadTransferee，检查日志是否是最新的
		// 如果 leadTransferee 达到了最新的日志则立即发起领导权禅让
		r.sendTimeoutNow(m.From)
	}
}

// 是更新 Leader 的 committed 索引
// TODO 待优化.md
func (r *Raft) updateCommit() {
	// 找到大多数节点都确认的 index
	// 遍历所有可能的 commit index，看是否超过半数
	for idx := r.RaftLog.LastIndex(); idx > r.RaftLog.committed; idx-- {
		count := 0
		for id := range r.Prs {
			if r.Prs[id].Match >= idx {
				count++
			}
		}
		if count > len(r.Prs)/2 {
			// 还需要检查这条日志的 term 是否是当前 term
			term, _ := r.RaftLog.Term(idx)
			if term == r.Term {
				r.RaftLog.committed = idx
				break
			}
		}
	}
}

// NOTE handlePropose 追加从上层应用接收到的新日志，并广播给 follower
func (r *Raft) handlePropose(m pb.Message) {
	r.appendEntry(m.Entries) // 追加日志到 leader 的日志中, 还没有提交
	// leader 处于领导权禅让，停止接收新的请求
	if r.leadTransferee != None {
		return
	}
	r.Prs[r.id].Match = r.RaftLog.LastIndex()
	r.Prs[r.id].Next = r.RaftLog.LastIndex() + 1
	if len(r.Prs) == 1 { // 如果是单节点，直接commit
		r.RaftLog.committed = r.RaftLog.LastIndex() // NOTE: 单节点直接 commit
	} else { // 多节点，广播日志给follower
		r.broadcastAppendEntry()
	}
}

func (r *Raft) broadcastAppendEntry() {
	for id := range r.Prs {
		if id == r.id {
			continue
		}
		r.sendAppend(id)
	}
}

func (r *Raft) appendEntry(ents []*pb.Entry) {
	for _, ent := range ents {
		ent.Index = r.RaftLog.LastIndex() + 1
		ent.Term = r.Term
		r.RaftLog.entries = append(r.RaftLog.entries, *ent)
	}
}

// 候选者给follower发起投票请求，follower收到后进行处理
func (r *Raft) handleRequestVote(m pb.Message) {
	if m.Term < r.Term {
		// candidate term 更低，拒绝
		r.msgs = append(r.msgs, pb.Message{
			From:    r.id,
			To:      m.From,
			Term:    r.Term,
			MsgType: pb.MessageType_MsgRequestVoteResponse,
			Reject:  true,
		})
		return
	}
	if m.Term > r.Term {
		r.becomeFollower(m.Term, None)
	}

	// 检查 candidate 的日志是否至少和自己一样新
	// Raft 论文: voter 拒绝投票如果自己的日志比 candidate 更新
	lastIndex := r.RaftLog.LastIndex()
	lastTerm, _ := r.RaftLog.Term(lastIndex)
	logOK := m.LogTerm > lastTerm || (m.LogTerm == lastTerm && m.Index >= lastIndex)

	canVote := r.Vote == None || r.Vote == m.From
	if canVote && logOK {
		r.Vote = m.From
	}

	r.msgs = append(r.msgs, pb.Message{
		From:    r.id,
		To:      m.From,
		Term:    r.Term,
		MsgType: pb.MessageType_MsgRequestVoteResponse,
		Reject:  !(canVote && logOK),
	})
}

// pb.Message{From: id, To: 1, Term: r.Term, MsgType: pb.MessageType_MsgRequestVoteResponse, Reject: !vote})
// 候选者收到follower的投票回复，进行处理
func (r *Raft) handleRequestVoteResponse(m pb.Message) {
	if m.Term < r.Term {
		return
	}
	if m.Term > r.Term {
		r.becomeFollower(m.Term, None)
		return
	}
	// 记录投票
	if !m.Reject {
		r.votes[m.From] = true
	} else {
		r.votes[m.From] = false
	}

	// 统计得票数
	granted := 0
	rejected := 0
	for _, vote := range r.votes {
		if vote {
			granted++
		} else {
			rejected++
		}
	}

	// 计算仲裁数
	quorum := len(r.Prs)/2 + 1

	// 得票超过多数，当选 leader
	if granted >= quorum {
		r.becomeLeader()
	}
	// 拒绝票超过多数，回到 follower
	if rejected >= quorum {
		r.becomeFollower(r.Term, None)
	}
}

// handleAppendEntries handle AppendEntries RPC request
// TODO 待优化.md， 目前的实现过于简单，效率不高， 可以通过二分查找来优化日志匹配的效率，follower返回第一个冲突的日志的 index 和 term，leader 根据这个信息来回退日志，直到找到匹配的日志为止
func (r *Raft) handleAppendEntries(m pb.Message) {
	// Your Code Here (2A).
	if m.Term < r.Term {
		r.msgs = append(r.msgs, pb.Message{
			From:    r.id,
			To:      m.From,
			Term:    r.Term,
			MsgType: pb.MessageType_MsgAppendResponse,
			Reject:  true,
		})
		return
	}

	r.becomeFollower(m.Term, m.From)

	if m.Index > 0 {
		localTerm, err := r.RaftLog.Term(m.Index)
		if err != nil || localTerm != m.LogTerm { // 日志不匹配，拒绝
			// 返回一个能帮助 leader 回退的 index
			// 如果 prevLogIndex > follower lastIndex，返回 lastIndex
			// 否则返回 prevLogIndex - 1，让 leader 每次都能前进
			rejectIndex := m.Index
			if rejectIndex > r.RaftLog.LastIndex() {
				rejectIndex = r.RaftLog.LastIndex()
			} else {
				rejectIndex = m.Index - 1
			}
			r.msgs = append(r.msgs, pb.Message{
				From:    r.id,
				To:      m.From,
				Term:    r.Term,
				MsgType: pb.MessageType_MsgAppendResponse,
				Reject:  true,
				Index:   rejectIndex,
			})
			return
		}
	}
	// 日志匹配，追加日志
	for _, entry := range m.Entries {
		if entry.Index <= r.RaftLog.LastIndex() {
			// 已有此 index 的日志，检查是否冲突
			localTerm, _ := r.RaftLog.Term(entry.Index)
			if localTerm != entry.Term {
				// 冲突，删除从这里开始的日志
				r.RaftLog.entries = r.RaftLog.entries[:entry.Index-r.RaftLog.dummyIndex]
				r.RaftLog.entries = append(r.RaftLog.entries, *entry)
				// 更新 stabled：被覆盖的日志变成 unstable
				if entry.Index <= r.RaftLog.stabled {
					r.RaftLog.stabled = entry.Index - 1
				}
			}
			// term 相同，跳过（已有）
		} else {
			// 新日志，追加
			r.RaftLog.entries = append(r.RaftLog.entries, *entry)
		}
	}

	// 更新commited
	if m.Commit > r.RaftLog.committed { // NOTE: leader 通过 Commit 字段告诉 follower 哪些日志可以安全应用了，follower 收到后更新自己的 committed，提交之前需要检查一下 m.Commit 是否超过了自己日志的最后 index，不能提交没有的日志
		lastNewIndex := m.Index + uint64(len(m.Entries))
		r.RaftLog.committed = min(m.Commit, lastNewIndex)
	}
	r.msgs = append(r.msgs, pb.Message{
		From:    r.id,
		To:      m.From,
		Term:    r.Term,
		MsgType: pb.MessageType_MsgAppendResponse,
		Reject:  false,
		Index:   r.RaftLog.LastIndex(), // 返回 follower 实际的 lastIndex
	})
}

// handleHeartbeat handle Heartbeat RPC request
// 接收心跳包，重置超时，称为跟随者，回发心跳包的resp
func (r *Raft) handleHeartbeat(m pb.Message) {
	// Your Code Here (2A).
	heartBeatResp := pb.Message{
		MsgType: pb.MessageType_MsgHeartbeatResponse,
		From:    r.id,
		To:      m.From,
		Term:    r.Term,
		Commit:  r.RaftLog.committed, // 如果leader的committed大于follower的，说明有新的日志可以提交了，告诉leader自己的committed，让leader知道可以提交哪些日志了
	}
	if r.Term > m.Term { // 比leader的term还大， leader收到后要变成follower
		heartBeatResp.Reject = true
	} else {
		r.becomeFollower(m.Term, m.From)
	}
	r.msgs = append(r.msgs, heartBeatResp)
}

func (r *Raft) handleHeartbeatResponse(m pb.Message) {
	if m.Reject {
		r.becomeFollower(m.Term, m.From)
	} else {
		if r.Prs[m.From].Match < r.RaftLog.LastIndex() { //NOTE 重要！！！ 如果 follower 的日志落后了，说明有新的日志可以复制了，leader 继续发送 AppendEntries 消息
			r.sendAppend(m.From)
		}
	}
}

// handleSnapshot handle Snapshot RPC request
func (r *Raft) handleSnapshot(m pb.Message) {
	// Your Code Here (2C).
	resp := pb.Message{
		MsgType: pb.MessageType_MsgAppendResponse,
		From:    r.id,
		To:      m.From,
		Term:    r.Term,
	}
	meta := m.Snapshot.Metadata
	// 1.如果 term 小于自身的 term 直接拒绝这次快照的数据
	if m.Term < r.Term {
		resp.Reject = true
	} else if r.RaftLog.committed >= meta.Index { // 2. 如果已经提交的日志大于等于快照中的日志，也需要拒绝这次快照
		resp.Reject = true
		resp.Index = r.RaftLog.committed // 告诉leader我已经提交到这里了
	} else {
		r.becomeFollower(m.Term, m.From)
		r.RaftLog.dummyIndex = meta.Index + 1
		r.RaftLog.committed = meta.Index
		r.RaftLog.applied = meta.Index
		r.RaftLog.stabled = meta.Index
		r.RaftLog.pendingSnapshot = m.Snapshot // NOTE Raft层只更新元数据， 实际持久化由上层 raftstore负责,这里只是暂存快照
		r.RaftLog.entries = make([]pb.Entry, 0)
		// 同步集群配置信息
		r.Prs = make(map[uint64]*Progress)
		for _, id := range meta.ConfState.Nodes {
			r.Prs[id] = &Progress{Next: r.RaftLog.LastIndex() + 1}
		}
		resp.Index = meta.Index
	}
	r.msgs = append(r.msgs, resp)
}

// addNode add a new node to raft group
func (r *Raft) addNode(id uint64) {
	// Your Code Here (3A).
	if _, ok := r.Prs[id]; !ok {
		r.Prs[id] = &Progress{Next: r.RaftLog.LastIndex() + 1}
		r.PendingConfIndex = None // 清除 PendingConfIndex 表示当前没有未完成的配置更新
	}

}

// removeNode remove a node from raft group
func (r *Raft) removeNode(id uint64) {
	// Your Code Here (3A).
	if _, ok := r.Prs[id]; !ok {
		return
	}
	// 从 Prs 删除节点 → 集群成员减少
	delete(r.Prs, id)
	// 如果移除的节点是领导权转移目标，取消转移
	if r.leadTransferee == id {
		r.leadTransferee = None
	}
	// 移除节点会降低多数派门槛，可能导致之前无法提交的日志现在可以提交了
	if r.State == StateLeader {
		oldCommitted := r.RaftLog.committed
		r.updateCommit() // Leader 更新 committed 索引，找到大多数节点都已确认的最高日志索引。
		if r.RaftLog.committed > oldCommitted {
			r.broadcastAppendEntry()
		}
	}
}
