#pragma once

#include <cstdint>
#include <vector>
#include <chrono>
#include <random>
#include <thread>
#include <mutex>
#include <atomic>
#include <condition_variable>
#include <optional>
#include <unordered_map>

#include "tamcon/client/raft_client.h"
#include "tamcon/commit/raft_commit.h"
#include "tamcon/constants/raft_node_roles.h"
#include "tamcon/models/raft_models.h"

namespace tamcon {

/**
 * Core Raft consensus state machine.
 *
 * Manages leader election, term tracking, and vote handling for a single
 * shard group. One RaftNode instance per shard group the node participates in.
 * Pure logic — no network or gRPC dependency; the node layer handles RPCs.
 */
class RaftNode {

public:
    /**
     * Construct a Raft node with its ID and the IDs of all peers in the shard group.
     * Starts as FOLLOWER with a randomized election timeout (5000-10000ms).
     *
     * @param node_id    Unique identifier for this node.
     * @param peer_IDs of all other nodes in this shard group (not including self).
     * @param raft_client_ptr Transport layer for sending RPCs to peers.
     */
    RaftNode(const uint32_t node_id, const std::vector<uint32_t> peer_ids, 
            IRaftOutboundClientPtr raft_client_ptr,
            IRaftCommitStateHandlerPtr raft_commit_state_handler_ptr);

    /**
     * Handle an incoming vote request from a candidate.
     * Grants vote if: candidate's term >= ours, we haven't voted this term
     * (or already voted for this candidate), and candidate's log is at least
     * as up-to-date as ours. Resets election timer on vote grant.
     *
     * @param vote_req The incoming vote request from a candidate.
     * @return VoteResponse with current term and whether vote was granted.
     */
    VoteResponse handle_vote_request(const VoteRequest& vote_req);

    /**
     * Handle an incoming AppendEntries RPC from a leader.
     * Serves as both heartbeat and log replication. Resets election timer
     * on valid request. Rejects if leader's term is stale.
     *
     * @param append_entries_req The incoming request from a leader.
     * @return AppendEntriesResponse with current term and success status.
     */
    AppendEntriesResponse handle_append_entries(const AppendEntriesRequest& append_entries_req);
    
    /**
     * Submit data for replication. Appends to Raft log, replicates to followers,
     * commits on majority ack, applies via commit handler callback.
     * Rejects if not leader — returns leader hint for redirect.
     *
     * @param datum Opaque byte payload to replicate.
     * @return WriteResponse with success status and leader hint.
     */
    WriteResponse submit(Datum& datum);

    /** Destructor. Signals shutdown, wakes background thread, joins it. */
    ~RaftNode();

private:
    /** Reset the election timer to now + a fresh random timeout. */
    void reset_tick_timer(std::optional<std::chrono::milliseconds> timeout = std::nullopt);

    /** Transition to CANDIDATE, increment term, vote for self, and request votes from all peers. */
    void start_election();

    /** Step down to FOLLOWER when a higher term is observed. Resets voted_for. */
    void higher_term_step_down(const uint64_t term);

    /**
     * Record a vote for the given candidate. Resets election timer.
     *
     * @param candidate_id The node ID to vote for.
     */
    void vote(const uint32_t candidate_id);

    /**
     * Apply committed log entries via the commit handler.
     *
     * @param prev_commit_index_of_node The previous commit index before this batch.
     */
    void commit(const uint64_t prev_commit_index_of_node);

    /**
     * Background thread loop. Sleeps until election timeout expires,
     * then triggers start_election(). Exits when _shutdown is set.
     */
    void tick();

    /** Send empty AppendEntries (heartbeat) to all followers. Steps down if any responds with higher term. */
    void send_heartbeats(); 

    /**
     * Broadcast vote requests to all peers via RaftOutboundClient.
     * Counts responses and becomes LEADER if majority grants.
     */
    std::vector<VoteResponse> send_vote_requests(std::unique_lock<std::mutex>& lock);

    /** Check if vote responses contain a majority. Uses cluster size, not response count. */
    bool received_majority_votes(const std::vector<VoteResponse>& vote_responses);

    /** Check if AppendEntries responses contain a majority ack. */
    bool received_majority_append_acks(AppendEntriesRequest& append_entries_req, const std::unordered_map<uint32_t, AppendEntriesResponse>);

    /** Returns {last_term, last_log_index} from the log tail, or {0, 0} if empty. */
    std::pair<uint64_t, uint64_t> last_log_info();

    /**
     */
    void prepare_leader();

    
    // Node Related Fields 
    uint32_t _node_id;
    uint32_t _peer_count;
    RaftNodeRole _node_role;
    uint32_t _leader_node;

    // Election related fields 
    uint64_t _term;
    uint32_t _voted_for;
    uint64_t _commit_index;

    std::chrono::milliseconds _election_timeout;
    std::chrono::steady_clock::time_point _last_heartbeat;

    // Background Threads Constructs 
    std::thread _election_thread;
    std::mutex _raft_mutex;
    std::condition_variable _election_cond_var;
    bool _election_timer_reset;
    std::atomic<bool> _shutdown;

    // Backtracking
    std::vector<uint32_t> _peer_ids;
    std::unordered_map<uint32_t, uint64_t> _follower_next_log_index;
    std::unordered_map<uint32_t, uint64_t> _follower_last_acked_log_index;

    // TODO
    std::thread commit_thread;
    
    std::vector<LogEntry> _logs;
    const static uint32_t NONE = UINT32_MAX;

    /**
     * For random election timeout generation
     */
    std::mt19937 _rng;
    std::uniform_int_distribution<int> _rand_election_timeout;
    const std::chrono::milliseconds _LEADER_HB_INTERVAL;

    IRaftOutboundClientPtr _raft_outbound_client_ptr;
    IRaftCommitStateHandlerPtr _raft_commit_state_handler_ptr;
}; 

typedef std::shared_ptr<RaftNode> RaftNodePtr;
}
