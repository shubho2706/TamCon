#pragma once 

#include <cstdint>
#include <vector>

namespace tamcon {

/** Candidate's request for a vote during leader election. */
struct VoteRequest {
    uint64_t term;
    uint32_t candidate_id;
    uint64_t last_log_index;
    uint64_t last_log_term;
};

/** Response to a vote request — includes current term and whether vote was granted. */
struct VoteResponse {
    uint64_t term;
    bool vote;
};

/** Payload carried in a Raft log entry */
struct Datum { 
    std::vector<uint8_t> data;
};

/** A single entry in the Raft log — represents one replicated command. */
struct LogEntry { 
    uint64_t term;
    uint64_t log_index;
    Datum datum;
};

/** Leader's request to replicate log entries and/or send a heartbeat. */
struct AppendEntriesRequest { 
    uint64_t leader_term;
    uint32_t leader_id;
    uint64_t prev_log_index;
    uint64_t prev_log_term;
    uint64_t leader_commit_index;
    std::vector<LogEntry> logs;
};

struct ResponseMetadata {
    uint32_t node_id;
};

/** Response to an AppendEntries RPC — includes current term and success status. */
struct AppendEntriesResponse {
    uint64_t term; 
    bool success;
    ResponseMetadata follower_hint;
};

/** Response to a write request — indicates success, leader status, and leader hint for redirect. */
struct WriteResponse {
    bool success;
    ResponseMetadata leader_id_hint;
};

}
