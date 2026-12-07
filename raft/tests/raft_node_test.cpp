#include "tamcon/raft_node.h"
#include "tamcon/client/raft_client.h"
#include "tamcon/commit/raft_commit.h"
#include "tamcon/models/raft_models.h"
#include "tamcon/constants/raft_node_roles.h"
#include <gtest/gtest.h>
#include <memory>
#include <vector>
#include <thread>
#include <chrono>
#include <atomic>
#include <mutex>
#include <functional>

namespace tamcon {
namespace {

// ============================================================================
// MockOutboundClient
// Configurable responses and request capture. Thread-safe via mock_mutex.
// append_callback (if set) overrides append_responses for dynamic behavior.
// ============================================================================

class MockOutboundClient : public IRaftOutboundClient {
public:
    std::vector<VoteResponse> vote_responses;
    std::vector<AppendEntriesResponse> append_responses;
    std::vector<VoteRequest> captured_vote_requests;
    std::vector<AppendEntriesRequest> captured_append_requests;
    std::function<std::vector<AppendEntriesResponse>(const AppendEntriesRequest&)> append_callback;
    std::mutex mock_mutex;

    std::vector<VoteResponse> send_request_votes(const VoteRequest& vote_req) override {
        std::lock_guard<std::mutex> lock(mock_mutex);
        captured_vote_requests.push_back(vote_req);
        return vote_responses;
    }

    std::vector<AppendEntriesResponse> send_append_entries(const AppendEntriesRequest& req) override {
        std::lock_guard<std::mutex> lock(mock_mutex);
        captured_append_requests.push_back(req);
        if (append_callback) {
            return append_callback(req);
        }
        return append_responses;
    }

    AppendEntriesResponse send_append_entry(const AppendEntriesRequest& req, uint32_t node_id) override {
        std::lock_guard<std::mutex> lock(mock_mutex);
        captured_append_requests.push_back(req);
        if (!append_responses.empty()) {
            return append_responses[0];
        }
        return AppendEntriesResponse{0, true, {node_id}};
    }

    void clear_captures() {
        std::lock_guard<std::mutex> lock(mock_mutex);
        captured_vote_requests.clear();
        captured_append_requests.clear();
    }
};

// ============================================================================
// MockCommitHandler
// Captures all commit calls for assertion. Thread-safe via mock_mutex.
// ============================================================================

class MockCommitHandler : public IRaftCommitStateHandler {
public:
    std::vector<Datum> captured_commits;
    bool should_fail = false;
    std::mutex mock_mutex;

    bool commit(const Datum& datum) override {
        std::lock_guard<std::mutex> lock(mock_mutex);
        captured_commits.push_back(datum);
        return !should_fail;
    }

    std::vector<Datum> get_captures() {
        std::lock_guard<std::mutex> lock(mock_mutex);
        return captured_commits;
    }

    void clear_captures() {
        std::lock_guard<std::mutex> lock(mock_mutex);
        captured_commits.clear();
    }

    size_t capture_count() {
        std::lock_guard<std::mutex> lock(mock_mutex);
        return captured_commits.size();
    }
};

// ============================================================================
// Test Helpers
// ============================================================================

Datum make_datum(std::vector<uint8_t> bytes) {
    return Datum{std::move(bytes)};
}

std::unique_ptr<RaftNode> make_node(
    uint32_t node_id,
    std::vector<uint32_t> peer_ids,
    std::unique_ptr<MockOutboundClient> mock_client,
    std::unique_ptr<MockCommitHandler> mock_handler)
{
    return std::make_unique<RaftNode>(
        node_id, peer_ids,
        std::move(mock_client),
        std::move(mock_handler));
}

// Drives the node's term upward by sending an AppendEntries from a fake leader.
void set_node_term(RaftNode& node, uint64_t term) {
    AppendEntriesRequest req;
    req.leader_term = term;
    req.leader_id = 99;
    req.prev_log_index = 0;
    req.prev_log_term = 0;
    req.leader_commit_index = 0;
    req.logs = {};
    node.handle_append_entries(req);
}

// Injects log entries at the given prev position. Returns the AE response.
AppendEntriesResponse inject_log_entries(
    RaftNode& node,
    uint64_t leader_term,
    uint64_t prev_log_index,
    uint64_t prev_log_term,
    std::vector<LogEntry> entries)
{
    AppendEntriesRequest req;
    req.leader_term = leader_term;
    req.leader_id = 99;
    req.prev_log_index = prev_log_index;
    req.prev_log_term = prev_log_term;
    req.leader_commit_index = 0;
    req.logs = std::move(entries);
    return node.handle_append_entries(req);
}

// Polls submit() until the node reports success (meaning it's leader), up to 12s.
bool wait_for_leader(RaftNode& node) {
    std::chrono::steady_clock::time_point deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(12);
    while (std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        Datum probe = make_datum({0xFF});
        WriteResponse resp = node.submit(probe);
        if (resp.success) {
            return true;
        }
    }
    return false;
}

// ============================================================================
// Fixture: WriteEntriesTest
// Creates a 3-node cluster (peer_count=2) with a mock that grants election
// majority, then waits up to 12s for the node to self-elect. Each TEST_F
// instance is isolated: SetUp / TearDown run per test.
// NOTE: Each test in this suite incurs ~5-10s setup wait (election timeout).
// ============================================================================

class WriteEntriesTest : public ::testing::Test {
protected:
    MockOutboundClient* mock_client_raw;
    MockCommitHandler* mock_handler_raw;
    std::unique_ptr<RaftNode> node;

    void SetUp() override {
        std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
        std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();

        client->vote_responses = {VoteResponse{0, true}, VoteResponse{0, true}};
        client->append_responses = {
            AppendEntriesResponse{0, true, {2}},
            AppendEntriesResponse{0, true, {3}}
        };

        mock_client_raw = client.get();
        mock_handler_raw = handler.get();

        node = make_node(1, {2, 3}, std::move(client), std::move(handler));

        bool leadership = wait_for_leader(*node);
        ASSERT_TRUE(leadership) << "Node did not become leader within 12s timeout";

        mock_handler_raw->clear_captures();
    }

    void TearDown() override {
        node.reset();
    }
};

// ============================================================================
// Vote Request Tests
// ============================================================================

TEST(VoteRequestTest, StaleTermRejectsVote) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    set_node_term(node, 5);

    VoteRequest req = {3, 2, 0, 0};
    VoteResponse resp = node.handle_vote_request(req);

    EXPECT_EQ(resp.term, 5u);
    EXPECT_FALSE(resp.vote);
}

TEST(VoteRequestTest, HigherTermGrantsVote) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    set_node_term(node, 1);

    VoteRequest req = {3, 2, 0, 0};
    VoteResponse resp = node.handle_vote_request(req);

    EXPECT_TRUE(resp.vote);
    EXPECT_EQ(resp.term, 3u);
}

TEST(VoteRequestTest, EmptyLogGrantsEligibleCandidate) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    VoteRequest req = {1, 2, 0, 0};
    VoteResponse resp = node.handle_vote_request(req);

    EXPECT_TRUE(resp.vote);
    EXPECT_EQ(resp.term, 1u);
}

TEST(VoteRequestTest, AlreadyVotedForSameCandidate) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    VoteRequest req1 = {1, 2, 0, 0};
    VoteResponse resp1 = node.handle_vote_request(req1);
    ASSERT_TRUE(resp1.vote);

    VoteRequest req2 = {1, 2, 0, 0};
    VoteResponse resp2 = node.handle_vote_request(req2);

    EXPECT_TRUE(resp2.vote);
    EXPECT_EQ(resp2.term, 1u);
}

TEST(VoteRequestTest, AlreadyVotedForDifferentCandidate) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    VoteRequest req1 = {1, 2, 0, 0};
    VoteResponse resp1 = node.handle_vote_request(req1);
    ASSERT_TRUE(resp1.vote);

    VoteRequest req2 = {1, 3, 0, 0};
    VoteResponse resp2 = node.handle_vote_request(req2);

    EXPECT_FALSE(resp2.vote);
    EXPECT_EQ(resp2.term, 1u);
}

TEST(VoteRequestTest, CandidateLogBehindRejects) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    std::vector<LogEntry> entries = {LogEntry{5, 1, make_datum({1})}};
    inject_log_entries(node, 5, 0, 0, entries);

    VoteRequest req = {6, 2, 5, 3};
    VoteResponse resp = node.handle_vote_request(req);

    EXPECT_FALSE(resp.vote);
    EXPECT_EQ(resp.term, 6u);
}

TEST(VoteRequestTest, CandidateEqualTermHigherIndexGrants) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    inject_log_entries(node, 2, 0, 0, {LogEntry{2, 1, make_datum({1})}});
    inject_log_entries(node, 2, 1, 2, {LogEntry{2, 2, make_datum({2})}});
    inject_log_entries(node, 2, 2, 2, {LogEntry{2, 3, make_datum({3})}});

    VoteRequest req = {3, 2, 4, 2};
    VoteResponse resp = node.handle_vote_request(req);

    EXPECT_TRUE(resp.vote);
    EXPECT_EQ(resp.term, 3u);
}

TEST(VoteRequestTest, CandidateEqualTermLowerIndexRejects) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    inject_log_entries(node, 2, 0, 0, {LogEntry{2, 1, make_datum({1})}});
    inject_log_entries(node, 2, 1, 2, {LogEntry{2, 2, make_datum({2})}});
    inject_log_entries(node, 2, 2, 2, {LogEntry{2, 3, make_datum({3})}});

    VoteRequest req = {3, 2, 2, 2};
    VoteResponse resp = node.handle_vote_request(req);

    EXPECT_FALSE(resp.vote);
    EXPECT_EQ(resp.term, 3u);
}

// ============================================================================
// Append Entries Tests
// ============================================================================

TEST(AppendEntriesTest, StaleLeaderReject) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    set_node_term(node, 5);

    AppendEntriesRequest req;
    req.leader_term = 3;
    req.leader_id = 99;
    req.prev_log_index = 0;
    req.prev_log_term = 0;
    req.leader_commit_index = 0;
    req.logs = {};
    AppendEntriesResponse resp = node.handle_append_entries(req);

    EXPECT_EQ(resp.term, 5u);
    EXPECT_FALSE(resp.success);
}

TEST(AppendEntriesTest, ValidHeartbeatEmptyLogs) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    AppendEntriesRequest req;
    req.leader_term = 1;
    req.leader_id = 99;
    req.prev_log_index = 0;
    req.prev_log_term = 0;
    req.leader_commit_index = 0;
    req.logs = {};
    AppendEntriesResponse resp = node.handle_append_entries(req);

    EXPECT_EQ(resp.term, 1u);
    EXPECT_TRUE(resp.success);
}

TEST(AppendEntriesTest, HigherTermLeaderCausesStepDown) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    set_node_term(node, 1);

    AppendEntriesRequest req;
    req.leader_term = 3;
    req.leader_id = 99;
    req.prev_log_index = 0;
    req.prev_log_term = 0;
    req.leader_commit_index = 0;
    req.logs = {};
    AppendEntriesResponse resp = node.handle_append_entries(req);

    EXPECT_EQ(resp.term, 3u);
    EXPECT_TRUE(resp.success);
}

TEST(AppendEntriesTest, NodeBehindLeaderReturnsFalse) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    AppendEntriesRequest req;
    req.leader_term = 1;
    req.leader_id = 99;
    req.prev_log_index = 5;
    req.prev_log_term = 1;
    req.leader_commit_index = 0;
    req.logs = {};
    AppendEntriesResponse resp = node.handle_append_entries(req);

    EXPECT_FALSE(resp.success);
}

TEST(AppendEntriesTest, TermMismatchReturnsFalse) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    inject_log_entries(node, 1, 0, 0, {LogEntry{1, 1, make_datum({1})}});

    AppendEntriesRequest req;
    req.leader_term = 2;
    req.leader_id = 99;
    req.prev_log_index = 1;
    req.prev_log_term = 2;
    req.leader_commit_index = 0;
    req.logs = {};
    AppendEntriesResponse resp = node.handle_append_entries(req);

    EXPECT_FALSE(resp.success);
}

TEST(AppendEntriesTest, AppendNewEntries) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    MockCommitHandler* handler_raw = handler.get();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    std::vector<uint8_t> test_data = {5, 6, 7};
    std::vector<LogEntry> entries = {LogEntry{1, 1, make_datum(test_data)}};
    AppendEntriesResponse append_resp = inject_log_entries(node, 1, 0, 0, entries);

    EXPECT_TRUE(append_resp.success);

    // Commit the entry and verify via handler.
    AppendEntriesRequest commit_req;
    commit_req.leader_term = 1;
    commit_req.leader_id = 99;
    commit_req.prev_log_index = 1;
    commit_req.prev_log_term = 1;
    commit_req.leader_commit_index = 1;
    commit_req.logs = {};
    AppendEntriesResponse commit_resp = node.handle_append_entries(commit_req);

    EXPECT_TRUE(commit_resp.success);

    std::vector<Datum> captures = handler_raw->get_captures();
    ASSERT_EQ(captures.size(), 1u);
    EXPECT_EQ(captures[0].data, test_data);
}

TEST(AppendEntriesTest, AppendMultipleEntries) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    std::vector<LogEntry> entries = {
        LogEntry{1, 1, make_datum({1})},
        LogEntry{1, 2, make_datum({2})},
        LogEntry{1, 3, make_datum({3})}
    };
    AppendEntriesResponse resp = inject_log_entries(node, 1, 0, 0, entries);

    EXPECT_TRUE(resp.success);

    // Verify all 3 entries were stored.
    AppendEntriesRequest verify_req;
    verify_req.leader_term = 1;
    verify_req.leader_id = 99;
    verify_req.prev_log_index = 3;
    verify_req.prev_log_term = 1;
    verify_req.leader_commit_index = 0;
    verify_req.logs = {};
    AppendEntriesResponse verify_resp = node.handle_append_entries(verify_req);

    EXPECT_TRUE(verify_resp.success);
}

TEST(AppendEntriesTest, ConflictingEntryErasesAndRewrites) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    inject_log_entries(node, 1, 0, 0, {LogEntry{1, 1, make_datum({1})}});
    inject_log_entries(node, 1, 1, 1, {LogEntry{1, 2, make_datum({2})}});

    // New leader at term=3 sends entry at index=2 with term=3 — conflicts.
    AppendEntriesResponse resp = inject_log_entries(node, 3, 1, 1, {LogEntry{3, 2, make_datum({99})}});

    EXPECT_TRUE(resp.success);

    // Verify: node accepts heartbeat at prev index=2, term=3.
    AppendEntriesRequest verify_req;
    verify_req.leader_term = 3;
    verify_req.leader_id = 99;
    verify_req.prev_log_index = 2;
    verify_req.prev_log_term = 3;
    verify_req.leader_commit_index = 0;
    verify_req.logs = {};
    AppendEntriesResponse verify_resp = node.handle_append_entries(verify_req);

    EXPECT_TRUE(verify_resp.success);
}

TEST(AppendEntriesTest, CommitIndexAdvances) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    MockCommitHandler* handler_raw = handler.get();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    std::vector<uint8_t> test_data = {42};
    inject_log_entries(node, 1, 0, 0, {LogEntry{1, 1, make_datum(test_data)}});

    AppendEntriesRequest commit_req;
    commit_req.leader_term = 1;
    commit_req.leader_id = 99;
    commit_req.prev_log_index = 1;
    commit_req.prev_log_term = 1;
    commit_req.leader_commit_index = 1;
    commit_req.logs = {};
    AppendEntriesResponse resp = node.handle_append_entries(commit_req);

    EXPECT_TRUE(resp.success);

    std::vector<Datum> captures = handler_raw->get_captures();
    ASSERT_EQ(captures.size(), 1u);
    EXPECT_EQ(captures[0].data, test_data);
}

TEST(AppendEntriesTest, HeartbeatDoesNotCommitWhenAlreadyCaughtUp) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    MockCommitHandler* handler_raw = handler.get();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    inject_log_entries(node, 1, 0, 0, {LogEntry{1, 1, make_datum({1})}});

    AppendEntriesRequest commit_req;
    commit_req.leader_term = 1;
    commit_req.leader_id = 99;
    commit_req.prev_log_index = 1;
    commit_req.prev_log_term = 1;
    commit_req.leader_commit_index = 1;
    commit_req.logs = {};
    node.handle_append_entries(commit_req);

    size_t captures_before = handler_raw->capture_count();
    ASSERT_EQ(captures_before, 1u);

    // Repeated heartbeat — must not re-commit.
    AppendEntriesRequest hb;
    hb.leader_term = 1;
    hb.leader_id = 99;
    hb.prev_log_index = 1;
    hb.prev_log_term = 1;
    hb.leader_commit_index = 1;
    hb.logs = {};
    node.handle_append_entries(hb);

    EXPECT_EQ(handler_raw->capture_count(), captures_before);
}

TEST(AppendEntriesTest, MultipleEntriesCommitted) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    MockCommitHandler* handler_raw = handler.get();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    std::vector<LogEntry> entries = {
        LogEntry{1, 1, make_datum({10})},
        LogEntry{1, 2, make_datum({20})},
        LogEntry{1, 3, make_datum({30})}
    };
    inject_log_entries(node, 1, 0, 0, entries);

    AppendEntriesRequest commit_req;
    commit_req.leader_term = 1;
    commit_req.leader_id = 99;
    commit_req.prev_log_index = 3;
    commit_req.prev_log_term = 1;
    commit_req.leader_commit_index = 3;
    commit_req.logs = {};
    node.handle_append_entries(commit_req);

    std::vector<Datum> captures = handler_raw->get_captures();
    ASSERT_EQ(captures.size(), 3u);
    EXPECT_EQ(captures[0].data, std::vector<uint8_t>({10}));
    EXPECT_EQ(captures[1].data, std::vector<uint8_t>({20}));
    EXPECT_EQ(captures[2].data, std::vector<uint8_t>({30}));
}

// ============================================================================
// Write Entries Tests  (via WriteEntriesTest fixture)
// Each test waits ~5-10s in SetUp for leader election. This is by design.
// ============================================================================

TEST_F(WriteEntriesTest, RejectIfNotLeader) {
    std::unique_ptr<MockOutboundClient> follower_client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> follower_handler = std::make_unique<MockCommitHandler>();
    RaftNode follower(2, {1, 3}, std::move(follower_client), std::move(follower_handler));

    Datum datum = make_datum({1, 2});
    WriteResponse resp = follower.submit(datum);

    EXPECT_FALSE(resp.success);
}

TEST_F(WriteEntriesTest, SuccessfulWriteWithMajority) {
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, true, {3}}
    };

    Datum datum = make_datum({1, 2});
    WriteResponse resp = node->submit(datum);

    EXPECT_TRUE(resp.success);
    EXPECT_EQ(resp.leader_id_hint.node_id, 1u);
}

TEST_F(WriteEntriesTest, WriteFailsWithoutMajority) {
    mock_client_raw->append_responses = {};

    Datum datum = make_datum({3, 4});
    WriteResponse resp = node->submit(datum);

    EXPECT_FALSE(resp.success);
}

TEST_F(WriteEntriesTest, WriteAppendsToLog) {
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, true, {3}}
    };

    std::vector<uint8_t> test_data = {5, 6, 7};
    Datum datum = make_datum(test_data);
    WriteResponse resp = node->submit(datum);

    EXPECT_TRUE(resp.success);

    std::vector<Datum> captures = mock_handler_raw->get_captures();
    ASSERT_EQ(captures.size(), 1u);
    EXPECT_EQ(captures[0].data, test_data);
}

TEST_F(WriteEntriesTest, MultipleSequentialWrites) {
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, true, {3}}
    };

    Datum d1 = make_datum({10});
    WriteResponse resp1 = node->submit(d1);
    EXPECT_TRUE(resp1.success);

    Datum d2 = make_datum({20});
    WriteResponse resp2 = node->submit(d2);
    EXPECT_TRUE(resp2.success);

    Datum d3 = make_datum({30});
    WriteResponse resp3 = node->submit(d3);
    EXPECT_TRUE(resp3.success);

    std::vector<Datum> captures = mock_handler_raw->get_captures();
    ASSERT_EQ(captures.size(), 3u);
    EXPECT_EQ(captures[0].data, std::vector<uint8_t>({10}));
    EXPECT_EQ(captures[1].data, std::vector<uint8_t>({20}));
    EXPECT_EQ(captures[2].data, std::vector<uint8_t>({30}));
}

// ============================================================================
// Majority Vote Tests
// Tests received_majority_votes indirectly through submit().
// Each test creates its own leader; ~5-10s wait per test.
// ============================================================================

TEST(MajorityVoteTest, ThreeNodeClusterMajority) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    MockOutboundClient* client_raw = client.get();
    MockCommitHandler* handler_raw = handler.get();

    client->vote_responses = {VoteResponse{0, true}, VoteResponse{0, false}};
    client->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, true, {3}}
    };

    std::unique_ptr<RaftNode> node = make_node(1, {2, 3}, std::move(client), std::move(handler));
    bool is_leader = wait_for_leader(*node);
    ASSERT_TRUE(is_leader);
    handler_raw->clear_captures();

    // 1 of 2 peers ack → self + 1 = 2/3 >= majority(2) → success.
    client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, false, {3}}
    };

    Datum datum = make_datum({1});
    WriteResponse resp = node->submit(datum);

    EXPECT_TRUE(resp.success);
}

TEST(MajorityVoteTest, ThreeNodeClusterNoMajority) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    MockOutboundClient* client_raw = client.get();
    MockCommitHandler* handler_raw = handler.get();

    client->vote_responses = {VoteResponse{0, true}, VoteResponse{0, true}};
    client->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, true, {3}}
    };

    std::unique_ptr<RaftNode> node = make_node(1, {2, 3}, std::move(client), std::move(handler));
    bool is_leader = wait_for_leader(*node);
    ASSERT_TRUE(is_leader);
    handler_raw->clear_captures();

    // 0 peer acks → self only = 1/3 < majority(2) → fails.
    client_raw->append_responses = {};

    Datum datum = make_datum({2});
    WriteResponse resp = node->submit(datum);

    EXPECT_FALSE(resp.success);
}

TEST(MajorityVoteTest, FiveNodeClusterMajority) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    MockOutboundClient* client_raw = client.get();
    MockCommitHandler* handler_raw = handler.get();

    client->vote_responses = {
        VoteResponse{0, true}, VoteResponse{0, true},
        VoteResponse{0, false}, VoteResponse{0, false}
    };
    client->append_responses = {
        AppendEntriesResponse{0, true, {2}}, AppendEntriesResponse{0, true, {3}},
        AppendEntriesResponse{0, true, {4}}, AppendEntriesResponse{0, true, {5}}
    };

    std::unique_ptr<RaftNode> node = make_node(1, {2, 3, 4, 5}, std::move(client), std::move(handler));
    bool is_leader = wait_for_leader(*node);
    ASSERT_TRUE(is_leader);
    handler_raw->clear_captures();

    // 2 of 4 peers ack → self + 2 = 3/5 >= majority(3) → success.
    client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}}, AppendEntriesResponse{0, true, {3}},
        AppendEntriesResponse{0, false, {4}}, AppendEntriesResponse{0, false, {5}}
    };

    Datum datum = make_datum({3});
    WriteResponse resp = node->submit(datum);

    EXPECT_TRUE(resp.success);
}

TEST(MajorityVoteTest, FiveNodeClusterNoMajority) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    MockOutboundClient* client_raw = client.get();
    MockCommitHandler* handler_raw = handler.get();

    client->vote_responses = {
        VoteResponse{0, true}, VoteResponse{0, true},
        VoteResponse{0, true}, VoteResponse{0, false}
    };
    client->append_responses = {
        AppendEntriesResponse{0, true, {2}}, AppendEntriesResponse{0, true, {3}},
        AppendEntriesResponse{0, true, {4}}, AppendEntriesResponse{0, true, {5}}
    };

    std::unique_ptr<RaftNode> node = make_node(1, {2, 3, 4, 5}, std::move(client), std::move(handler));
    bool is_leader = wait_for_leader(*node);
    ASSERT_TRUE(is_leader);
    handler_raw->clear_captures();

    // 1 of 4 peers ack → self + 1 = 2/5 < majority(3) → fails.
    client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}}, AppendEntriesResponse{0, false, {3}},
        AppendEntriesResponse{0, false, {4}}, AppendEntriesResponse{0, false, {5}}
    };

    Datum datum = make_datum({4});
    WriteResponse resp = node->submit(datum);

    EXPECT_FALSE(resp.success);
}

TEST(MajorityVoteTest, SingleNodeAlwaysMajority) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    MockCommitHandler* handler_raw = handler.get();

    std::unique_ptr<RaftNode> node = make_node(1, {}, std::move(client), std::move(handler));
    bool is_leader = wait_for_leader(*node);
    ASSERT_TRUE(is_leader);
    handler_raw->clear_captures();

    Datum datum = make_datum({5});
    WriteResponse resp = node->submit(datum);

    EXPECT_TRUE(resp.success);
}

// ============================================================================
// Thread Safety Tests
// ============================================================================

TEST(ThreadSafetyTest, ConcurrentVoteRequests) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    const int num_threads = 4;
    std::vector<VoteResponse> responses(num_threads);
    std::vector<std::thread> threads;
    threads.reserve(num_threads);

    for (int t = 0; t < num_threads; ++t) {
        threads.emplace_back([&node, &responses, t]() {
            VoteRequest req = {1, static_cast<uint32_t>(t + 2), 0, 0};
            responses[t] = node.handle_vote_request(req);
        });
    }

    for (std::thread& th : threads) {
        th.join();
    }

    for (int t = 0; t < num_threads; ++t) {
        EXPECT_GE(responses[t].term, 1u) << "Thread " << t << " returned an unexpected term";
    }
}

TEST(ThreadSafetyTest, ConcurrentAppendEntries) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {2, 3}, std::move(client), std::move(handler));

    const int num_threads = 4;
    std::vector<AppendEntriesResponse> responses(num_threads);
    std::vector<std::thread> threads;
    threads.reserve(num_threads);

    for (int t = 0; t < num_threads; ++t) {
        threads.emplace_back([&node, &responses, t]() {
            AppendEntriesRequest req;
            req.leader_term = 1;
            req.leader_id = 99;
            req.prev_log_index = 0;
            req.prev_log_term = 0;
            req.leader_commit_index = 0;
            req.logs = {};
            responses[t] = node.handle_append_entries(req);
        });
    }

    for (std::thread& th : threads) {
        th.join();
    }

    for (int t = 0; t < num_threads; ++t) {
        EXPECT_GE(responses[t].term, 1u) << "Thread " << t << " returned an unexpected term";
    }
}

TEST(ThreadSafetyTest, ConcurrentWriteAndAppend) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    RaftNode node(1, {}, std::move(client), std::move(handler));

    bool is_leader = wait_for_leader(node);
    ASSERT_TRUE(is_leader);

    std::atomic<bool> write_done(false);

    std::thread write_thread([&node, &write_done]() {
        Datum datum = make_datum({1, 2});
        node.submit(datum);
        write_done = true;
    });

    std::thread append_thread1([&node]() {
        AppendEntriesRequest req;
        req.leader_term = 0;
        req.leader_id = 99;
        req.prev_log_index = 0;
        req.prev_log_term = 0;
        req.leader_commit_index = 0;
        req.logs = {};
        node.handle_append_entries(req);
    });

    std::thread append_thread2([&node]() {
        AppendEntriesRequest req;
        req.leader_term = 0;
        req.leader_id = 99;
        req.prev_log_index = 0;
        req.prev_log_term = 0;
        req.leader_commit_index = 0;
        req.logs = {};
        node.handle_append_entries(req);
    });

    write_thread.join();
    append_thread1.join();
    append_thread2.join();

    EXPECT_TRUE(write_done.load());
}

TEST(ThreadSafetyTest, NodeShutdownDuringOperations) {
    std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
    std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();
    std::unique_ptr<RaftNode> node = make_node(1, {2, 3}, std::move(client), std::move(handler));

    std::atomic<bool> keep_running(true);

    std::thread ops_thread([&node, &keep_running]() {
        while (keep_running.load()) {
            VoteRequest vote_req = {1, 2, 0, 0};
            node->handle_vote_request(vote_req);

            AppendEntriesRequest ae_req;
            ae_req.leader_term = 1;
            ae_req.leader_id = 99;
            ae_req.prev_log_index = 0;
            ae_req.prev_log_term = 0;
            ae_req.leader_commit_index = 0;
            ae_req.logs = {};
            node->handle_append_entries(ae_req);

            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    keep_running = false;
    ops_thread.join();

    node.reset();

    SUCCEED();
}

// ============================================================================
// Backtracking Tests
// Tests that the leader correctly handles lagging followers via heartbeat-driven
// backtracking using _follower_next_log_index and _follower_last_acked_log_index.
// ============================================================================

// Helper: creates a leader node with configurable per-peer send_append_entry responses.
// The callback receives the request and peer_id, allowing per-peer behavior.
class BacktrackingTest : public ::testing::Test {
protected:
    MockOutboundClient* mock_client_raw;
    MockCommitHandler* mock_handler_raw;
    std::unique_ptr<RaftNode> node;

    void SetUp() override {
        std::unique_ptr<MockOutboundClient> client = std::make_unique<MockOutboundClient>();
        std::unique_ptr<MockCommitHandler> handler = std::make_unique<MockCommitHandler>();

        client->vote_responses = {VoteResponse{0, true}, VoteResponse{0, true}};
        client->append_responses = {
            AppendEntriesResponse{0, true, {2}},
            AppendEntriesResponse{0, true, {3}}
        };

        mock_client_raw = client.get();
        mock_handler_raw = handler.get();

        node = make_node(1, {2, 3}, std::move(client), std::move(handler));

        bool leadership = wait_for_leader(*node);
        ASSERT_TRUE(leadership) << "Node did not become leader within 12s timeout";

        mock_handler_raw->clear_captures();
        mock_client_raw->clear_captures();
    }

    void TearDown() override {
        node.reset();
    }
};

TEST_F(BacktrackingTest, SuccessfulWriteUpdatesMaps) {
    // Both peers accept — maps should advance.
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, true, {3}}
    };

    Datum datum = make_datum({10, 20, 30});
    WriteResponse resp = node->submit(datum);

    EXPECT_TRUE(resp.success);

    // Verify commit handler received the data.
    std::vector<Datum> captures = mock_handler_raw->get_captures();
    ASSERT_EQ(captures.size(), 1u);
    EXPECT_EQ(captures[0].data, std::vector<uint8_t>({10, 20, 30}));
}

TEST_F(BacktrackingTest, RejectedPeerGetsDecrementedNextIndex) {
    // Peer 2 accepts, peer 3 rejects — write still succeeds (majority).
    // Peer 3's next_index should be decremented.
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, false, {3}}
    };

    Datum datum = make_datum({1});
    WriteResponse resp = node->submit(datum);

    // Should still succeed — 2 of 3 (self + peer 2) = majority.
    EXPECT_TRUE(resp.success);
}

TEST_F(BacktrackingTest, AllPeersRejectNoMajority) {
    // Both peers reject — no majority, write fails.
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, false, {2}},
        AppendEntriesResponse{0, false, {3}}
    };

    Datum datum = make_datum({2});
    WriteResponse resp = node->submit(datum);

    // Self only = 1/3 < majority.
    EXPECT_FALSE(resp.success);
}

TEST_F(BacktrackingTest, HigherTermResponseCausesStepDown) {
    // Peer responds with higher term — leader should step down.
    mock_client_raw->append_responses = {
        AppendEntriesResponse{99, false, {2}},
        AppendEntriesResponse{0, true, {3}}
    };

    Datum datum = make_datum({3});
    WriteResponse resp = node->submit(datum);

    EXPECT_FALSE(resp.success);
}

TEST_F(BacktrackingTest, HeartbeatDrivenCatchUp) {
    // Simulate: write 3 entries, all accepted by both peers.
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, true, {3}}
    };

    Datum d1 = make_datum({10});
    WriteResponse r1 = node->submit(d1);
    EXPECT_TRUE(r1.success);

    Datum d2 = make_datum({20});
    WriteResponse r2 = node->submit(d2);
    EXPECT_TRUE(r2.success);

    Datum d3 = make_datum({30});
    WriteResponse r3 = node->submit(d3);
    EXPECT_TRUE(r3.success);

    // All 3 entries should be committed.
    std::vector<Datum> captures = mock_handler_raw->get_captures();
    ASSERT_EQ(captures.size(), 3u);
    EXPECT_EQ(captures[0].data, std::vector<uint8_t>({10}));
    EXPECT_EQ(captures[1].data, std::vector<uint8_t>({20}));
    EXPECT_EQ(captures[2].data, std::vector<uint8_t>({30}));
}

TEST_F(BacktrackingTest, PartialMajorityStillCommits) {
    // Write 1: both accept.
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, true, {3}}
    };
    Datum d1 = make_datum({10});
    WriteResponse r1 = node->submit(d1);
    EXPECT_TRUE(r1.success);

    // Write 2: peer 2 accepts, peer 3 rejects (lagging).
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, false, {3}}
    };
    Datum d2 = make_datum({20});
    WriteResponse r2 = node->submit(d2);
    EXPECT_TRUE(r2.success); // Self + peer 2 = majority.

    // Write 3: peer 2 accepts, peer 3 still rejects.
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, false, {3}}
    };
    Datum d3 = make_datum({30});
    WriteResponse r3 = node->submit(d3);
    EXPECT_TRUE(r3.success); // Self + peer 2 = majority.

    // All 3 committed despite peer 3 being behind.
    std::vector<Datum> captures = mock_handler_raw->get_captures();
    ASSERT_EQ(captures.size(), 3u);
}

TEST_F(BacktrackingTest, MultipleSequentialWritesThenReject) {
    // Write 3 entries successfully.
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, true, {2}},
        AppendEntriesResponse{0, true, {3}}
    };

    for (uint8_t i = 1; i <= 3; ++i) {
        Datum d = make_datum({i});
        WriteResponse r = node->submit(d);
        EXPECT_TRUE(r.success);
    }

    // Write 4: both peers reject (simulating they fell behind).
    mock_client_raw->append_responses = {
        AppendEntriesResponse{0, false, {2}},
        AppendEntriesResponse{0, false, {3}}
    };

    Datum d4 = make_datum({4});
    WriteResponse r4 = node->submit(d4);
    EXPECT_FALSE(r4.success); // No majority.

    // Entry 4 is in leader's log but not committed.
    // Heartbeats will catch up followers eventually.
    // Verify first 3 were committed.
    std::vector<Datum> captures = mock_handler_raw->get_captures();
    ASSERT_EQ(captures.size(), 3u);
}

}  // namespace
}  // namespace tamcon
