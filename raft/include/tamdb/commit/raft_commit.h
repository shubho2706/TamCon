#pragma once

#include <memory>
#include <cstdint>

#include "tamcon/models/raft_models.h"

namespace tamcon {
/**
 * Abstract interface for applying committed Raft log entries.
 * Implementations handle how committed data is persisted to the engine.
 * Lives in raft/ to keep the consensus layer engine-agnostic.
 */
class IRaftCommitStateHandler {
public: 
    /**
     * Apply a committed entry to the underlying engine.
     *
     * @param datum Opaque byte payload from the committed log entry.
     * @return True if the entry was applied successfully.
     */
    virtual bool commit(const Datum& datum) = 0;

    /** Virtual destructor for proper cleanup through base pointer. */
    virtual ~IRaftCommitStateHandler() = default;
};

typedef std::unique_ptr<IRaftCommitStateHandler> IRaftCommitStateHandlerPtr;
}
