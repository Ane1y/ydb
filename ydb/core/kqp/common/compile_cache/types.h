#pragma once

#include <ydb/core/scheme/scheme_pathid.h>

#include <util/generic/string.h>

#include <memory>
#include <unordered_map>
#include <vector>

namespace NKikimr::NKqp {

// Identifies a published cache entry without extending its lifetime across publication, accounting or invalidation.
using TQueryCacheEntryToken = std::weak_ptr<const void>;

struct TPreCboSnapshot {
    virtual ~TPreCboSnapshot() = default;
    virtual ui64 ByteSize() const = 0;

    // Every table, index and view the snapshot is bound to. The optimizer checks versions on
    // restore. KQP also uses them to validate a PREPARE served directly from the cache.
    std::unordered_map<TPathId, ui64> SchemaVersions;
    // Logical table paths used to check session-local shadowing without a physical plan.
    std::vector<TString> TablePaths;
};

struct TPeepholeResult {
    virtual ~TPeepholeResult() = default;
    virtual ui64 ByteSize() const = 0;
};

using TPreCboSnapshotPtr = std::shared_ptr<const TPreCboSnapshot>;
using TPeepholeResultPtr = std::shared_ptr<const TPeepholeResult>;

// Placeholder: an opaque string built by the optimizer. TString because that is what the optimizer builds.
using TPeepholeKey = TString;

// Thread-safe. nullptr on miss; a returned result stays valid regardless of later eviction.
struct IPeepholeLookup {
    virtual ~IPeepholeLookup() = default;
    virtual TPeepholeResultPtr Find(const TPeepholeKey& key) = 0;
};

using IPeepholeLookupPtr = std::shared_ptr<IPeepholeLookup>;

struct TOptimizerInput {
    TPreCboSnapshotPtr CacheSnapshot;    // nullptr: no snapshot for this query
    IPeepholeLookupPtr PeepholeLookup;   // nullptr: always miss
    bool EnableSnapshots = false;
    // A client PREPARE can finish with the snapshot and the annotated parameter types.
    bool PrepareAtSnapshot = false;
};

struct TOptimizerCacheOutput {
    // Return the snapshot usable by the next compilation, including an unchanged input snapshot.
    // A null snapshot selects the final plan, including after a cold fallback.
    TPreCboSnapshotPtr CacheSnapshot;
    std::unordered_map<TPeepholeKey, TPeepholeResultPtr> NewPeephole;

    // Set only on a successful early stop with a cacheable snapshot and complete dependencies.
    bool PreparedAtSnapshot = false;

    // The optimizer rejected the input graph, or KQP failed to compile with it.
    bool InputSnapshotInvalidated = false;

    void Clear() {
        InputSnapshotInvalidated = false;
        PreparedAtSnapshot = false;
        CacheSnapshot.reset();
        NewPeephole.clear();
    }
};

} // namespace NKikimr::NKqp
