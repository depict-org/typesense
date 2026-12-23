#include "include/store.h"
#include <rocksdb/cache.h>
#include <rocksdb/table.h>
#include <rocksdb/convenience.h>

Store::Store(const std::string & state_dir_path, const size_t wal_ttl_secs, const size_t wal_size_mb, bool disable_wal,
             int32_t ttl, size_t write_buffer_size,size_t max_write_buffer_number, size_t max_log_file_size,
             size_t keep_log_file_num, size_t block_cache_size_mb):
        state_dir_path(state_dir_path), custom_block_cache(block_cache_size_mb != 0) {
    // Optimize RocksDB
    options.IncreaseParallelism();
    options.OptimizeLevelStyleCompaction();
    // create the DB if it's not already present
    options.create_if_missing = true;
    options.write_buffer_size = write_buffer_size;
    options.max_write_buffer_number = max_write_buffer_number;
    options.merge_operator.reset(new UInt64AddOperator);
    options.compression = rocksdb::CompressionType::kSnappyCompression;

    if(custom_block_cache) {
        // Keep at least 2 MiB per shard so a 1.2 MiB document fits with its block metadata.
        int shard_bits = 0;
        while(shard_bits < 6 && (block_cache_size_mb >> (shard_bits + 1)) >= 2) {
            ++shard_bits;
        }
        rocksdb::BlockBasedTableOptions table;
        table.block_cache = rocksdb::NewLRUCache(block_cache_size_mb << 20, shard_bits);
        options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table));
        LOG(INFO) << "The RocksDB block cache for " << state_dir_path << " is set to "
                  << block_cache_size_mb << " MiB.";
    } else {
        LOG(INFO) << "The RocksDB block cache for " << state_dir_path << " uses the default size of 8 MiB.";
    }

    options.max_log_file_size = max_log_file_size;
    options.keep_log_file_num = keep_log_file_num;

    /*options.table_properties_collector_factories.emplace_back(
            rocksdb::NewCompactOnDeletionCollectorFactory(10000, 7500, 0.5));*/

    // these need to be high for replication scenarios
    options.WAL_ttl_seconds = wal_ttl_secs;
    options.WAL_size_limit_MB = wal_size_mb;

    // Disable WAL for master writes (Raft's WAL is used)
    // The replica uses native WAL, though.
    write_options.disableWAL = disable_wal;

    // open DB
    init_db(ttl);
}

Store::~Store() {
    close();
}

rocksdb::Status Store::init_db(int32_t ttl) {
    LOG(INFO) << "Initializing DB by opening state dir: " << state_dir_path;

    rocksdb::Status s;

    if(ttl > 0) {
        rocksdb::DBWithTTL* dbWithTtl;
        s = rocksdb::DBWithTTL::Open(options, state_dir_path,
                                     &dbWithTtl, ttl, false);
        db = dbWithTtl;
    } else {
        s = rocksdb::DB::Open(options, state_dir_path, &db);
    }

    if(!s.ok()) {
        LOG(ERROR) << "Error while initializing store: " << s.ToString();
        if(s.code() == rocksdb::Status::Code::kIOError) {
            LOG(ERROR) << "It seems like the data directory " << state_dir_path << " is already being used by "
                       << "another Typesense server. ";
            LOG(ERROR) << "If you are SURE that this is not the case, delete the LOCK file "
                       << "in the data db directory and try again.";
        }
    }

    assert(s.ok());
    return s;
}

bool Store::insert(const std::string& key, const std::string& value) {
    std::shared_lock lock(mutex);
    rocksdb::Status status = db->Put(write_options, key, value);
    return status.ok();
}

bool Store::batch_write(rocksdb::WriteBatch& batch) {
    std::shared_lock lock(mutex);
    rocksdb::Status status = db->Write(write_options, &batch);
    return status.ok();
}

bool Store::contains(const std::string& key) const {
    std::shared_lock lock(mutex);

    std::string value;
    bool value_found;
    bool key_may_exist = db->KeyMayExist(rocksdb::ReadOptions(), key, &value, &value_found);

    // returns false when key definitely does not exist
    if(!key_may_exist) {
        return false;
    }

    if(value_found) {
        return true;
    }

    // otherwise, we have try getting the value
    rocksdb::Status status = db->Get(rocksdb::ReadOptions(), key, &value);
    return status.ok() && !status.IsNotFound();
}

StoreStatus Store::get(const std::string& key, std::string& value, bool fill_cache) const {
    std::shared_lock lock(mutex);
    rocksdb::ReadOptions read_opts;
    read_opts.fill_cache = !custom_block_cache || fill_cache;
    rocksdb::Status status = db->Get(read_opts, key, &value);

    if(status.ok()) {
        return StoreStatus::FOUND;
    }

    if(status.IsNotFound()) {
        return StoreStatus::NOT_FOUND;
    }

    LOG(ERROR) << "Error while fetching the key: " << key << " - status is: " << status.ToString();
    return StoreStatus::ERROR;
}

bool Store::remove(const std::string& key) {
    std::shared_lock lock(mutex);
    rocksdb::Status status = db->Delete(write_options, key);
    return status.ok();
}

rocksdb::Iterator* Store::scan(const std::string & prefix, const rocksdb::Slice* iterate_upper_bound) {
    std::shared_lock lock(mutex);
    rocksdb::ReadOptions read_opts;
    // Exports and index rebuilds after snapshot loads can scan the entire store.
    read_opts.fill_cache = !custom_block_cache;
    if(iterate_upper_bound) {
        read_opts.iterate_upper_bound = iterate_upper_bound;
    }
    rocksdb::Iterator *iter = db->NewIterator(read_opts);
    iter->Seek(prefix);
    return iter;
}

rocksdb::Iterator* Store::get_iterator() {
    std::shared_lock lock(mutex);
    rocksdb::Iterator* it = db->NewIterator(rocksdb::ReadOptions());
    return it;
}

rocksdb::Status Store::scan_fill(const std::string& prefix_start, const std::string& prefix_end, std::vector<std::string> & values) {
    rocksdb::ReadOptions read_opts;
    read_opts.fill_cache = !custom_block_cache;
    rocksdb::Slice upper_bound(prefix_end);
    read_opts.iterate_upper_bound = &upper_bound;

    std::shared_lock lock(mutex);
    rocksdb::Iterator *iter = db->NewIterator(read_opts);
    for (iter->Seek(prefix_start); iter->Valid() && iter->key().starts_with(prefix_start); iter->Next()) {
        values.push_back(iter->value().ToString());
    }

    auto status = iter->status();
    delete iter;
    return status;
}

void Store::increment(const std::string & key, uint32_t value) {
    std::shared_lock lock(mutex);
    db->Merge(write_options, key, StringUtils::serialize_uint32_t(value));
}

uint64_t Store::get_latest_seq_number() const {
    std::shared_lock lock(mutex);
    return db->GetLatestSequenceNumber();
}

Option<std::vector<std::string>*> Store::get_updates_since(const uint64_t seq_number_org, const uint64_t max_updates) const {
    std::shared_lock lock(mutex);
    const uint64_t local_latest_seq_num = db->GetLatestSequenceNumber();

    // Since GetUpdatesSince(0) == GetUpdatesSince(1)
    const uint64_t seq_number = (seq_number_org == 0) ? 1 : seq_number_org;

    if(seq_number == local_latest_seq_num+1) {
        // replica has caught up, send an empty list as result
        std::vector<std::string>* updates = new std::vector<std::string>();
        return Option<std::vector<std::string>*>(updates);
    }

    std::unique_ptr<rocksdb::TransactionLogIterator> iter;
    rocksdb::Status status = db->GetUpdatesSince(seq_number, &iter);

    if(!status.ok()) {
        LOG(ERROR) << "Error while fetching updates for replication: " << status.ToString();

        std::ostringstream error;
        error << "Unable to fetch updates. " << "Master's latest sequence number is " << local_latest_seq_num
              << " but requested sequence number is " << seq_number;
        LOG(ERROR) << error.str();

        return Option<std::vector<std::string>*>(400, error.str());
    }

    if(!iter->Valid()) {
        std::ostringstream error;
        error << "Invalid iterator. Master's latest sequence number is " << local_latest_seq_num << " but "
              << "updates are requested from sequence number " << seq_number << ". "
              << "The master's WAL entries might have expired (they are kept only for 24 hours).";
        LOG(ERROR) << error.str();
        return Option<std::vector<std::string>*>(400, error.str());
    }

    uint64_t num_updates = 0;
    std::vector<std::string>* updates = new std::vector<std::string>();

    bool first_iteration = true;

    while(iter->Valid() && num_updates < max_updates) {
        const rocksdb::BatchResult & batch = iter->GetBatch();
        if(first_iteration) {
            first_iteration = false;
            if(batch.sequence != seq_number) {
                std::ostringstream error;
                error << "Invalid iterator. Requested sequence number is " << seq_number << " but "
                      << "updates are available only from sequence number " << batch.sequence << ". "
                      << "The master's WAL entries might have expired (they are kept only for 24 hours).";
                LOG(ERROR) << error.str();
                return Option<std::vector<std::string>*>(400, error.str());
            }
        }

        const std::string & write_batch_serialized = batch.writeBatchPtr->Data();
        updates->push_back(write_batch_serialized);
        num_updates += 1;
        iter->Next();
    }

    return Option<std::vector<std::string>*>(updates);
}

void Store::close() {
    {
        std::lock_guard queue_lock(compaction_mutex);
        compaction_stopped = true;
        compaction_canceled = true;
    }
    compaction_ready.notify_all();
    if(compaction_thread.joinable()) { compaction_thread.join(); }
    std::string abandoned_ids;
    for(const auto& range : compaction_ranges) { abandoned_ids += range.begin.substr(0, range.begin.find('_')) + " "; }
    if(!abandoned_ids.empty()) { LOG(WARNING) << "Canceled drop compactions for collections " << abandoned_ids
        << "; documents already deleted; POST /operations/db/compact_dropped on this member or automatic compaction reclaims space later"; }
    compaction_ranges.clear();
    std::unique_lock lock(mutex);
    delete db;
    db = nullptr;
}

int Store::reload(bool clear_state_dir, const std::string& snapshot_path, int32_t ttl) {
    compaction_canceled = true;
    // CompactRange is cancelable; reload can still wait for one flush, while shared-lock writers continue.
    std::unique_lock lock(mutex);
    ++reload_count;

    // we don't use close() to avoid nested lock and because lock is required until db is re-initialized
    delete db;
    db = nullptr;

    if(clear_state_dir) {
        if (!delete_path(state_dir_path, true)) {
            LOG(WARNING) << "rm " << state_dir_path << " failed";
            return -1;
        }

        LOG(INFO) << "rm " << state_dir_path << " success";
    }

    if(!snapshot_path.empty()) {
        // tries to use link if possible, or else copies
        if (!copy_dir(snapshot_path, state_dir_path)) {
            LOG(WARNING) << "copy snapshot " << snapshot_path << " to " << state_dir_path << " failed";
            return -1;
        }

        LOG(INFO) << "copy snapshot " << snapshot_path << " to " << state_dir_path << " success";
    }

    if (!create_directory(state_dir_path)) {
        LOG(WARNING) << "CreateDirectory " << state_dir_path << " failed";
        return -1;
    }

    const rocksdb::Status& status = init_db(ttl);
    if (!status.ok()) {
        LOG(WARNING) << "Open DB " << state_dir_path << " failed, msg: " << status.ToString();
        return -1;
    }

    LOG(INFO) << "DB open success!";
    { std::lock_guard queue_lock(compaction_mutex); compaction_canceled = false; }
    compaction_ready.notify_all();

    return 0;
}

rocksdb::Status Store::flush() {
    std::shared_lock lock(mutex);
    rocksdb::FlushOptions options;
    return db->Flush(options);
}

rocksdb::Status Store::compact_all() {
    std::shared_lock lock(mutex);
    rocksdb::CompactRangeOptions options;
    options.canceled = &compaction_canceled;
    return db->CompactRange(options, nullptr, nullptr);
}

rocksdb::Status Store::create_check_point(rocksdb::Checkpoint** checkpoint_ptr, const std::string& db_snapshot_path) {
    std::shared_lock lock(mutex);
    rocksdb::Status status = rocksdb::Checkpoint::Create(db, checkpoint_ptr);
    if(!status.ok()) {
        LOG(ERROR) << "Checkpoint Create failed, msg:" << status.ToString();
        return status;
    }

    status = (*checkpoint_ptr)->CreateCheckpoint(db_snapshot_path);

    if(!status.ok()) {
        LOG(WARNING) << "Checkpoint CreateCheckpoint failed at snapshot path: "
                     << db_snapshot_path << ", msg:" << status.ToString();
    }

    return status;
}

rocksdb::Status Store::delete_range(const std::string& begin_key, const std::string& end_key) {
    std::shared_lock lock(mutex);
    return db->DeleteRange(rocksdb::WriteOptions(), db->DefaultColumnFamily(), begin_key, end_key);
}

rocksdb::Status Store::compact_range(const rocksdb::Slice& begin_key, const rocksdb::Slice& end_key) {
    std::shared_lock lock(mutex);
    rocksdb::CompactRangeOptions options;
    options.canceled = &compaction_canceled;
    return db->CompactRange(options, &begin_key, &end_key);
}

void Store::compact_range_in_background(const std::string& begin_key, const std::string& end_key) {
    std::lock_guard queue_lock(compaction_mutex);
    compaction_ranges.push_back({begin_key, end_key, std::chrono::steady_clock::now()});
    // One range runs at a time because RocksDB serializes overlapping manual compactions and parallel jobs add temporary disk (Paris had 15-27 GiB free during reclaim on 19 Nov, FI#1797); owner: w28's fork lane; delete this limit when logged queue_wait_ms exceeds 3600000 (3600 s), switching to one thread per job.
    if(!compaction_thread.joinable()) { compaction_thread = std::thread([this] {
        std::unique_lock queue_lock(compaction_mutex);
        while(true) {
            compaction_ready.wait(queue_lock, [this] { return compaction_stopped || (!compaction_canceled && !compaction_ranges.empty()); });
            if(compaction_stopped) { break; }
            auto range = compaction_ranges.front(); compaction_ranges.pop_front();
            queue_lock.unlock();
            const auto started = std::chrono::steady_clock::now();
            uint64_t before = 0, after = 0;
            bool requeue = false, unavailable = false, measured_before = false, measured_after = false;
            rocksdb::Status status;
            {
                std::shared_lock db_lock(mutex);
                if(!db) { unavailable = requeue = true; compaction_canceled = true; }
                else if(compaction_canceled) { requeue = true; }
                else {
                    rocksdb::Range bounds(range.begin, range.end);
                    measured_before = db->GetApproximateSizes(&bounds, 1, &before).ok();
                    status = db->Flush(rocksdb::FlushOptions());
                    rocksdb::CompactRangeOptions options;
                    options.canceled = &compaction_canceled;
                    if(status.ok()) { status = db->CompactRange(options, &bounds.start, &bounds.limit); }
                    measured_after = db->GetApproximateSizes(&bounds, 1, &after).ok();
                    requeue = status.IsIncomplete() && status.subcode() == rocksdb::Status::SubCode::kManualCompactionPaused;
                }
            }
            const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started).count();
            const auto id = range.begin.substr(0, range.begin.find('_'));
            if(unavailable || (!status.ok() && !requeue)) { LOG(ERROR) << "Drop compaction collection=" << id
                << (unavailable ? " Could not reclaim the dropped collection's key range because the snapshot load failed and the database is unavailable. Its documents are already deleted, but disk space stays used; the range stays queued and runs after the next successful snapshot load."
                                : " Failed to reclaim the dropped collection's key range because RocksDB flush or compaction returned an error; this job will not retry. Its documents are already deleted, but disk space stays used until POST /operations/db/compact_dropped on this member or RocksDB's automatic compaction reclaims it.")
                << " range=[" << range.begin << "," << range.end << ") status=" << (unavailable ? "DB unavailable after reload" : status.ToString()) << " elapsed_ms=" << elapsed; }
            LOG(INFO) << "Drop compaction collection=" << id << " elapsed_ms=" << elapsed << " queue_wait_ms="
                << std::chrono::duration_cast<std::chrono::milliseconds>(started - range.queued).count()
                << " bytes_before=" << (measured_before ? std::to_string(before) : "unread")
                << " bytes_after=" << (measured_after ? std::to_string(after) : "unread") << " requeued=" << requeue;
            queue_lock.lock();
            if(requeue) { range.queued = std::chrono::steady_clock::now(); compaction_ranges.push_front(range); }
        }
    }); }
    compaction_ready.notify_one();
}

rocksdb::Status Store::compact_dropped_range(const rocksdb::Slice& begin_key, const rocksdb::Slice& end_key,
                                            uint64_t expected_reload_count) {
    std::shared_lock lock(mutex);
    if(reload_count != expected_reload_count) {
        return rocksdb::Status::Aborted("store reloaded during cleanup; run again");
    }
    rocksdb::Range range(begin_key, end_key);
    uint64_t bytes_before = 0, bytes_after = 0;
    const bool measured_before = db->GetApproximateSizes(&range, 1, &bytes_before).ok();
    auto status = rocksdb::DeleteFilesInRange(db, db->DefaultColumnFamily(), &begin_key, &end_key, false);
    if(!status.ok()) {
        return status;
    }
    // No file was deleted, so existing tombstones still cover the remaining keys.
    if(measured_before && db->GetApproximateSizes(&range, 1, &bytes_after).ok() && bytes_after == bytes_before) {
        return rocksdb::Status::OK();
    }
    // Deleted files can contain tombstones hiding older keys in mixed SSTs that survived.
    return db->DeleteRange(write_options, db->DefaultColumnFamily(), begin_key, end_key);
}

Option<uint64_t> Store::get_approximate_range_size(const rocksdb::Slice& begin_key, const rocksdb::Slice& end_key) const {
    std::shared_lock lock(mutex);
    rocksdb::Range range(begin_key, end_key);
    uint64_t bytes = 0;
    auto status = db->GetApproximateSizes(&range, 1, &bytes);
    if(!status.ok()) {
        return Option<uint64_t>(500, status.ToString());
    }
    return Option<uint64_t>(bytes);
}

rocksdb::DB* Store::_get_db_unsafe() const {
    return db;
}

const std::string& Store::get_state_dir_path() const {
    return state_dir_path;
}

const rocksdb::Options& Store::get_db_options() const {
    return options;
}

void Store::print_memory_usage() {
    std::string index_usage;
    db->GetProperty("rocksdb.estimate-table-readers-mem", &index_usage);
    LOG(INFO) << "rocksdb.estimate-table-readers-mem: " << index_usage;

    std::string memtable_usage;
    db->GetProperty("rocksdb.cur-size-all-mem-tables", &memtable_usage);
    LOG(INFO) << "rocksdb.cur-size-all-mem-tables: " << memtable_usage;
}

void Store::get_last_N_values(const std::string& userid_prefix, uint32_t N, std::vector<std::string>& values) {
    std::shared_lock lock(mutex);

    rocksdb::Iterator* iter = db->NewIterator(rocksdb::ReadOptions());
    auto prefix_key = userid_prefix + "~";
    iter->SeekForPrev(prefix_key);

    while(iter->Valid() && N) {
        auto key = iter->key().ToString();
        if(!StringUtils::begins_with(key, userid_prefix)) {
            break;
        }

        values.push_back(iter->value().ToString());
        N--;
        iter->Prev();
    }

    delete iter;
}