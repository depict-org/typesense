#include "batched_indexer.h"
#include "core_api.h"
#include "thread_local_vars.h"
#include "collection_manager.h"
#ifdef __linux__
#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

BatchedIndexer::BatchedIndexer(HttpServer* server, Store* store, Store* meta_store, const size_t num_threads,
                               const Config& config, const std::atomic<bool>& skip_writes):
                               server(server), store(store), meta_store(meta_store), num_threads(num_threads),
                               last_gc_run(std::chrono::high_resolution_clock::now()), quit(false),
                               config(config), skip_writes(skip_writes) {
    queues.resize(num_threads);
    qmutuxes = new await_t[num_threads];
    skip_index_iter_upper_bound = new rocksdb::Slice(skip_index_upper_bound_key);
}

std::string get_ref_coll_names(const std::string& body, std::unordered_set<std::string>& referenced_collections) {
    std::string collection_name;
    auto const& obj = nlohmann::json::parse(body, nullptr, false);

    if (!obj.is_discarded() && obj.is_object() && obj.contains("name") && obj["name"].is_string() &&
     obj.contains("fields")) {
        collection_name = obj["name"];

        for (const auto &field: obj["fields"]) {
            if (!field.contains("reference")) {
                continue;
            }

            std::vector<std::string> split_result;
            StringUtils::split(field["reference"], split_result, ".");
            referenced_collections.insert(split_result.front());
        }
    }

    return collection_name;
}

void BatchedIndexer::enqueue(const std::shared_ptr<http_req>& req, const std::shared_ptr<http_res>& res) {
    // Called by the raft write thread: goal is to quickly send the request to a queue and move on
    // NOTE: it's ok to access `req` and `res` in this function without synchronization
    // because the read thread for *this* request is paused now and resumes only messaged at the end

    //LOG(INFO) << "BatchedIndexer::enqueue";
    uint32_t chunk_sequence = 0;

    {
        uint64_t now = std::chrono::duration_cast<std::chrono::seconds>(
                std::chrono::system_clock::now().time_since_epoch()).count();

        std::unique_lock lk(mutex);
        auto req_res_map_it = req_res_map.find(req->start_ts);

        if(req_res_map_it == req_res_map.end()) {
            // first chunk
            req_res_t req_res(req->start_ts, "", req, res, now, 1, 0, false);
            req_res_map.emplace(req->start_ts, req_res);
        } else {
            chunk_sequence = req_res_map_it->second.num_chunks;
            req_res_map_it->second.num_chunks += 1;
            req_res_map_it->second.last_updated = now;
        }
    }

    const std::string& req_key_prefix = get_req_prefix_key(req->start_ts);
    const std::string& request_chunk_key = req_key_prefix + StringUtils::serialize_uint32_t(chunk_sequence);

    //LOG(INFO) << "request_chunk_key: " << req->start_ts << "_" << chunk_sequence << ", req body: " << req->body;

    store->insert(request_chunk_key, req->to_json());

    bool is_old_serialized_request = (req->start_ts == 0);
    bool read_more_input = (req->_req != nullptr && req->_req->proceed_req);
    bool is_live_req = res->is_alive;

    if(req->last_chunk_aggregate) {
        //LOG(INFO) << "Last chunk for req_id: " << req->start_ts;
        queued_writes += (chunk_sequence + 1);

        {
            const std::string& coll_name = get_collection_name(req);
            uint64_t queue_id = StringUtils::hash_wy(coll_name.c_str(), coll_name.size()) % num_threads;
            req->params["collection"] = coll_name;

            {
                std::unique_lock lk2(mutex);
                req_res_map[req->start_ts].is_complete = true;
                req_res_map[req->start_ts].req->import_enqueue_us = request_time_us();
                req_colls.emplace(req->start_ts, coll_name);
            }

            bool queue_write = true;

            if(!is_live_req) {
                if (is_coll_create_route(req->route_hash)) {
                    // Save reference mapping to take care of ordering of requests
                    std::unordered_set<std::string> referenced_collections;
                    get_ref_coll_names(req->body, referenced_collections);
                    if (!referenced_collections.empty()) {
                        std::lock_guard lock(mutex);
                        coll_to_references[coll_name] = std::move(referenced_collections);
                    }
                } else if (is_drop_collection_route(req->route_hash)) {
                    std::lock_guard lock(mutex);
                    coll_to_references.erase(coll_name);
                } else {
                    auto ref_colls_it = coll_to_references.find(coll_name);
                    const auto& ref_collections = (ref_colls_it != coll_to_references.end()) ? ref_colls_it->second :
                                                  CollectionManager::get_instance().get_collection_references(coll_name);

                    if(!ref_collections.empty()) {
                        // If this request involves a collection that references other collection(s), we have to wait
                        // for the other collection(s) request(s) that arrived before this request to finish by pushing
                        // this request onto a waiting queue.
                        std::unique_lock lk(refq_wait.mcv);
                        reference_q.emplace_back(queue_id, req->start_ts);
                        lk.unlock();
                        refq_wait.cv.notify_one();
                        queue_write = false;
                    }
                }
            }

            if(queue_write) {
                std::unique_lock qlk(qmutuxes[queue_id].mcv);
                queues[queue_id].emplace_back(req->start_ts);
                qlk.unlock();
                qmutuxes[queue_id].cv.notify_all();
            }
        }

        // IMPORTANT: must not read `req` variables (except _req) henceforth to prevent data races with indexing thread

        if(is_old_serialized_request) {
            // Indicates a serialized request from a version that did not support batching (v0.21 and below).
            // We can only do serial writes as we cannot reliably distinguish one streaming request from another.
            // So, wait for `req_res_map` to be empty before proceeding
            while(true) {
                {
                    std::unique_lock lk(mutex);
                    if(req_res_map.empty()) {
                        break;
                    }
                }

                std::this_thread::sleep_for(std::chrono::milliseconds (10));
            }
        }
    } else {
        req->body = "";
    }

    if(read_more_input) {
        // Tell the http library to read more input data
        deferred_req_res_t* req_res = new deferred_req_res_t(req, res, server, true);
        server->get_message_dispatcher()->send_message(HttpServer::REQUEST_PROCEED_MESSAGE, req_res);
    }
}

std::string BatchedIndexer::get_collection_name(const std::shared_ptr<http_req>& req) {
    std::string& coll_name = req->params["collection"];

    if(coll_name.empty()) {
        route_path* rpath = nullptr;
        bool route_found = server->get_route(req->route_hash, &rpath);

        // ensure that collection creation is sent to the same queue as writes to that collection
        if(route_found && rpath->handler == post_create_collection) {
            nlohmann::json obj = nlohmann::json::parse(req->body, nullptr, false);

            if(!obj.is_discarded() && obj.is_object() &&
               obj.count("name") != 0 && obj["name"].is_string()) {
                coll_name = obj["name"];
            }
        } else if(route_found && rpath->handler == post_conversation_model) {
            nlohmann::json obj = nlohmann::json::parse(req->body, nullptr, false);

            if(!obj.is_discarded() && obj.is_object() &&
               obj.count("history_collection") != 0 && obj["history_collection"].is_string()) {
                coll_name = obj["history_collection"];
            }
        }
    } else {
        // `CollectionManager::get_collection` accounts for collection alias being used and provides pointer to the
        // original collection.
        auto& cm = CollectionManager::get_instance();
        auto coll = cm.get_collection(coll_name);
        if (coll != nullptr) {
            coll_name = coll->get_name();
        }
    }

    return coll_name;
}

int64_t BatchedIndexer::last_chunk_log_index(uint64_t req_id, uint32_t num_chunks) {
    std::string chunk;
    if(num_chunks == 0) return 0;
    const auto status = store->get(get_req_prefix_key(req_id) +
            StringUtils::serialize_uint32_t(num_chunks - 1), chunk);
    if(status == StoreStatus::NOT_FOUND) return 0; // Already applied, or a missing chunk: serialize safely.
    try {
        if(status != StoreStatus::ERROR) return nlohmann::json::parse(chunk).value("log_index", int64_t(0));
    } catch(const std::exception&) {}
    LOG(ERROR) << "Could not read the last-chunk log index for request " << req_id << "; it will apply serially.";
    return -1;
}

void BatchedIndexer::apply_request(uint64_t req_id, int64_t version,
                                   const std::function<void()>& wait_for_turn) {
    const auto dequeued_us = request_time_us();
    std::unique_lock mlk(mutex);
    auto req_res_map_it = req_res_map.find(req_id);
    if(req_res_map_it == req_res_map.end()) {
        LOG(ERROR) << "Req ID " << req_id << " not found in req_res_map.";
        return;
    }

    req_res_t& orig_req_res = req_res_map_it->second;
    mlk.unlock();
    orig_req_res.req->import_version = version;

    // scan db for all logs associated with request
    const std::string& req_key_prefix = get_req_prefix_key(req_id);

    /*  Format of the key: $RL_reqId_chunkId
        NOTE: we use an explicit `next_chunk_index` so that the reads can resume from a partially request.
    */
    const std::string& req_key_start_prefix = req_key_prefix + StringUtils::serialize_uint32_t(
                                                      orig_req_res.next_chunk_index);

    std::string ub_str = get_req_suffix_key(req_id);
    rocksdb::Slice ub_slice(ub_str);
    std::unique_ptr<rocksdb::Iterator> iter {
        store->scan(req_key_start_prefix, &ub_slice)
    };

    // used to handle partial JSON documents caused by chunking
    std::string& prev_body = orig_req_res.prev_req_body;

    const std::shared_ptr<http_req>& orig_req = orig_req_res.req;
    const std::shared_ptr<http_res>& orig_res = orig_req_res.res;
    orig_req->import_queue_wait_us = orig_req->import_enqueue_us == 0 ? 0 :
                                     dequeued_us - orig_req->import_enqueue_us;
    bool is_live_req = orig_res->is_alive;

    route_path* found_rpath = nullptr;
    bool route_found = server->get_route(orig_req->route_hash, &found_rpath);
    bool async_res = false;

    while(iter->Valid() && iter->key().starts_with(req_key_prefix)) {
        std::shared_lock slk(pause_mutex); // used for snapshot
        if(wait_for_turn) orig_req->import_wait_for_turn = [&] {
            // Before the first turn wait, only existing-ID versioned upserts ran in this chunk.
            // prev_body and next_chunk_index still mark its start, so snapshots can replay them.
            slk.unlock();
            wait_for_turn();
            slk.lock();
        };
        orig_req->body = prev_body;
        orig_req->load_from_json(iter->value().ToString());

        // update thread local for reference during a crash
        write_log_index = orig_req->log_index;

        if(write_log_index == skip_index) {
            LOG(ERROR) << "Skipping write log index " << write_log_index
                       << " which seems to have triggered a crash previously.";
            populate_skip_index();
        }

        else {
            //LOG(INFO) << "index req " << req_id << ", chunk index: " << orig_req_res.next_chunk_index;
            if(route_found) {
                if(skip_writes && found_rpath->handler != post_config) {
                    orig_res->set(422, "Skipping write.");
                    orig_res->final = true;
                    async_req_res_t* async_req_res = new async_req_res_t(orig_req, orig_res, true);
                    server->get_message_dispatcher()->send_message(HttpServer::STREAM_RESPONSE_MESSAGE, async_req_res);
                    goto end;
                }

                async_res = found_rpath->async_res;
                try {
                    found_rpath->handler(orig_req, orig_res);
                } catch(const std::exception& e) {
                    const std::string& api_action = found_rpath->_get_action();
                    LOG(ERROR) << "Exception while calling handler " << api_action;
                    LOG(ERROR) << "Raw error: " << e.what();
                    // bad request gets a response immediately
                    orig_res->set_400("Bad request.");
                    orig_res->final = true;
                    async_res = false;
                }
                prev_body = orig_req->body;
            } else {
                orig_res->set_404();
            }

            if(is_live_req && (!route_found ||!async_res)) {
                // sync request gets a response immediately
                async_req_res_t* async_req_res = new async_req_res_t(orig_req, orig_res, true);
                server->get_message_dispatcher()->send_message(HttpServer::STREAM_RESPONSE_MESSAGE, async_req_res);
            }

            if(!route_found) {
                goto end;
            }
        }

        end:

        orig_req->import_wait_for_turn = {};
        queued_writes--;
        orig_req_res.next_chunk_index++;
        iter->Next();

        if(quit) {
            break;
        }
    }

    //LOG(INFO) << "Erasing request data from disk and memory for request " << req_id;

    // we can delete the buffered request content
    store->delete_range(req_key_prefix, req_key_prefix + StringUtils::serialize_uint32_t(UINT32_MAX));

    std::unique_lock lk(mutex);

    req_res_map.erase(req_id);
    req_colls.erase(req_id);
    lk.unlock();
    refq_wait.cv.notify_one();
}

void BatchedIndexer::run() {
    LOG(INFO) << "Starting batch indexer with " << num_threads << " threads.";
    ThreadPool* thread_pool = new ThreadPool(num_threads);
    ThreadPool apply_pool(num_threads, true);
    skip_index_iter = meta_store->scan(SKIP_INDICES_PREFIX, skip_index_iter_upper_bound);
    populate_skip_index();

    LOG(INFO) << "BatchedIndexer skip_index: " << skip_index;

    for(size_t i = 0; i < num_threads; i++) {
        thread_pool->enqueue([this, i, &apply_pool]() {
            std::deque<uint64_t>& queue = queues[i];
            await_t& queue_mutex = qmutuxes[i];

            while(!quit) {
                std::unique_lock<std::mutex> qlk(queue_mutex.mcv);
                queue_mutex.cv.wait(qlk, [&] { return quit || !queue.empty(); });

                if(quit) {
                    break;
                }

                uint64_t req_id = queue.front();
                queue.pop_front();
                qlk.unlock();

                std::shared_ptr<http_req> req;
                uint32_t num_chunks;
                {
                    std::lock_guard lk(mutex);
                    auto it = req_res_map.find(req_id);
                    if(it == req_res_map.end()) continue;
                    req = it->second.req;
                    num_chunks = it->second.num_chunks;
                }
                route_path* route = nullptr;
                const auto action = req->params.find("action");
                bool parallel = server->get_route(req->route_hash, &route) &&
                                route->handler == post_import_documents && action != req->params.end() &&
                                action->second == "upsert";
                if(parallel) {
                    auto coll = CollectionManager::get_instance().get_collection(req->params["collection"]);
                    parallel = coll != nullptr && !coll->has_references();
                }
                const auto version = parallel ? last_chunk_log_index(req_id, num_chunks) : 0;
                if(!parallel || version <= 0) {
                    std::unique_lock lk(queue_mutex.mcv);
                    queue_mutex.cv.wait(lk, [&] { return queue_mutex.in_flight.empty(); });
                    lk.unlock();
                    apply_request(req_id, 0, {});
                    continue;
                }
                std::unique_lock lk(queue_mutex.mcv);
                queue_mutex.cv.wait(lk, [&] { return queue_mutex.waiting_for_turn == 0; });
                const auto ticket = queue_mutex.next_ticket++;
                queue_mutex.in_flight.insert(ticket);
                lk.unlock();
                apply_pool.enqueue([this, req_id, version, ticket, &queue_mutex] {
#ifdef __linux__
                    if(setpriority(PRIO_PROCESS, syscall(SYS_gettid), 10) != 0) {
                        LOG(ERROR) << "Could not lower apply-pool thread CPU priority.";
                    }
#endif
                    struct Finish {
                        await_t& queue;
                        uint64_t ticket;
                        ~Finish() {
                            std::lock_guard lk(queue.mcv);
                            queue.in_flight.erase(ticket);
                            queue.cv.notify_all();
                        }
                    } finish{queue_mutex, ticket};
                    apply_request(req_id, version, [&] {
                        std::unique_lock lk(queue_mutex.mcv);
                        ++queue_mutex.waiting_for_turn;
                        queue_mutex.cv.wait(lk, [&] { return *queue_mutex.in_flight.begin() == ticket; });
                        --queue_mutex.waiting_for_turn;
                        queue_mutex.cv.notify_all();
                    });
                });
            }
        });
    }

    std::thread ref_sequence_thread([&]() {
        // Waits for dependent requests that are ahead to finish before pushing a request onto main indexing queue.
        LOG(INFO) << "Starting reference sequence thread.";

        while(!quit) {
            std::unique_lock ref_qlk(refq_wait.mcv);
            refq_wait.cv.wait(ref_qlk, [&] {
                return quit || !reference_q.empty();
            });

            if(quit) {
                break;
            }

            std::lock_guard lock(mutex);

            // We will iterate on the reference queue and check if there are any ongoing requests that have been
            // sent prior to this request.
            auto reference_q_it = reference_q.begin();
            while(reference_q_it != reference_q.end()) {
                bool found_ref_coll = false;

                auto req_colls_it = req_colls.find(reference_q_it->start_ts);
                if(req_colls_it == req_colls.end()) {
                    reference_q_it = reference_q.erase(reference_q_it);
                    continue;
                }

                const std::string& coll_name = req_colls_it->second;

                auto ref_colls_it = coll_to_references.find(coll_name);
                const auto& ref_collections = (ref_colls_it != coll_to_references.end()) ? ref_colls_it->second :
                                              CollectionManager::get_instance().get_collection_references(coll_name);

                if(ref_collections.empty()) {
                    // This request is not dependent on any other request. Push this request onto main processing queue
                    // and remove node from queue.
                    std::unique_lock qlk(qmutuxes[reference_q_it->queue_id].mcv);
                    queues[reference_q_it->queue_id].emplace_back(reference_q_it->start_ts);
                    qlk.unlock();
                    qmutuxes[reference_q_it->queue_id].cv.notify_all();
                    reference_q_it = reference_q.erase(reference_q_it);
                    continue;
                }

                for (auto it = req_colls.begin(); it != req_colls_it; it++) {
                    auto const& req_coll_name = it->second;
                    if(ref_collections.count(req_coll_name) != 0) {
                        found_ref_coll = true;
                        break;
                    }
                }

                if(!found_ref_coll) {
                    // All the dependent requests have been completed. Push this request onto main processing queue and
                    // remove node from queue.
                    std::unique_lock qlk(qmutuxes[reference_q_it->queue_id].mcv);
                    queues[reference_q_it->queue_id].emplace_back(reference_q_it->start_ts);
                    qlk.unlock();
                    qmutuxes[reference_q_it->queue_id].cv.notify_all();
                    reference_q_it = reference_q.erase(reference_q_it);
                } else {
                    reference_q_it++;
                }
            }
        }
    });

    uint64_t stuck_counter = 0;
    uint64_t prev_count = 0;

    while(!quit) {
        std::this_thread::sleep_for(std::chrono::milliseconds (1000));

        // do gc, if we are due for one
        uint64_t seconds_elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                std::chrono::high_resolution_clock::now() - last_gc_run).count();

        if(seconds_elapsed > GC_INTERVAL_SECONDS) {

            std::unique_lock lk(mutex);
            LOG(INFO) << "Running GC for aborted requests, req map size: " << req_res_map.size()
                      << ", reference_q.size: " << reference_q.size();

            if(req_res_map.size() > 0 && prev_count == req_res_map.size()) {
                stuck_counter++;
                if(stuck_counter > 3) {
                    size_t max_loop = 0;
                    for(const auto& it : req_res_map) {
                        max_loop++;
                        LOG(INFO) << "Stuck req_key: " << it.first;
                        if(max_loop == 5) {
                            break;
                        }
                    }

                    stuck_counter = 0;
                }

            } else {
                stuck_counter = 0;
            }

            prev_count = req_res_map.size();

            // iterate through all map entries and delete ones which are not complete but > GC_PRUNE_MAX_SECONDS
            for (auto it = req_res_map.cbegin(); it != req_res_map.cend();) {
                uint64_t seconds_since_batch_update = std::chrono::duration_cast<std::chrono::seconds>(
                        std::chrono::system_clock::now().time_since_epoch()).count() - it->second.last_updated;

                //LOG(INFO) << "GC checking on req id: " << it->first;
                //LOG(INFO) << "Seconds since last batch update: " << seconds_since_batch_update;

                if(!it->second.is_complete && seconds_since_batch_update > GC_PRUNE_MAX_SECONDS) {
                    LOG(INFO) << "Deleting partial upload for req id " << it->second.start_ts;

                    const std::string& req_key_prefix = get_req_prefix_key(it->second.start_ts);
                    store->delete_range(req_key_prefix, req_key_prefix + StringUtils::serialize_uint32_t(UINT32_MAX));

                    if(it->second.res->is_alive) {
                        it->second.res->final = true;
                        async_req_res_t* async_req_res = new async_req_res_t(it->second.req, it->second.res, true);
                        server->get_message_dispatcher()->send_message(HttpServer::STREAM_RESPONSE_MESSAGE, async_req_res);
                    }

                    it = req_res_map.erase(it);
                } else {
                    it++;
                }
            }

            last_gc_run = std::chrono::high_resolution_clock::now();
        }
    }

    LOG(INFO) << "Notifying batch indexer threads about shutdown...";
    for(size_t i = 0; i < num_threads; i++) {
        await_t& queue_mutex = qmutuxes[i];
        queue_mutex.cv.notify_all();
    }

    LOG(INFO) << "Notifying reference sequence thread about shutdown...";
    refq_wait.cv.notify_one();
    ref_sequence_thread.join();

    LOG(INFO) << "Batched indexer threadpool shutdown...";
    thread_pool->shutdown();
    delete thread_pool;
    apply_pool.shutdown();
}

std::string BatchedIndexer::get_req_prefix_key(uint64_t req_id) {
    const std::string& req_key_prefix = RAFT_REQ_LOG_PREFIX + StringUtils::serialize_uint64_t(req_id) + "_";
    return req_key_prefix;
}

std::string BatchedIndexer::get_req_suffix_key(uint64_t req_id) {
    const std::string& req_key_prefix = RAFT_REQ_LOG_PREFIX + StringUtils::serialize_uint64_t(req_id) + "`";
    return req_key_prefix;
}

BatchedIndexer::~BatchedIndexer() {
    delete [] qmutuxes;
    delete skip_index_iter_upper_bound;
    delete skip_index_iter;
}

void BatchedIndexer::stop() {
    quit = true;
}

int64_t BatchedIndexer::get_queued_writes() {
    return queued_writes;
}

void BatchedIndexer::populate_skip_index() {
    if(skip_index_iter->Valid() && skip_index_iter->key().starts_with(SKIP_INDICES_PREFIX)) {
        const std::string& index_value = skip_index_iter->value().ToString();
        if(StringUtils::is_int64_t(index_value)) {
            skip_index = std::stoll(index_value);
        }

        skip_index_iter->Next();
    } else {
        skip_index = UNSET_SKIP_INDEX;
    }
}

void BatchedIndexer::persist_applying_index() {
    LOG(INFO) << "Saving currently applying index: " << write_log_index;
    std::string key = SKIP_INDICES_PREFIX + std::to_string(write_log_index);
    meta_store->insert(key, std::to_string(write_log_index));
}

void BatchedIndexer::serialize_state(nlohmann::json& state) {
    // requires external synchronization!
    state["queued_writes"] = queued_writes.load();
    state["req_res_map"] = nlohmann::json();

    size_t num_reqs_stored = 0;
    std::unique_lock lk(mutex);

    for(auto& kv: req_res_map) {
        std::string req_key = std::to_string(kv.first);
        state["req_res_map"].emplace(req_key, nlohmann::json());
        nlohmann::json& req_res = state["req_res_map"][req_key];
        req_res["start_ts"] = kv.second.start_ts;
        req_res["last_updated"] = kv.second.last_updated;
        req_res["num_chunks"] = kv.second.num_chunks;
        req_res["next_chunk_index"] = kv.second.next_chunk_index;
        req_res["is_complete"] = kv.second.is_complete;
        req_res["req"] = kv.second.req->to_json();
        req_res["prev_req_body"] = kv.second.prev_req_body;
        num_reqs_stored++;

        //LOG(INFO) << "req_key: " << req_key << ", next_chunk_index: " << kv.second.next_chunk_index;
    }

    state["reference_q"] = nlohmann::json::array();
    for(auto& ref_req: reference_q) {
        nlohmann::json ref_req_obj;
        ref_req_obj["queue_id"] = ref_req.queue_id;
        ref_req_obj["start_ts"] = ref_req.start_ts;
        state["reference_q"].push_back(ref_req_obj);
    }

    LOG(INFO) << "Serialized " << num_reqs_stored << " in-flight requests for snapshot.";
}

void BatchedIndexer::load_state(const nlohmann::json& state) {
    queued_writes = state["queued_writes"].get<int64_t>();

    size_t num_reqs_restored = 0;
    std::set<uint64_t> queue_ids;
    std::map<uint64_t, int64_t> restore_order;

    for(auto& kv: state["req_res_map"].items()) {
        std::shared_ptr<http_req> req = std::make_shared<http_req>();
        req->load_from_json(kv.value()["req"].get<std::string>());
        req->import_enqueue_us = request_time_us();

        std::shared_ptr<http_res> res = std::make_shared<http_res>(nullptr);
        req_res_t req_res(kv.value()["start_ts"].get<uint64_t>(),
                          kv.value()["prev_req_body"].get<std::string>(), req, res,
                          kv.value()["last_updated"].get<uint64_t>(),
                          kv.value()["num_chunks"].get<uint32_t>(),
                          kv.value()["next_chunk_index"].get<uint32_t>(),
                          kv.value()["is_complete"].get<bool>());

        {
            std::unique_lock mlk(mutex);
            req_res_map.emplace(std::stoull(kv.key()), req_res);
        }

        // add only completed requests to their respective collection-based queues
        // the rest will be added by enqueue() when raft log is completely read

        if(req_res.is_complete) {
            restore_order[req->start_ts] = last_chunk_log_index(req->start_ts, req_res.num_chunks);
            const std::string& coll_name = get_collection_name(req);
            uint64_t queue_id = StringUtils::hash_wy(coll_name.c_str(), coll_name.size()) % num_threads;
            queue_ids.insert(queue_id);
            std::unique_lock qlk(qmutuxes[queue_id].mcv);
            queues[queue_id].emplace_back(req->start_ts);
        }

        num_reqs_restored++;
    }

    if(state.contains("reference_q")) {
        for(const auto& item: state["reference_q"].items()) {
            const nlohmann::json& ref_entry = item.value();
            reference_q.emplace_back(ref_entry["queue_id"], ref_entry["start_ts"]);
        }

        refq_wait.cv.notify_one();
    }

    // Live enqueue order is the last-chunk Raft index, not request start time.
    for(auto queue_id: queue_ids) {
        std::unique_lock lk(qmutuxes[queue_id].mcv);
        std::sort(queues[queue_id].begin(), queues[queue_id].end(), [&](uint64_t a, uint64_t b) {
            return std::tie(restore_order[a], a) < std::tie(restore_order[b], b);
        });
        qmutuxes[queue_id].cv.notify_all();
    }

    LOG(INFO) << "Restored " << num_reqs_restored << " in-flight requests from snapshot.";
}

std::shared_mutex& BatchedIndexer::get_pause_mutex() {
    return pause_mutex;
}

void BatchedIndexer::clear_skip_indices() {
    delete skip_index_iter;
    skip_index_iter = meta_store->scan(SKIP_INDICES_PREFIX, skip_index_iter_upper_bound);

    while(skip_index_iter->Valid() && skip_index_iter->key().starts_with(SKIP_INDICES_PREFIX)) {
        meta_store->remove(skip_index_iter->key().ToString());
        skip_index_iter->Next();
    }

    meta_store->flush();
}

size_t BatchedIndexer::get_reference_q_size() {
    std::lock_guard lk(refq_wait.mcv);
    return reference_q.size();
}
