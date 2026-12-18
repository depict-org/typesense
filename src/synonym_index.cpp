#include "synonym_index.h"
#include "posting.h"
#include "stemmer_manager.h"
#include <chrono>

namespace {
bool stem_key_allowed(const std::vector<std::string>& phrase) {
    return !phrase.empty() && std::all_of(phrase.begin(), phrase.end(), [](const auto& token) {
        return !token.empty() && std::none_of(token.begin(), token.end(), [](unsigned char c) {
            return c >= '0' && c <= '9';
        });
    });
}

std::vector<std::vector<std::string>> synonym_keys(const synonym_t& synonym) {
    return synonym.root.empty() ? synonym.synonyms : std::vector<std::vector<std::string>>{synonym.root};
}
}

// Build lookup keys when a synonym loads or changes. Do not scan definitions during a search.
void SynonymIndex::add_stemmed_synonym(const synonym_t& synonym) {
    auto& manager = StemmerManager::get_instance();
    if(!manager.validate_language(synonym.locale)) {
        return;
    }
    auto stemmer = manager.get_stemmer(synonym.locale);
    synonym_t normalized;
    normalized.id = synonym.id;
    normalized.locale = synonym.locale;
    auto stem = [&](std::vector<std::string> phrase) {
        for(auto& token : phrase) {
            token = stemmer->stem(token);
        }
        return phrase;
    };
    if(!synonym.root.empty() && !stem_key_allowed(synonym.root)) {
        return;
    }
    std::vector<std::vector<std::string>> phrase_keys;
    phrase_keys.reserve(synonym.synonyms.size());
    for(const auto& phrase : synonym.synonyms) {
        phrase_keys.push_back(stem(phrase));
    }
    if(!synonym.root.empty()) {
        // Trie insertion and removal use raw_root to identify a one-way rule.
        normalized.raw_root = synonym.raw_root;
        normalized.root = stem(synonym.root);
        normalized.synonyms.clear();
    } else {
        normalized.synonyms.clear();
        for(size_t phrase_index = 0; phrase_index < synonym.synonyms.size(); ++phrase_index) {
            if(stem_key_allowed(synonym.synonyms[phrase_index]) &&
               stem_key_allowed(phrase_keys[phrase_index])) {
                normalized.synonyms.push_back(phrase_keys[phrase_index]);
            }
        }
    }
    auto keys = synonym_keys(normalized);
    if(keys.empty() || std::any_of(keys.begin(), keys.end(), [](const auto& key) {
        return !stem_key_allowed(key);
    })) {
        return;
    }
    auto& trie = stemmed_tries[synonym.locale];
    if(!trie) {
        trie = std::make_unique<synonym_node_t>();
    }
    trie->add(normalized);
    for(const auto& key : keys) {
        stemmed_key_ids[{synonym.locale, key}].insert(synonym.id);
    }
    stemmed_definitions[synonym.id] = {std::move(normalized), std::move(phrase_keys)};
}

void SynonymIndex::remove_stemmed_synonym(const std::string& id) {
    auto found = stemmed_definitions.find(id);
    if(found == stemmed_definitions.end()) {
        return;
    }
    const auto& synonym = found->second.lookup;
    auto& trie = stemmed_tries.at(synonym.locale);
    trie->remove(synonym);
    trie->cleanup();
    for(const auto& key : synonym_keys(synonym)) {
        auto owners = stemmed_key_ids.find({synonym.locale, key});
        if(owners != stemmed_key_ids.end()) {
            owners->second.erase(id);
            if(owners->second.empty()) {
                stemmed_key_ids.erase(owners);
            }
        }
    }
    stemmed_definitions.erase(found);
}


bool SynonymIndex::synonym_reduction(const std::vector<std::string>& tokens,
                                     const std::string& locale,
                                     std::vector<std::vector<std::string>>& results,
                                     bool synonym_prefix,
                                     uint32_t synonym_num_typos,
                                     uint64_t deadline_begin_us,
                                     uint64_t deadline_budget_us,
                                     const std::vector<std::string>* stemmed_tokens) const {
    return synonym_reduction_across_sets({this}, tokens, locale, results, synonym_prefix,
                                         synonym_num_typos, deadline_begin_us, deadline_budget_us,
                                         stemmed_tokens);
}

bool SynonymIndex::synonym_reduction_across_sets(const std::vector<const SynonymIndex*>& indexes,
                                     const std::vector<std::string>& tokens, const std::string& locale,
                                     std::vector<std::vector<std::string>>& results,
                                     bool synonym_prefix, uint32_t synonym_num_typos,
                                     uint64_t deadline_begin_us, uint64_t deadline_budget_us,
                                     const std::vector<std::string>* stemmed_tokens) {
    if(indexes.empty()) {
        return true;
    }
    // Lock in one order, even when collections list their sets in different orders.
    const std::set<const SynonymIndex*> unique_indexes(indexes.begin(), indexes.end());
    std::vector<std::shared_lock<std::shared_mutex>> locks;
    for(const auto* index : unique_indexes) {
        locks.emplace_back(index->mutex);
    }
    auto expired = [&]() {
        const auto now_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        return uint64_t(now_us) - deadline_begin_us > deadline_budget_us;
    };
    struct selected_matches_t {
        const SynonymIndex* index;
        std::vector<std::vector<synonym_match_t>> matches;
    };
    std::vector<selected_matches_t> selected;
    std::set<const SynonymIndex*> seen;
    const bool use_stems = stemmed_tokens && stemmed_tokens->size() == tokens.size();
    std::vector<bool> existing_match(use_stems ? tokens.size() : 0, false);
    for(const auto* index : indexes) {
        if(!seen.insert(index).second || index->synonym_definitions.empty()) {
            continue;
        }
        selected.push_back({index, std::vector<std::vector<synonym_match_t>>(tokens.size())});
        auto& matches = selected.back().matches;
        for(size_t start = 0; start < tokens.size(); ++start) {
            if(expired()) {
                return false;
            }
            index->synonym_trie_root.get_synonyms(tokens, matches[start], synonym_num_typos,
                                                  start, synonym_prefix);
            if(use_stems && !existing_match[start]) {
                existing_match[start] = std::any_of(matches[start].begin(), matches[start].end(),
                    [&](const auto& match) {
                        const auto id = index->synonym_ids_index_map.find(match.synonym_id);
                        if(id == index->synonym_ids_index_map.end()) {
                            return false;
                        }
                        const auto found = index->synonym_definitions.find(id->second);
                        if(found == index->synonym_definitions.end()) {
                            return false;
                        }
                        const auto& definition = found->second;
                        return definition.locale == locale && (definition.root.empty() ||
                            (definition.root.size() == match.end_index - match.start_index &&
                             std::equal(definition.root.begin(), definition.root.end(),
                                        tokens.begin() + match.start_index)));
                    });
            }
        }
    }
    // Count owners across the selected sets. An ID is unique only inside its own set.
    std::map<std::vector<std::string>, size_t> owner_counts;
    for(auto& entry : selected) {
        const auto* index = entry.index;
        const auto trie = use_stems ? index->stemmed_tries.find(locale) : index->stemmed_tries.end();
        if(trie != index->stemmed_tries.end()) {
            for(size_t start = 0; start < tokens.size(); ++start) {
                if(expired()) {
                    return false;
                }
                if(existing_match[start]) {
                    continue;
                }
                std::vector<synonym_match_t> matches;
                trie->second->get_synonyms(*stemmed_tokens, matches, 0, start, false);
                for(auto& match : matches) {
                    std::vector<std::string> raw(tokens.begin() + match.start_index,
                                                 tokens.begin() + match.end_index);
                    if(!stem_key_allowed(raw)) {
                        continue;
                    }
                    std::vector<std::string> key(stemmed_tokens->begin() + match.start_index,
                                                 stemmed_tokens->begin() + match.end_index);
                    auto count = owner_counts.find(key);
                    if(count == owner_counts.end()) {
                        size_t owners = 0;
                        for(const auto& candidate : selected) {
                            const auto found = candidate.index->stemmed_key_ids.find({locale, key});
                            if(found != candidate.index->stemmed_key_ids.end()) {
                                owners += found->second.size();
                            }
                        }
                        count = owner_counts.emplace(std::move(key), owners).first;
                    }
                    if(count->second == 1) {
                        match.stemmed = true;
                        entry.matches[start].push_back(std::move(match));
                    }
                }
            }
        }
        // Keep each set's expansion order and cap. Do not combine rules from separate sets.
        if(!index->expand_synonyms_locked(tokens, locale, results, entry.matches,
                                          deadline_begin_us, deadline_budget_us, stemmed_tokens)) {
            return false;
        }
    }
    return true;
}

bool SynonymIndex::expand_synonyms_locked(const std::vector<std::string>& tokens,
                                     const std::string& locale,
                                     std::vector<std::vector<std::string>>& results,
                                     const std::vector<std::vector<synonym_match_t>>& synonym_matches,
                                     uint64_t deadline_begin_us, uint64_t deadline_budget_us,
                                     const std::vector<std::string>* stemmed_tokens) const {
    auto expired = [&]() {
        const auto now_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        return uint64_t(now_us) - deadline_begin_us > deadline_budget_us;
    };

    // Paris P1 2026-11-19: complete suffix copies made memory quadratic in query tokens.
    // Owner: w28. Shared nodes keep the existing 200-per-cell cap and expansion order.
    constexpr std::size_t kMaxExpansionsPerCell = 200;
    constexpr uint32_t END = UINT32_MAX;
    constexpr uint32_t NO_CELL = UINT32_MAX;
    struct expansion_node_t {
        const std::string* token;
        uint32_t next;
        uint32_t final_cell = NO_CELL;
        uint32_t rank_in_cell = 0;
    };
    std::vector<expansion_node_t> nodes;
    auto expansion_less = [&](uint32_t left, uint32_t right) {
        while(left != right) {
            if(left == END || right == END) {
                return left == END;
            }
            const auto& left_node = nodes[left];
            const auto& right_node = nodes[right];
            if(left_node.final_cell != NO_CELL && left_node.final_cell == right_node.final_cell) {
                return left_node.rank_in_cell < right_node.rank_in_cell;
            }
            const auto cmp = left_node.token->compare(*right_node.token);
            if(cmp != 0) {
                return cmp < 0;
            }
            left = left_node.next;
            right = right_node.next;
        }
        return false;
    };
    using expansion_cell_t = std::set<uint32_t, decltype(expansion_less)>;
    std::vector<expansion_cell_t> cells(tokens.size() + 1, expansion_cell_t(expansion_less));
    cells[tokens.size()].insert(END);
    for(std::size_t i = tokens.size(); i-- > 0;) {
        if(expired()) {
            return false;
        }
        auto& cell = cells[i];
        auto insert = [&](const std::vector<std::string>& phrase, uint32_t suffix) {
            const auto mark = nodes.size();
            for(auto it = phrase.rbegin(); it != phrase.rend(); ++it) {
                nodes.push_back({&*it, suffix});
                suffix = nodes.size() - 1;
            }
            if(!cell.insert(suffix).second) {
                nodes.resize(mark);
            }
        };

        for(const auto suffix : cells[i + 1]) {
            const auto head = nodes.size();
            nodes.push_back({&tokens[i], suffix});
            cell.insert(head);
        }

        for(const auto& sm : synonym_matches[i]) {
            if(cell.size() == kMaxExpansionsPerCell) {
                break;
            }
            auto idxIt = synonym_ids_index_map.find(sm.synonym_id);
            if(idxIt == synonym_ids_index_map.end()) {
                continue;
            }
            auto defIt = synonym_definitions.find(idxIt->second);
            if(defIt == synonym_definitions.end()) {
                continue;
            }
            const auto& def = defIt->second;
            if(def.locale != locale) {
                continue;
            }
            const auto* root = &def.root;
            const stemmed_synonym_t* stemmed_definition = nullptr;
            if(sm.stemmed) {
                const auto found = stemmed_definitions.find(sm.synonym_id);
                if(found == stemmed_definitions.end() || !stemmed_tokens) {
                    continue;
                }
                stemmed_definition = &found->second;
                root = &stemmed_definition->lookup.root;
            }
            const auto& matched_tokens = sm.stemmed ? *stemmed_tokens : tokens;
            if(!root->empty() &&
               (root->size() != sm.end_index - sm.start_index ||
                !std::equal(root->begin(), root->end(), matched_tokens.begin() + sm.start_index))) {
                continue;
            }
            for(const auto suffix : cells[sm.end_index]) {
                for(size_t phrase_index = 0; phrase_index < def.synonyms.size(); ++phrase_index) {
                    if(cell.size() == kMaxExpansionsPerCell) {
                        break;
                    }
                    if(stemmed_definition) {
                        const auto& key = stemmed_definition->phrase_keys[phrase_index];
                        // Only a stem match skips its equivalent phrase. Keep raw expansions unchanged.
                        if(key.size() == sm.end_index - sm.start_index &&
                           std::equal(key.begin(), key.end(), matched_tokens.begin() + sm.start_index)) {
                            continue;
                        }
                    }
                    const auto& phrase = def.synonyms[phrase_index];
                    insert(phrase, suffix);
                }
                if(cell.size() == kMaxExpansionsPerCell) {
                    break;
                }
            }
        }
        uint32_t rank = 0;
        for(const auto head : cell) {
            // Empty phrases can reuse a head already ranked in another finished cell.
            if(head != END && nodes[head].final_cell == NO_CELL) {
                nodes[head].final_cell = i;
                nodes[head].rank_in_cell = rank;
            }
            ++rank;
        }
    }

    for(const auto head : cells[0]) {
        std::vector<std::string> expansion;
        for(auto node = head; node != END; node = nodes[node].next) {
            expansion.push_back(*nodes[node].token);
        }
        if(expansion != tokens) {
            results.push_back(std::move(expansion));
        }
    }
    return true;
}

Option<bool> SynonymIndex::add_synonym(const synonym_t& synonym,
                                       bool write_to_store) {
    std::unique_lock write_lock(mutex);
    if(synonym_ids_index_map.count(synonym.id) != 0) {
        write_lock.unlock();
        // first we have to delete existing entries so we can upsert
        Option<bool> rem_op = remove_synonym(synonym.id);
        if (!rem_op.ok()) {
            return rem_op;
        }
        write_lock.lock();
    }

    synonym_definitions[synonym_index] = synonym;
    synonym_ids_index_map[synonym.id] = synonym_index;

    std::vector<std::string> keys;

    if(!synonym.root.empty()) {
        auto root_tokens_str = StringUtils::join(synonym.root, " ");
        keys.push_back(root_tokens_str);
    } else {
        for(const auto & syn_tokens : synonym.synonyms) {
            auto synonyms_str = StringUtils::join(syn_tokens, " ");
            keys.push_back(synonyms_str);
        }
    }


    ++synonym_index;

    synonym_trie_root.add(synonym);
    add_stemmed_synonym(synonym);

    write_lock.unlock();

    if(write_to_store) {
        bool inserted = store->insert(get_synonym_key(name, synonym.id), synonym.to_view_json().dump());
        if(!inserted) {
            return Option<bool>(500, "Error while storing the synonym on disk.");
        }
    }

    return Option<bool>(true);
}

bool SynonymIndex::get_synonym(const std::string& id, synonym_t& synonym) {
    std::shared_lock lock(mutex);

    if(synonym_ids_index_map.count(id) != 0) {
        auto index = synonym_ids_index_map.at(id);
        synonym = synonym_definitions.at(index);
        return true;
    }

    return false;
}

Option<bool> SynonymIndex::remove_synonym(const std::string &id) {
    std::unique_lock lock(mutex);
    const auto& syn_iter = synonym_ids_index_map.find(id);

    if(syn_iter != synonym_ids_index_map.end()) {
        bool removed = store->remove(get_synonym_key(name, id));
        if(!removed) {
            return Option<bool>(500, "Error while deleting the synonym from disk.");
        }

        const auto& synonym = synonym_definitions.at(syn_iter->second);
        std::vector<std::string> keys;

        auto root_str = StringUtils::join(synonym.root, " ");
        keys.push_back(root_str);

        for(const auto & syn_tokens : synonym.synonyms) {
            auto synonyms_str = StringUtils::join(syn_tokens, " ");
            keys.push_back(synonyms_str);
        }

        auto index = synonym_ids_index_map.at(id);
        synonym_ids_index_map.erase(id);
        synonym_trie_root.remove(synonym);
        synonym_trie_root.cleanup();
        remove_stemmed_synonym(id);
        synonym_definitions.erase(index);

        return Option<bool>(true);
    }

    return Option<bool>(404, "Could not find that `id`.");
}

Option<std::map<uint32_t, synonym_t*>> SynonymIndex::get_synonyms(uint32_t limit, uint32_t offset) {
    std::shared_lock lock(mutex);
    std::map<uint32_t, synonym_t*> synonyms_map;

    auto synonym_it = synonym_definitions.begin();

    if(offset > 0) {
        if(offset >= synonym_definitions.size()) {
            return Option<std::map<uint32_t, synonym_t*>>(400, "Invalid offset param.");
        }

        std::advance(synonym_it, offset);
    }

    auto synonym_end = synonym_definitions.end();

    if(limit > 0 && (offset + limit < synonym_definitions.size())) {
        synonym_end = synonym_it;
        std::advance(synonym_end, limit);
    }

    while (synonym_it != synonym_end) {
        synonyms_map[synonym_it->first] = &synonym_it->second;
        synonym_it++;
    }

    return Option<std::map<uint32_t, synonym_t*>>(synonyms_map);
}

std::string SynonymIndex::get_synonym_key(const std::string & index_name, const std::string & synonym_id) {
    return std::string(COLLECTION_SYNONYM_PREFIX) + "_" + index_name + "_" + synonym_id;
}

Option<bool> synonym_t::parse(const nlohmann::json& synonym_json, synonym_t& syn) {
    if(synonym_json.count("id") == 0) {
        return Option<bool>(400, "Missing `id` field.");
    }

    if(synonym_json.count("synonyms") == 0) {
        return Option<bool>(400, "Could not find an array of `synonyms`");
    }

    if (!synonym_json["synonyms"].is_array() || synonym_json["synonyms"].empty()) {
        return Option<bool>(400, "Could not find an array of `synonyms`");
    }

    if(synonym_json.count("locale") != 0) {
        if(!synonym_json["locale"].is_string()) {
            return Option<bool>(400, "Synonym `locale` should be a string.`");
        }

        syn.locale = synonym_json["locale"].get<std::string>();
    }

    if(synonym_json.count("symbols_to_index") != 0) {
        if(!synonym_json["symbols_to_index"].is_array() || synonym_json["symbols_to_index"].empty() ||
            !synonym_json["symbols_to_index"][0].is_string()) {
            return Option<bool>(400, "Synonym `symbols_to_index` should be an array of strings.");
        }

        auto symbols = synonym_json["symbols_to_index"].get<std::vector<std::string>>();
        for(auto symbol: symbols) {
            if(symbol.size() != 1) {
                return Option<bool>(400, "Synonym `symbols_to_index` should be an array of single character symbols.");
            }

            syn.symbols.push_back(symbol[0]);
        }
    }

    if(synonym_json.count("root") != 0) {
        std::vector<std::string> tokens;

        if(synonym_json["root"].is_string()) {
            Tokenizer(synonym_json["root"].get<std::string>(), true, false, syn.locale, syn.symbols).tokenize(tokens);
            syn.raw_root = synonym_json["root"].get<std::string>();
        } else if(synonym_json["root"].is_array()) {
            // Typesense 0.23.1 and below incorrectly stored root as array
            for(const auto& root_ele: synonym_json["root"]) {
                if(!root_ele.is_string()) {
                    return Option<bool>(400, "Synonym root is not valid.");
                }

                tokens.push_back(root_ele.get<std::string>());
            }

            syn.raw_root = StringUtils::join(tokens, " ");
        } else {
            return Option<bool>(400, "Key `root` should be a string.");
        }

        syn.root = tokens;
    }

    for(const auto& synonym: synonym_json["synonyms"]) {
        std::vector<std::string> tokens;
        if(synonym.is_string()) {
            Tokenizer(synonym.get<std::string>(), true, false, syn.locale, syn.symbols).tokenize(tokens);
            syn.raw_synonyms.push_back(synonym.get<std::string>());
        } else if(synonym.is_array()) {
            // Typesense 0.23.1 and below incorrectly stored synonym as array
            if(synonym.empty()) {
                return Option<bool>(400, "Could not find a valid string array of `synonyms`");
            }

            for(const auto& ele: synonym) {
                if(!ele.is_string() || ele.get<std::string>().empty()) {
                    return Option<bool>(400, "Could not find a valid string array of `synonyms`");
                }
                tokens.push_back(ele.get<std::string>());
            }

            syn.raw_synonyms.push_back(StringUtils::join(tokens, " "));
        } else {
            return Option<bool>(400, "Could not find a valid string array of `synonyms`");
        }

        syn.synonyms.push_back(tokens);
    }

    syn.id = synonym_json["id"];
    return Option<bool>(true);
}

nlohmann::json synonym_t::to_view_json() const {
    nlohmann::json obj;
    obj["id"] = id;
    obj["root"] = raw_root;

    obj["synonyms"] = nlohmann::json::array();

    for(const auto& synonym: raw_synonyms) {
        obj["synonyms"].push_back(synonym);
    }

    if(!locale.empty()) {
        obj["locale"] = locale;
    }

    if(!symbols.empty()) {
        obj["symbols_to_index"] = nlohmann::json::array();
        for(char c: symbols) {
            obj["symbols_to_index"].push_back(std::string(1, c));
        }
    }

    return obj;
}

Option<bool> synonym_node_t::add(const synonym_t& syn) {
    if(!syn.raw_root.empty()) {
        auto& tokens = syn.root;
        auto current_node = this;
        for(size_t i = 0; i < tokens.size(); i++) {
            auto& token = tokens[i];
            synonym_node_t* child_node = current_node->children[token];

            if(child_node == nullptr) {
                child_node = new synonym_node_t();
                child_node->token = token;
                current_node->children[token] = child_node;
                art_document document(current_node->children_tree_index, current_node->children_tree_index, {0});
                art_insert(current_node->children_tree, (unsigned char *) token.c_str(), token.size() + 1, &document);
                current_node->children_tree_index++;
            }

            if(i == tokens.size() - 1) {
                child_node->terminal_synonym_ids.push_back(syn.id);
            }

            current_node = child_node;
        }
    }

    for(const auto& synonym: syn.synonyms) {
        auto& tokens = synonym;
        auto current_node = this;

        for(size_t i = 0; i < tokens.size(); i++) {
            auto& token = tokens[i];
            synonym_node_t* child_node = current_node->children[token];

            if(child_node == nullptr) {
                child_node = new synonym_node_t();
                child_node->token = token;
                current_node->children[token] = child_node;
                art_document document(current_node->children_tree_index, current_node->children_tree_index, {0});
                art_insert(current_node->children_tree, (unsigned char *) token.c_str(), token.size() + 1, &document);
                current_node->children_tree_index++;
            }

            if(i == tokens.size() - 1) {
                child_node->terminal_synonym_ids.push_back(syn.id);
            }

            current_node = child_node;
        }
    }

    return Option<bool>(true);
}

Option<bool> synonym_node_t::remove(const synonym_t& syn) {
    if(!syn.raw_root.empty()) {
        auto& tokens = syn.root;
        auto current_node = this;
        for(size_t i = 0; i < tokens.size(); i++) {
            auto& token = tokens[i];
            synonym_node_t* child_node = current_node->children[token];

            if(child_node == nullptr) {
                return Option<bool>(404, "Could not find the synonym.");
            }

            if(i == tokens.size() - 1) {
                auto it = std::find(child_node->terminal_synonym_ids.begin(), child_node->terminal_synonym_ids.end(), syn.id);
                if(it != child_node->terminal_synonym_ids.end()) {
                    child_node->terminal_synonym_ids.erase(it);
                }
            }
            

            current_node = child_node;
        }
    }

    for(const auto& synonym: syn.synonyms) {
        auto& tokens = synonym;
        auto current_node = this;

        for(size_t i = 0; i < tokens.size(); i++) {
            auto& token = tokens[i];
            synonym_node_t* child_node = current_node->children[token];

            if(child_node == nullptr) {
                return Option<bool>(404, "Could not find the synonym.");
            }

            if(i == tokens.size() - 1) {
                auto it = std::find(child_node->terminal_synonym_ids.begin(), child_node->terminal_synonym_ids.end(), syn.id);
                if(it != child_node->terminal_synonym_ids.end()) {
                    child_node->terminal_synonym_ids.erase(it);
                }
            }

            current_node = child_node;
        }
    }

    return Option<bool>(true);
}


Option<bool> synonym_node_t::get_synonyms(const std::vector<std::string>& tokens, std::vector<synonym_match_t>& synonyms, uint32_t num_typos, size_t start_index, bool synonym_prefix) const {
    return get_synonyms(tokens, synonyms, num_typos, synonym_prefix, start_index, start_index);
}


Option<bool> synonym_node_t::get_synonyms(const std::vector<std::string>& tokens, std::vector<synonym_match_t>& synonyms, uint32_t num_typos, bool synonym_prefix, size_t start_index, size_t current_index) const {
    if(current_index > tokens.size()) {
        return Option<bool>(true);
    }

    for (const auto& terminal_synonym_id : terminal_synonym_ids) {
        auto synonym = synonym_match_t();
        synonym.synonym_id = terminal_synonym_id;
        synonym.start_index = start_index;
        synonym.end_index = current_index;
        synonyms.push_back(synonym);
    }

    if(current_index == tokens.size()) {
        return Option<bool>(true);
    }

    auto matching_children = get_matching_children(tokens[current_index], num_typos, synonym_prefix);
    for (const auto& child_node : matching_children) {
        child_node->get_synonyms(tokens, synonyms, num_typos, synonym_prefix, start_index, current_index + 1);
    }

    return Option<bool>(true);
}

std::vector<synonym_node_t*> synonym_node_t::get_matching_children(const std::string& token, uint32_t num_typos, bool synonym_prefix) const {
    auto it = children.find(token);
    if(it != children.end()) {
        return {it->second};
    }


    // do fuzzy search if the token is not found
    std::vector<art_leaf*> leaves;
    std::set<std::string> exclude_leaves;
    auto term_len = synonym_prefix ? token.size() : token.size() + 1;
    art_fuzzy_search((art_tree*) children_tree, (unsigned char*)token.c_str(), term_len, 0, num_typos,
                     10, FREQUENCY, synonym_prefix, false, "", nullptr, 0, leaves, exclude_leaves);
    
    std::vector<synonym_node_t*> matching_children;
    for (const auto &leaf: leaves) {
        auto child_node = children.find((char*)leaf->key);
        if (child_node != children.end()) {
            matching_children.push_back(child_node->second);
        }
    }

    return matching_children;
}

void synonym_node_t::cleanup() {
    cleanup(this, nullptr);
}

bool synonym_node_t::cleanup(synonym_node_t* node, synonym_node_t* parent) {
    if(node == nullptr) {
        return false;
    }

    std::vector<std::string> keys_to_delete;

    for(auto& child: node->children) {
        auto to_delete = cleanup(child.second, node);
        if(to_delete) {
            keys_to_delete.push_back(child.first);
        }
    }

    for(auto& key: keys_to_delete) {
        auto child = node->children.find(key);
        if(child != node->children.end()) {
            delete child->second;
            node->children.erase(child);
        }
    }

    if(node->terminal_synonym_ids.empty() && node->children.empty() && parent != nullptr) {
        return true;
    }

    return false;
}

nlohmann::json SynonymIndex::to_view_json() const {
    nlohmann::json obj;
    obj["items"] = nlohmann::json::array();
    for (const auto& [index, synonym] : synonym_definitions) {
        obj["items"].push_back(synonym.to_view_json());
    }
    obj["name"] = name;
    return obj;
}
