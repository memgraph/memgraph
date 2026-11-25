// Copyright 2026 Memgraph Ltd.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
// License, and you may not use this file except in compliance with the Business Source License.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0, included in the file
// licenses/APL.txt.

#include <rocksdb/db.h>
#include <rocksdb/iterator.h>
#include <rocksdb/options.h>
#include <rocksdb/slice.h>
#include <rocksdb/status.h>
#include <rocksdb/write_batch.h>

#include "kvstore/kvstore.hpp"
#include "kvstore/rocksdb_options.hpp"
#include "utils/file.hpp"
#include "utils/memory_tracker.hpp"

namespace memgraph::kvstore {

namespace {
// RocksDB is not exception-safe, so the memory limit must never throw from an allocation inside it.
using OomBlocker = utils::MemoryTracker::OutOfMemoryExceptionBlocker;

// Destroying a RocksDB iterator releases its read state, which can allocate.
struct IteratorDeleter {
  void operator()(rocksdb::Iterator *it) const {
    const OomBlocker oom_blocker;
    delete it;
  }
};

using IteratorPtr = std::unique_ptr<rocksdb::Iterator, IteratorDeleter>;
}  // namespace

struct KVStore::impl {
  std::filesystem::path storage;
  std::unique_ptr<rocksdb::DB> db;
  rocksdb::Options options;
};

KVStore::KVStore(std::filesystem::path storage) : pimpl_(std::make_unique<impl>()) {
  const OomBlocker oom_blocker;
  pimpl_->storage = std::move(storage);
  if (!utils::EnsureDir(pimpl_->storage))
    throw KVStoreError("Folder for the key-value store " + pimpl_->storage.string() + " couldn't be initialized!");
  ApplyRocksDBLogConfig(pimpl_->options);
  pimpl_->options.create_if_missing = true;
  rocksdb::DB *db = nullptr;
  auto s = rocksdb::DB::Open(pimpl_->options, pimpl_->storage.c_str(), &db);
  if (!s.ok())
    throw KVStoreError("RocksDB couldn't be initialized inside " + pimpl_->storage.string() + " -- " +
                       std::string(s.ToString()));
  pimpl_->db.reset(db);
}

KVStore::~KVStore() {
  const OomBlocker oom_blocker;
  if (pimpl_ == nullptr) return;
  (void)pimpl_->db->SyncWAL();
  (void)pimpl_->db->Close();
  // Destroy the database and its options while the blocker is still open.
  pimpl_.reset();
}

KVStore::KVStore(KVStore &&other) { pimpl_ = std::move(other.pimpl_); }

KVStore &KVStore::operator=(KVStore &&other) {
  const OomBlocker oom_blocker;
  pimpl_ = std::move(other.pimpl_);
  return *this;
}

bool KVStore::Put(std::string_view key, std::string_view value) {
  const OomBlocker oom_blocker;
  auto s = pimpl_->db->Put(rocksdb::WriteOptions(), key, value);
  return s.ok();
}

bool KVStore::PutMultiple(const std::map<std::string, std::string> &items) {
  const OomBlocker oom_blocker;
  rocksdb::WriteBatch batch;
  for (const auto &item : items) {
    batch.Put(item.first, item.second);
  }
  auto s = pimpl_->db->Write(rocksdb::WriteOptions(), &batch);
  return s.ok();
}

std::optional<std::string> KVStore::Get(std::string_view key) const noexcept {
  const OomBlocker oom_blocker;
  std::string value;
  auto s = pimpl_->db->Get(rocksdb::ReadOptions(), key, &value);
  if (!s.ok()) return std::nullopt;
  return value;
}

#ifdef MG_ENTERPRISE
std::expected<std::optional<std::string>, std::string> KVStore::GetOrError(std::string_view key) const {
  const OomBlocker oom_blocker;
  std::string value;
  auto s = pimpl_->db->Get(rocksdb::ReadOptions(), key, &value);
  if (s.IsNotFound()) return std::optional<std::string>{};
  if (!s.ok()) return std::unexpected(s.ToString());
  return std::optional<std::string>{std::move(value)};
}
#endif

bool KVStore::Delete(std::string_view key) {
  const OomBlocker oom_blocker;
  auto s = pimpl_->db->Delete(rocksdb::WriteOptions(), key);
  return s.ok();
}

bool KVStore::DeleteMultiple(const std::vector<std::string> &keys) {
  const OomBlocker oom_blocker;
  rocksdb::WriteBatch batch;
  for (const auto &key : keys) {
    batch.Delete(key);
  }
  auto s = pimpl_->db->Write(rocksdb::WriteOptions(), &batch);
  return s.ok();
}

bool KVStore::DeletePrefix(const std::string &prefix) {
  const OomBlocker oom_blocker;
  rocksdb::WriteBatch batch;
  const IteratorPtr iter(pimpl_->db->NewIterator(rocksdb::ReadOptions()));
  for (iter->Seek(prefix); iter->Valid() && iter->key().starts_with(prefix); iter->Next()) {
    batch.Delete(iter->key());
  }
  auto s = pimpl_->db->Write(rocksdb::WriteOptions(), &batch);
  return s.ok();
}

bool KVStore::SyncWal() {
  const OomBlocker oom_blocker;
  if (!pimpl_) {
    return true;
  }
  return pimpl_->db->SyncWAL().ok();
}

bool KVStore::PutAndDeleteMultiple(const std::map<std::string, std::string> &items,
                                   const std::vector<std::string> &keys) {
  const OomBlocker oom_blocker;
  rocksdb::WriteBatch batch;
  for (const auto &item : items) {
    batch.Put(item.first, item.second);
  }
  for (const auto &key : keys) {
    batch.Delete(key);
  }
  auto s = pimpl_->db->Write(rocksdb::WriteOptions(), &batch);
  return s.ok();
}

// iterator

struct KVStore::iterator::impl {
  const KVStore *kvstore;
  std::string prefix;
  IteratorPtr it;
  std::pair<std::string, std::string> disk_prop;
};

KVStore::iterator::iterator(const KVStore *kvstore, const std::string &prefix, bool at_end)
    : pimpl_(std::make_unique<impl>()) {
  const OomBlocker oom_blocker;
  pimpl_->kvstore = kvstore;
  pimpl_->prefix = prefix;
  pimpl_->it = IteratorPtr(pimpl_->kvstore->pimpl_->db->NewIterator(rocksdb::ReadOptions()));
  pimpl_->it->Seek(pimpl_->prefix);
  if (!pimpl_->it->Valid() || !pimpl_->it->key().starts_with(pimpl_->prefix) || at_end) pimpl_->it = nullptr;
}

KVStore::iterator::iterator(KVStore::iterator &&other) { pimpl_ = std::move(other.pimpl_); }

KVStore::iterator::~iterator() = default;

KVStore::iterator &KVStore::iterator::operator=(KVStore::iterator &&other) {
  pimpl_ = std::move(other.pimpl_);
  return *this;
}

KVStore::iterator &KVStore::iterator::operator++() {
  const OomBlocker oom_blocker;
  pimpl_->it->Next();
  if (!pimpl_->it->Valid() || !pimpl_->it->key().starts_with(pimpl_->prefix)) pimpl_->it = nullptr;
  return *this;
}

bool KVStore::iterator::operator==(const iterator &other) const {
  return pimpl_->kvstore == other.pimpl_->kvstore && pimpl_->prefix == other.pimpl_->prefix &&
         pimpl_->it == other.pimpl_->it;
}

bool KVStore::iterator::operator!=(const iterator &other) const { return !(*this == other); }

KVStore::iterator::reference KVStore::iterator::operator*() {
  pimpl_->disk_prop = {pimpl_->it->key().ToString(), pimpl_->it->value().ToString()};
  return pimpl_->disk_prop;
}

KVStore::iterator::pointer KVStore::iterator::operator->() { return &**this; }

void KVStore::iterator::SetInvalid() { pimpl_->it = nullptr; }

bool KVStore::iterator::IsValid() { return pimpl_->it != nullptr; }

// TODO(ipaljak) The complexity of the size function should be at most
//               logarithmic.
size_t KVStore::Size(const std::string &prefix) const {
  size_t size = 0;
  for (auto it = this->begin(prefix); it != this->end(prefix); ++it) ++size;
  return size;
}

bool KVStore::CompactRange(const std::string &begin_prefix, const std::string &end_prefix) {
  const OomBlocker oom_blocker;
  rocksdb::CompactRangeOptions options;
  rocksdb::Slice begin(begin_prefix);
  rocksdb::Slice end(end_prefix);
  auto s = pimpl_->db->CompactRange(options, &begin, &end);
  return s.ok();
}

}  // namespace memgraph::kvstore
