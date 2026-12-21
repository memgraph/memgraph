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

#pragma once

#include <vector>

#include "communication/bolt/v1/exceptions.hpp"
#include "glue/communication.hpp"
#include "query/typed_value.hpp"
#include "storage/v2/result.hpp"
#include "storage/v2/view.hpp"

namespace memgraph::storage {
class Storage;
}  // namespace memgraph::storage

namespace memgraph::glue {

/// Wrapper around TEncoder which converts TypedValue to Value
/// before forwarding the calls to original TEncoder.
template <typename TEncoder>
class TypedValueResultStream {
 public:
  TypedValueResultStream(TEncoder *encoder, storage::Storage *storage,
                         query::FineGrainedAuthChecker const *auth_checker)
      : storage_{storage}, auth_checker_{auth_checker}, encoder_(encoder) {}

  void Result(const std::vector<query::TypedValue> &values, storage::NameLookupCache *names) {
    // Splitting the MessageRecord allows us to skip vector insertion and just directly encode the value
    encoder_->MessageRecordHeader(values.size());
    for (const auto &v : values) {
      auto maybe_value = ToBoltValue(v, storage_, storage::View::NEW, auth_checker_, names);
      if (!maybe_value) {
        switch (maybe_value.error()) {
          case storage::Error::DELETED_OBJECT:
            throw communication::bolt::ClientError("Returning a deleted object as a result.");
          case storage::Error::NONEXISTENT_OBJECT:
            throw communication::bolt::ClientError("Returning a nonexistent object as a result.");
          case storage::Error::VERTEX_HAS_EDGES:
          case storage::Error::SERIALIZATION_ERROR:
          case storage::Error::PROPERTIES_DISABLED:
            throw communication::bolt::ClientError("Unexpected storage error when streaming results.");
        }
      }
      encoder_->MessageRecordAppendValue(maybe_value.value());
    }
    if (!encoder_->MessageRecordFinalize()) {
      throw communication::bolt::ClientError("Failed to send result to client!");
    }
  }

 private:
  // NOTE: Needed only for ToBoltValue conversions
  storage::Storage *storage_;
  query::FineGrainedAuthChecker const *auth_checker_;
  TEncoder *encoder_;
};

}  // namespace memgraph::glue
