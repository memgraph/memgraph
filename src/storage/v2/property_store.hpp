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

#include "storage/v2/constraints/type_constraints_validator.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/property_store_types.hpp"
#include "storage/v2/property_value.hpp"

#include <gflags/gflags.h>
#include <array>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <span>

// NOLINTNEXTLINE (cppcoreguidelines-avoid-non-const-global-variables)
DECLARE_bool(storage_property_store_compression_enabled);
// NOLINTNEXTLINE (cppcoreguidelines-avoid-non-const-global-variables)
DECLARE_uint64(storage_floating_point_resolution_bits);

namespace memgraph::storage {

struct PropertyPath;
class OrderedPropertyPaths;
template <typename T>
struct IndexedPropertyDecoder;

class PropertyStore {
  static_assert(std::endian::native == std::endian::little,
                "PropertyStore supports only architectures using little-endian.");

 public:
  static PropertyStore CreateFromBuffer(std::string_view buffer) {
    PropertyStore store;
    store.SetBuffer(buffer);
    return store;
  }

  PropertyStore();

  PropertyStore(const PropertyStore &) = delete;
  PropertyStore(PropertyStore &&other) noexcept;
  PropertyStore &operator=(const PropertyStore &) = delete;
  PropertyStore &operator=(PropertyStore &&other) noexcept;

  ~PropertyStore();

  /// Returns the currently stored value for property `property`. If the
  /// property doesn't exist a Null value is returned. The time complexity of
  /// this function is O(n).
  /// @throw std::bad_alloc
  PropertyValue GetProperty(PropertyId property) const;

  /// Returns the currently stored value for property `property`. If the
  /// property doesn't exist a Null value is returned. The time complexity of
  /// this function is O(n).
  /// The property value is decoded and if it's stored somewhere else (e.g. vector index) it's decoded and returned.
  /// (ATM only vector index is handled this way)
  /// @throw std::bad_alloc
  template <typename T>
  PropertyValue GetProperty(PropertyId property, const IndexedPropertyDecoder<T> &decoder) const;

#ifdef MG_ENTERPRISE
  /// Tri-state lookup: nullopt when the key is absent, a Null value when the key holds an explicit null
  /// (see SetExplicitNull), otherwise the stored value. GetProperty cannot tell the first two apart.
  /// @throw std::bad_alloc
  std::optional<PropertyValue> FindProperty(PropertyId property) const;
#endif

  ExtendedPropertyType GetExtendedPropertyType(PropertyId property) const;

  /// Returns the size of the encoded property in bytes.
  /// Returns 0 if the property does not exist.
  /// The time complexity of this function is O(n).
  uint32_t PropertySize(PropertyId property) const;

  /// Checks whether the property `property` exists in the store. The time
  /// complexity of this function is O(n).
  bool HasProperty(PropertyId property) const;

  /// Checks whether all properties in the set `properties` exist in the store. The time
  /// complexity of this function is O(n^2).
  bool HasAllProperties(const std::set<PropertyId> &properties) const;

  /// Checks whether all property values in the vector `property_values` exist in the store. The time
  /// complexity of this function is O(n^2).
  bool HasAllPropertyValues(const std::vector<PropertyValue> &property_values) const;

  /// Extracts property values for all property ids in the set `properties`. The time
  /// complexity of this function is O(n).
  std::optional<std::vector<PropertyValue>> ExtractPropertyValues(const std::set<PropertyId> &properties) const;

  /// Extracts property values for all paths in `ordered_properties`, in that order. Any missing properties will be
  /// represented by Null. The time complexity of this function is O(n).
  /// Use `ApplyPermutation` or `position_lookup()` to get back to the order the paths were supplied in.
  std::vector<PropertyValue> ExtractPropertyValuesMissingAsNull(OrderedPropertyPaths const &ordered_properties) const;

  /// As above, but writes into the caller-provided `out` (one slot per ordered property, same single pass), so a
  /// fixed-size buffer can be filled without a heap allocation. `out.size()` must equal `ordered_properties.size()`.
  void ExtractPropertyValuesMissingAsNull(OrderedPropertyPaths const &ordered_properties,
                                          std::span<PropertyValue> out) const;

  /// Checks whether the property `property` is equal to the specified value
  /// `value`. This function doesn't perform any memory allocations while
  /// performing the equality check. The time complexity of this function is
  /// O(n).
  bool IsPropertyEqual(PropertyId property, const PropertyValue &value) const;

  /// Checks whether the properties `ordered_properties` are equal to `values`, without allocating,
  /// in O(n). `values` is in the order the paths were supplied in, so the value compared against
  /// `paths()[0]` is `values[position_lookup()[0]]`, and `result` corresponds to `paths()`.
  ///
  /// `result` is the caller's so that walking index entries allocates once per loop rather than
  /// once per entry. Its previous contents are discarded.
  void ArePropertiesEqual(OrderedPropertyPaths const &ordered_properties, std::span<PropertyValue const> values,
                          std::vector<bool> &result) const;

  /// Returns every property the store holds, in O(n).
  /// @throw std::bad_alloc
  std::map<PropertyId, PropertyValue> Properties() const;

  /// Returns all properties currently stored in the store, with values decoded
  /// (e.g. vector index IDs resolved). The time complexity of this function is O(n).
  /// @throw std::bad_alloc
  template <typename T>
  std::map<PropertyId, PropertyValue> Properties(const IndexedPropertyDecoder<T> &decoder) const;

  std::vector<PropertyId> PropertiesOfTypes(std::span<PropertyStoreType const> types) const;

  std::optional<PropertyValue> GetPropertyOfTypes(PropertyId property, std::span<PropertyStoreType const> types) const;

  /// Returns types of properties currently stored.
  /// @throw std::bad_alloc
  std::map<PropertyId, ExtendedPropertyType> ExtendedPropertyTypes() const;

  /// Returns property ids currently stored.
  /// @throw std::bad_alloc
  std::vector<PropertyId> ExtractPropertyIds() const;

  /// Set a property value and return `true` if insertion took place. `false` is
  /// returned if assignment took place. The time complexity of this function is
  /// O(n).
  /// @throw std::bad_alloc
  bool SetProperty(PropertyId property, const PropertyValue &value);

#ifdef MG_ENTERPRISE
  /// Stores `property` as an explicit null entry, replacing any existing value, so a branch-storage overlay can record
  /// "removed" distinctly from "absent". Returns `true` if the key was not present before.
  /// An explicit null is visible to FindProperty and HasProperty, reads as Null through GetProperty, is returned as
  /// a Null entry by Properties(), and is erased by a later SetProperty(property, Null). Whole-store accessors that
  /// decode every entry (ExtendedPropertyTypes, ExtractPropertyIds, PropertiesOfTypes, IsPropertyEqual on an overlay)
  /// see it as a Null entry; only versioning overlays hold one and they are read through FindProperty.
  /// @throw std::bad_alloc
  bool SetExplicitNull(PropertyId property);
#endif

  /// Init property values and return `true` if insertion took place. `false` is
  /// returned if there is any existing property in property store and insertion couldn't take place. The time
  /// complexity of this function is O(n).
  /// @throw std::bad_alloc
  bool InitProperties(const std::map<storage::PropertyId, storage::PropertyValue> &properties);

  /// Init property values and return `true` if insertion took place. `false` is
  /// returned if there is any existing property in property store and insertion couldn't take place. The time
  /// complexity of this function is O(n*log(n)):
  /// @throw std::bad_alloc
  bool InitProperties(std::vector<std::pair<storage::PropertyId, storage::PropertyValue>> properties);

  /// Update property values in property store with sent properties. Returns vector of changed
  /// properties. Each tuple inside vector consists of PropertyId of inserted property, together with old
  /// property (if existed or empty PropertyValue if didn't exist) and new property which was inserted.
  /// The time complexity of this function is O(n*log(n)):
  /// @throw std::bad_alloc
  std::vector<std::tuple<PropertyId, PropertyValue, PropertyValue>> UpdateProperties(
      std::map<storage::PropertyId, storage::PropertyValue> &properties);

  /// Same as above, but old values are decoded with `decoder` before the store is modified.
  template <typename T>
  std::vector<std::tuple<PropertyId, PropertyValue, PropertyValue>> UpdateProperties(
      std::map<storage::PropertyId, storage::PropertyValue> &properties, const IndexedPropertyDecoder<T> &decoder);

  /// Remove all properties and return `true` if any removal took place.
  /// `false` is returned if there were no properties to remove. The time
  /// complexity of this function is O(1).
  /// @throw std::bad_alloc
  bool ClearProperties();

  /// Return property buffer as a string
  std::string StringBuffer() const;

  /// Sets buffer
  void SetBuffer(std::string_view buffer);

  auto PropertiesMatchTypes(TypeConstraintsValidator const &constraint) const
      -> std::optional<PropertyStoreConstraintViolation>;

 private:
  template <bool kStoreNull>
  bool SetPropertyImpl(PropertyId property, const PropertyValue &value);

  template <typename TContainer>
  bool DoInitProperties(const TContainer &properties);

  template <typename TDecoder>
  std::vector<std::tuple<PropertyId, PropertyValue, PropertyValue>> DoUpdateProperties(
      std::map<PropertyId, PropertyValue> &properties, const TDecoder &decoder);

  template <typename Func>
  auto WithReader(Func &&func) const;

  std::array<uint8_t, sizeof(uint32_t) + sizeof(uint8_t *)> buffer_{};
};

}  // namespace memgraph::storage
