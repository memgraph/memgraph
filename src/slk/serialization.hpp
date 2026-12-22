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

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "slk/streams.hpp"
#include "utils/concepts.hpp"
#include "utils/endian.hpp"
#include "utils/enum.hpp"
#include "utils/exceptions.hpp"
#include "utils/small_vector.hpp"
#include "utils/typeinfo.hpp"

#include <boost/container/flat_map.hpp>

// The namespace name stands for SaveLoadKit. It should be not mistaken for the
// Mercedes car model line.
namespace memgraph::slk {

// Static assert for the assumption made in this library.
static_assert(std::is_same_v<std::uint8_t, char> || std::is_same_v<std::uint8_t, unsigned char>,
              "The slk library requires uint8_t to be implemented as char or "
              "unsigned char.");

/// Exception that will be thrown if an object can't be decoded from the byte
/// stream.
class SlkDecodeException : public utils::BasicException {
 public:
  using utils::BasicException::BasicException;
  SPECIALIZE_GET_EXCEPTION_NAME(SlkDecodeException)
};

// Forward declarations for all recursive `Save` and `Load` functions must be
// here because C++ doesn't know how to resolve the function call if it isn't in
// the global namespace.

template <typename T>
inline void Save(const std::vector<T> &obj, Builder *builder,
                 std::function<void(const T &, Builder *)> item_save_function);
template <typename T>
inline void Load(std::vector<T> *obj, Reader *reader, std::function<void(T *, Reader *)> item_load_function);

template <typename T>
void Save(const std::vector<T> &obj, Builder *builder);
template <typename T>
void Load(std::vector<T> *obj, Reader *reader);

template <typename T>
void Save(const std::unordered_set<T> &obj, Builder *builder);
template <typename T>
void Load(std::unordered_set<T> *obj, Reader *reader);

template <typename T, size_t N>
void Save(const std::array<T, N> &obj, Builder *builder);
template <typename T, size_t N>
void Load(std::array<T, N> *obj, Reader *reader);

template <typename T, typename Cmp>
void Save(const std::set<T, Cmp> &obj, Builder *builder);
template <typename T, typename Cmp>
void Load(std::set<T, Cmp> *obj, Reader *reader);

template <typename K, typename V, typename C, typename A>
void Save(const std::map<K, V, C, A> &obj, Builder *builder);
template <typename K, typename V, typename C, typename A>
void Load(std::map<K, V, C, A> *obj, Reader *reader);

template <typename K, typename V, typename C, typename A>
void Save(const boost::container::flat_map<K, V, C, A> &obj, Builder *builder);
template <typename K, typename V, typename C, typename A>
void Load(boost::container::flat_map<K, V, C, A> *obj, Reader *reader);

template <typename K, typename V>
void Save(const std::unordered_map<K, V> &obj, Builder *builder);
template <typename K, typename V>
void Load(std::unordered_map<K, V> *obj, Reader *reader);

template <typename T>
void Save(const std::unique_ptr<T> &obj, Builder *builder);
template <typename T>
void Load(std::unique_ptr<T> *obj, Reader *reader);
template <typename T>
void Load(std::unique_ptr<T> *obj, Reader *reader, const std::function<void(std::unique_ptr<T> *, Reader *)> &load);

template <typename T>
void Save(const std::optional<T> &obj, Builder *builder);
template <typename T>
void Load(std::optional<T> *obj, Reader *reader);

template <typename T>
void Save(const std::shared_ptr<T> &obj, Builder *builder, std::vector<T *> *saved);
template <typename T>
void Save(const std::shared_ptr<T> &obj, Builder *builder, std::vector<T *> *saved,
          const std::function<void(const T &, Builder *builder)> &save);
template <typename T>
void Load(std::shared_ptr<T> *obj, Reader *reader, std::vector<std::shared_ptr<T>> *loaded);
template <typename T>
void Load(std::shared_ptr<T> *obj, Reader *reader, std::vector<std::shared_ptr<T>> *loaded,
          const std::function<void(std::unique_ptr<T> *, Reader *reader)> &load);

// Implementation of serialization for primitive types.

#define MAKE_PRIMITIVE_SAVE(primitive_type)                                                 \
  inline void Save(primitive_type obj, Builder *builder) {                                  \
    primitive_type obj_encoded = utils::HostToLittleEndian(obj);                            \
    builder->Save(reinterpret_cast<const uint8_t *>(&obj_encoded), sizeof(primitive_type)); \
  }

MAKE_PRIMITIVE_SAVE(bool)
MAKE_PRIMITIVE_SAVE(char)
MAKE_PRIMITIVE_SAVE(int8_t)
MAKE_PRIMITIVE_SAVE(uint8_t)
MAKE_PRIMITIVE_SAVE(int16_t)
MAKE_PRIMITIVE_SAVE(uint16_t)
MAKE_PRIMITIVE_SAVE(int32_t)
MAKE_PRIMITIVE_SAVE(uint32_t)
MAKE_PRIMITIVE_SAVE(int64_t)
MAKE_PRIMITIVE_SAVE(uint64_t)

#undef MAKE_PRIMITIVE_SAVE

#define MAKE_PRIMITIVE_LOAD(primitive_type)                                          \
  inline void Load(primitive_type *obj, Reader *reader) {                            \
    primitive_type obj_encoded;                                                      \
    reader->Load(reinterpret_cast<uint8_t *>(&obj_encoded), sizeof(primitive_type)); \
    *obj = utils::LittleEndianToHost(obj_encoded);                                   \
  }

MAKE_PRIMITIVE_LOAD(bool)
MAKE_PRIMITIVE_LOAD(char)
MAKE_PRIMITIVE_LOAD(int8_t)
MAKE_PRIMITIVE_LOAD(uint8_t)
MAKE_PRIMITIVE_LOAD(int16_t)
MAKE_PRIMITIVE_LOAD(uint16_t)
MAKE_PRIMITIVE_LOAD(int32_t)
MAKE_PRIMITIVE_LOAD(uint32_t)
MAKE_PRIMITIVE_LOAD(int64_t)
MAKE_PRIMITIVE_LOAD(uint64_t)

#undef MAKE_PRIMITIVE_LOAD

inline void Save(float obj, Builder *builder) { slk::Save(std::bit_cast<uint32_t>(obj), builder); }

inline void Save(double obj, Builder *builder) { slk::Save(std::bit_cast<uint64_t>(obj), builder); }

inline void Load(float *obj, Reader *reader) {
  uint32_t obj_encoded;
  slk::Load(&obj_encoded, reader);
  *obj = std::bit_cast<float>(obj_encoded);
}

inline void Load(double *obj, Reader *reader) {
  uint64_t obj_encoded;
  slk::Load(&obj_encoded, reader);
  *obj = std::bit_cast<double>(obj_encoded);
}

// Implementation of serialization of complex types.

/// Rejects a length read off the stream that the rest of the stream could not possibly
/// satisfy. Every element costs at least one byte however it is encoded, so the bytes
/// left are an upper bound on the elements left, whatever the element type.
///
/// This has to run before the container is sized. A container sized first and validated
/// afterwards lets the peer that sent the length choose how much memory the server
/// commits, which a few bytes on the wire should never be able to do.
inline void CheckLengthFitsStream(uint64_t const length, Reader *reader) {
  auto const remaining = reader->RemainingBytes();
  if (length > remaining) {
    throw SlkReaderException("Length {} in the SLK stream exceeds the {} bytes remaining in it!", length, remaining);
  }
}

/// How many elements to reserve for a declared count of `length`.
///
/// `CheckLengthFitsStream` bounds the count by the bytes left, which is exact only when
/// an element is a byte. For anything wider, reserving the full count would still commit
/// `length * sizeof(T)` on a count the stream cannot back, so the reservation is capped
/// at the element count those bytes could actually encode. The memory committed up front
/// then stays proportional to the data received, and a well-formed message reserves its
/// true length and allocates once.
///
/// The divisor has to bound the encoded size rather than the in-memory size, or a
/// legitimate reservation shrinks: a primitive costs its own width, while a string or a
/// container writes an eight-byte length before any content, so even an empty one costs
/// that much. The smaller of the two is a lower bound for either.
template <typename T>
inline uint64_t ReserveCountFor(uint64_t const length, Reader *reader) {
  constexpr auto kMinEncodedSize = std::min(sizeof(T), sizeof(uint64_t));
  return std::min<uint64_t>(length, reader->RemainingBytes() / kMinEncodedSize);
}

inline void Save(const std::string &obj, Builder *builder) {
  uint64_t size = obj.size();
  Save(size, builder);
  builder->Save(reinterpret_cast<const uint8_t *>(obj.data()), size);
}

inline void Save(const char *obj, Builder *builder) {
  uint64_t size = strlen(obj);
  Save(size, builder);
  builder->Save(reinterpret_cast<const uint8_t *>(obj), size);
}

inline void Save(const std::string_view obj, Builder *builder) {
  uint64_t size = obj.size();
  Save(size, builder);
  builder->Save(reinterpret_cast<const uint8_t *>(obj.data()), size);
}

inline void Load(std::string *obj, Reader *reader) {
  uint64_t size = 0;
  Load(&size, reader);
  CheckLengthFitsStream(size, reader);
  *obj = std::string(size, '\0');
  reader->Load(reinterpret_cast<uint8_t *>(obj->data()), size);
}

template <typename T>
inline void Save(const std::vector<T> &obj, Builder *builder) {
  uint64_t size = obj.size();
  Save(size, builder);
  for (const auto &item : obj) {
    Save(item, builder);
  }
}

template <typename T>
inline void Load(std::vector<T> *obj, Reader *reader) {
  uint64_t size = 0;
  Load(&size, reader);
  CheckLengthFitsStream(size, reader);
  obj->clear();
  // Sized in steps, each bounded by the bytes still unread, so the memory committed
  // ahead of the data stays proportional to what has arrived. A well-formed message
  // takes one step, which is why the elements are still loaded in place.
  for (uint64_t done = 0; done < size;) {
    auto const more = ReserveCountFor<T>(size - done, reader);
    if (more == 0) {
      throw SlkReaderException("The SLK stream ends before the {} elements it declares!", size);
    }
    // Reserved before resizing, because resizing past the capacity grows it by a factor
    // and would commit more than the bytes so far justify.
    obj->reserve(done + more);
    obj->resize(done + more);
    for (; done < obj->size(); ++done) {
      Load(&(*obj)[done], reader);
    }
  }
}

template <typename T>
inline void Save(const utils::small_vector<T> &obj, Builder *builder) {
  uint64_t size = obj.size();
  Save(size, builder);
  for (const auto &item : obj) {
    Save(item, builder);
  }
}

template <typename T>
inline void Load(utils::small_vector<T> *obj, Reader *reader) {
  uint64_t size = 0;
  Load(&size, reader);
  CheckLengthFitsStream(size, reader);
  obj->clear();
  for (uint64_t done = 0; done < size;) {
    auto const more = ReserveCountFor<T>(size - done, reader);
    if (more == 0) {
      throw SlkReaderException("The SLK stream ends before the {} elements it declares!", size);
    }
    // Reserved before resizing, because resizing past the capacity grows it by a factor
    // and would commit more than the bytes so far justify.
    obj->reserve(done + more);
    obj->resize(done + more);
    for (; done < obj->size(); ++done) {
      Load(&(*obj)[done], reader);
    }
  }
}

template <typename T>
inline void Save(const std::unordered_set<T> &obj, Builder *builder) {
  uint64_t size = obj.size();
  Save(size, builder);
  for (const auto &item : obj) {
    Save(item, builder);
  }
}

template <typename T>
inline void Load(std::unordered_set<T> *obj, Reader *reader) {
  uint64_t size = 0;
  Load(&size, reader);
  CheckLengthFitsStream(size, reader);
  obj->reserve(ReserveCountFor<T>(size, reader));
  for (uint64_t i = 0; i < size; ++i) {
    T item;
    Load(&item, reader);
    obj->insert(std::move(item));
  }
}

template <typename T, size_t N>
inline void Save(const std::array<T, N> &obj, Builder *builder) {
  uint64_t size = obj.size();
  Save(size, builder);
  for (const auto &item : obj) {
    Save(item, builder);
  }
}

template <typename T, size_t N>
inline void Load(std::array<T, N> *obj, Reader *reader) {
  uint64_t size = 0;
  Load(&size, reader);
  // The destination has room for exactly N, so the count has to be N. Looping to the
  // count the stream asked for would write past the end of the array.
  if (size != N) {
    throw SlkReaderException("Element count {} in the SLK stream does not match the array size {}!", size, N);
  }
  for (uint64_t i = 0; i < size; ++i) {
    Load(&(*obj)[i], reader);
  }
}

template <typename T, typename Cmp>
inline void Save(const std::set<T, Cmp> &obj, Builder *builder) {
  uint64_t size = obj.size();
  Save(size, builder);
  for (const auto &item : obj) {
    Save(item, builder);
  }
}

template <typename T, typename Cmp>
inline void Load(std::set<T, Cmp> *obj, Reader *reader) {
  uint64_t size = 0;
  Load(&size, reader);
  for (uint64_t i = 0; i < size; ++i) {
    T item;
    Load(&item, reader);
    obj->emplace(std::move(item));
  }
}

#define MAKE_MAP_SAVE(map_type)                                         \
  template <typename K, typename V, typename C, typename A>             \
  inline void Save(const map_type<K, V, C, A> &obj, Builder *builder) { \
    uint64_t size = obj.size();                                         \
    Save(size, builder);                                                \
    for (const auto &item : obj) {                                      \
      Save(item.first, builder);                                        \
      Save(item.second, builder);                                       \
    }                                                                   \
  }

MAKE_MAP_SAVE(std::map)
MAKE_MAP_SAVE(boost::container::flat_map)

#undef MAKE_MAP_SAVE

#define MAKE_UMAP_SAVE(map_type)                                  \
  template <typename K, typename V>                               \
  inline void Save(const map_type<K, V> &obj, Builder *builder) { \
    uint64_t size = obj.size();                                   \
    Save(size, builder);                                          \
    for (const auto &item : obj) {                                \
      Save(item.first, builder);                                  \
      Save(item.second, builder);                                 \
    }                                                             \
  }

MAKE_UMAP_SAVE(std::unordered_map)

#undef MAKE_UMAP_SAVE

#define MAKE_MAP_LOAD(map_type)                                 \
  template <typename K, typename V, typename C, typename A>     \
  inline void Load(map_type<K, V, C, A> *obj, Reader *reader) { \
    uint64_t size = 0;                                          \
    Load(&size, reader);                                        \
    for (uint64_t i = 0; i < size; ++i) {                       \
      K key;                                                    \
      V value;                                                  \
      Load(&key, reader);                                       \
      Load(&value, reader);                                     \
      obj->emplace(std::move(key), std::move(value));           \
    }                                                           \
  }

MAKE_MAP_LOAD(std::map)

#undef MAKE_MAP_LOAD

template <typename K, typename V, typename C, typename A>
inline void Load(boost::container::flat_map<K, V, C, A> *obj, Reader *reader) {
  uint64_t size = 0;
  Load(&size, reader);
  CheckLengthFitsStream(size, reader);
  obj->reserve(ReserveCountFor<std::pair<K, V>>(size, reader));  // optimisation for flat_map
  for (uint64_t i = 0; i < size; ++i) {
    K key;
    V value;
    Load(&key, reader);
    Load(&value, reader);
    obj->emplace(std::move(key), std::move(value));
  }
}

#define MAKE_UMAP_LOAD(map_type)                          \
  template <typename K, typename V>                       \
  inline void Load(map_type<K, V> *obj, Reader *reader) { \
    uint64_t size = 0;                                    \
    Load(&size, reader);                                  \
    for (uint64_t i = 0; i < size; ++i) {                 \
      K key;                                              \
      V value;                                            \
      Load(&key, reader);                                 \
      Load(&value, reader);                               \
      obj->emplace(std::move(key), std::move(value));     \
    }                                                     \
  }

MAKE_UMAP_LOAD(std::unordered_map)

#undef MAKE_UMAP_LOAD

template <typename T>
inline void Save(const std::unique_ptr<T> &obj, Builder *builder) {
  if (obj.get() == nullptr) {
    bool exists = false;
    Save(exists, builder);
  } else {
    bool exists = true;
    Save(exists, builder);
    Save(*obj.get(), builder);
  }
}

template <typename T>
inline void Load(std::unique_ptr<T> *obj, Reader *reader) {
  // Prevent any loading which may potentially break class hierarchies.
  // Unfortunately, C++14 doesn't have (or I'm not aware of it) a trait for
  // checking whether some type has any derived or base classes.
  static_assert(!std::is_polymorphic_v<T>,
                "Only non polymorphic types can be loaded generically from a "
                "pointer. Pass a custom load function as the 3rd argument.");
  bool exists = false;
  Load(&exists, reader);
  if (exists) {
    T item;
    Load(&item, reader);
    *obj = std::make_unique<T>(std::move(item));
  } else {
    *obj = nullptr;
  }
}

template <typename T>
inline void Load(std::unique_ptr<T> *obj, Reader *reader,
                 const std::function<void(std::unique_ptr<T> *, Reader *)> &load) {
  bool exists = false;
  Load(&exists, reader);
  if (exists) {
    load(obj, reader);
  } else {
    *obj = nullptr;
  }
}

template <typename T>
inline void Save(const std::optional<T> &obj, Builder *builder) {
  if (obj == std::nullopt) {
    bool exists = false;
    Save(exists, builder);
  } else {
    bool exists = true;
    Save(exists, builder);
    Save(*obj, builder);
  }
}

inline void Save(const utils::TypeId &obj, Builder *builder) { Save(std::to_underlying(obj), builder); }

template <typename T>
inline void Load(std::optional<T> *obj, Reader *reader) {
  bool exists = false;
  Load(&exists, reader);
  if (exists) {
    T item;
    Load(&item, reader);
    obj->emplace(std::move(item));
  } else {
    *obj = std::nullopt;
  }
}

template <typename A, typename B>
inline void Save(const std::pair<A, B> &obj, Builder *builder) {
  Save(obj.first, builder);
  Save(obj.second, builder);
}

template <typename A, typename B>
inline void Load(std::pair<A, B> *obj, Reader *reader) {
  A first;
  B second;
  Load(&first, reader);
  Load(&second, reader);
  *obj = std::pair<A, B>(std::move(first), std::move(second));
}

// Implementation of three argument serialization for complex types.

template <typename T>
inline void Save(const std::shared_ptr<T> &obj, Builder *builder, std::vector<T *> *saved) {
  Save<T>(obj, builder, saved, [](const auto &elem, auto *builder) { Save(elem, builder); });
}

template <typename T>
inline void Save(const std::shared_ptr<T> &obj, Builder *builder, std::vector<T *> *saved,
                 const std::function<void(const T &, Builder *builder)> &save) {
  if (obj.get() == nullptr) {
    bool exists = false;
    Save(exists, builder);
  } else {
    bool exists = true;
    Save(exists, builder);
    auto pos = std::find(saved->begin(), saved->end(), obj.get());
    if (pos != saved->end()) {
      bool in_place = false;
      Save(in_place, builder);
      uint64_t index = pos - saved->begin();
      Save(index, builder);
    } else {
      bool in_place = true;
      Save(in_place, builder);
      save(*obj, builder);
      saved->push_back(obj.get());
    }
  }
}

template <typename T>
inline void Load(std::shared_ptr<T> *obj, Reader *reader, std::vector<std::shared_ptr<T>> *loaded) {
  // Prevent any loading which may potentially break class hierarchies.
  // Unfortunately, C++14 doesn't have (or I'm not aware of it) a trait for
  // checking whether some type has any derived or base classes.
  static_assert(!std::is_polymorphic_v<T>,
                "Only non polymorphic types can be loaded generically from a "
                "pointer. Pass a custom load function as the 4th argument.");
  bool exists = false;
  Load(&exists, reader);
  if (exists) {
    bool in_place = false;
    Load(&in_place, reader);
    if (in_place) {
      T item;
      Load(&item, reader);
      *obj = std::make_shared<T>(std::move(item));
      loaded->push_back(*obj);
    } else {
      uint64_t index = 0;
      Load(&index, reader);
      if (index < loaded->size()) {
        *obj = (*loaded)[index];
      } else {
        throw SlkDecodeException("Couldn't load shared pointer!");
      }
    }
  } else {
    *obj = nullptr;
  }
}

template <typename T>
inline void Load(std::shared_ptr<T> *obj, Reader *reader, std::vector<std::shared_ptr<T>> *loaded,
                 const std::function<void(std::unique_ptr<T> *, Reader *reader)> &load) {
  bool exists = false;
  Load(&exists, reader);
  if (exists) {
    bool in_place = false;
    Load(&in_place, reader);
    if (in_place) {
      std::unique_ptr<T> item;
      load(&item, reader);
      *obj = std::move(item);
      loaded->push_back(*obj);
    } else {
      uint64_t index = 0;
      Load(&index, reader);
      if (index < loaded->size()) {
        *obj = (*loaded)[index];
      } else {
        throw SlkDecodeException("Couldn't load shared pointer!");
      }
    }
  } else {
    *obj = nullptr;
  }
}

template <typename T>
inline void Save(const std::vector<T> &obj, Builder *builder,
                 std::function<void(const T &, Builder *)> item_save_function) {
  uint64_t size = obj.size();
  Save(size, builder);
  for (const auto &item : obj) {
    item_save_function(item, builder);
  }
}

template <typename T>
inline void Load(std::vector<T> *obj, Reader *reader, std::function<void(T *, Reader *)> item_load_function) {
  uint64_t size = 0;
  Load(&size, reader);
  obj->resize(size);
  for (uint64_t i = 0; i < size; ++i) {
    item_load_function(&(*obj)[i], reader);
  }
}

template <typename T>
inline void Save(const std::optional<T> &obj, Builder *builder,
                 std::function<void(const T &, Builder *)> item_save_function) {
  if (obj == std::nullopt) {
    bool exists = false;
    Save(exists, builder);
  } else {
    bool exists = true;
    Save(exists, builder);
    item_save_function(*obj, builder);
  }
}

template <typename T>
inline void Load(std::optional<T> *obj, Reader *reader, std::function<void(T *, Reader *)> item_load_function) {
  bool exists = false;
  Load(&exists, reader);
  if (exists) {
    T item;
    item_load_function(&item, reader);
    obj->emplace(std::move(item));
  } else {
    *obj = std::nullopt;
  }
}

inline void Load(utils::TypeId *obj, Reader *reader) {
  using enum_type = std::underlying_type_t<utils::TypeId>;
  enum_type obj_encoded;
  slk::Load(&obj_encoded, reader);
  *obj = utils::TypeId(std::bit_cast<enum_type>(obj_encoded));
}

template <utils::Enum T>
void Save(const T &enum_value, slk::Builder *builder) {
  slk::Save(std::to_underlying(enum_value), builder);
}

template <utils::Enum T>
void Load(T *enum_value, slk::Reader *reader) {
  using UnderlyingType = std::underlying_type_t<T>;
  UnderlyingType value;
  slk::Load(&value, reader);
  *enum_value = static_cast<T>(value);
}

// More-constrained overload: selected for enums that declare an ::N sentinel.
// Validates the wire value via NumToEnum (which rejects values >= T::N) and
// throws SlkReaderException on out-of-range input rather than silently producing
// an invalid enum value.
template <utils::Enum T>
  requires requires { T::N; }
void Load(T *enum_value, slk::Reader *reader) {
  std::underlying_type_t<T> value;
  slk::Load(&value, reader);
  if (!utils::NumToEnum(value, *enum_value)) {
    throw SlkReaderException("Unexpected enum value!");
  }
}

template <typename... Args>
inline void Save(std::variant<Args...> const &data, Builder *builder) {
  slk::Save(data.index(), builder);
  std::visit([builder](auto const &obj_type) { slk::Save(obj_type, builder); }, data);
}

template <typename... Args>
inline void Load(std::variant<Args...> *data, Reader *reader) {
  std::size_t index;
  slk::Load(&index, reader);

  // Helper to load the type at the given index
  [&]<std::size_t... Is>(std::index_sequence<Is...>) {
    (void)((Is == index ? (
                              [&] {
                                std::variant_alternative_t<Is, std::variant<Args...>> value;
                                slk::Load(&value, reader);
                                *data = std::move(value);
                              }(),
                              true)
                        : false) ||
           ...);
  }(std::index_sequence_for<Args...>{});
}

}  // namespace memgraph::slk
