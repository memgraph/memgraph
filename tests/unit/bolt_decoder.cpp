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

#include <bit>

#include "bolt_common.hpp"
#include "bolt_testdata.hpp"
#include "communication/bolt/v1/constants.hpp"
#include "communication/bolt/v1/decoder/chunked_decoder_buffer.hpp"
#include "communication/bolt/v1/decoder/decoder.hpp"
#include "communication/buffer.hpp"
#include "timezone_handler.hpp"

using memgraph::communication::bolt::Value;

namespace {

inline constexpr const int SIZE = 131'072;
uint8_t data[SIZE];

}  // namespace

/**
 * TestDecoderBuffer
 * This class provides a dummy Buffer used for testing the Decoder.
 * It's Read function is the necessary public interface for the Decoder.
 * It's Write and Clear methods are used for testing. Through the Write
 * method you can store data in the buffer, and throgh the Clear method
 * you can clear the buffer. The decoder uses the Read function to get
 * data from the buffer.
 */
class TestDecoderBuffer {
 public:
  bool Read(uint8_t *data, size_t len) {
    if (len > buffer_.size()) return false;
    memcpy(data, buffer_.data(), len);
    buffer_.erase(buffer_.begin(), buffer_.begin() + len);
    return true;
  }

  void Write(const uint8_t *data, size_t len) {
    for (size_t i = 0; i < len; ++i) buffer_.push_back(data[i]);
  }

  void Clear() { buffer_.clear(); }

  size_t Size() const { return buffer_.size(); }

 private:
  std::vector<uint8_t> buffer_;
};

using DecoderT = memgraph::communication::bolt::Decoder<TestDecoderBuffer>;

struct BoltDecoder : ::testing::Test {
  // In newer gtest library (1.8.1+) this is changed to SetUpTestSuite
  static void SetUpTestCase() { InitializeData(data, SIZE); }
};

TEST_F(BoltDecoder, NullAndBool) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);
  Value dv;

  // test null
  buffer.Write((const uint8_t *)"\xC0", 1);
  ASSERT_EQ(decoder.ReadValue(&dv), true);
  ASSERT_EQ(dv.type(), Value::Type::Null);

  // test true
  buffer.Write((const uint8_t *)"\xC3", 1);
  ASSERT_EQ(decoder.ReadValue(&dv), true);
  ASSERT_EQ(dv.type(), Value::Type::Bool);
  ASSERT_EQ(dv.ValueBool(), true);

  // test false
  buffer.Write((const uint8_t *)"\xC2", 1);
  ASSERT_EQ(decoder.ReadValue(&dv), true);
  ASSERT_EQ(dv.type(), Value::Type::Bool);
  ASSERT_EQ(dv.ValueBool(), false);
}

TEST_F(BoltDecoder, Int) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);

  Value dv;

  // test invalid marker
  buffer.Clear();
  buffer.Write((uint8_t *)"\xCD", 1);  // 0xCD is reserved in the protocol
  ASSERT_EQ(decoder.ReadValue(&dv), false);

  for (int i = 0; i < 28; ++i) {
    // test missing data
    buffer.Clear();
    buffer.Write(int_encoded[i], int_encoded_len[i] - 1);
    ASSERT_EQ(decoder.ReadValue(&dv), false);

    // test all ok
    buffer.Clear();
    buffer.Write(int_encoded[i], int_encoded_len[i]);
    ASSERT_EQ(decoder.ReadValue(&dv), true);
    ASSERT_EQ(dv.type(), Value::Type::Int);
    ASSERT_EQ(dv.ValueInt(), int_decoded[i]);
  }
}

TEST_F(BoltDecoder, Double) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);

  Value dv;

  for (int i = 0; i < 4; ++i) {
    // test missing data
    buffer.Clear();
    buffer.Write(double_encoded[i], 8);
    ASSERT_EQ(decoder.ReadValue(&dv), false);

    // test all ok
    buffer.Clear();
    buffer.Write(double_encoded[i], 9);
    ASSERT_EQ(decoder.ReadValue(&dv), true);
    ASSERT_EQ(dv.type(), Value::Type::Double);
    ASSERT_EQ(dv.ValueDouble(), double_decoded[i]);
  }
}

TEST_F(BoltDecoder, String) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);

  Value dv;

  uint8_t headers[][6] = {"\x8F", "\xD0\x0F", "\xD1\x00\x0F", "\xD2\x00\x00\x00\x0F"};
  int headers_len[] = {1, 2, 3, 5};

  for (int i = 0; i < 4; ++i) {
    // test missing data in header
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i] - 1);
    ASSERT_EQ(decoder.ReadValue(&dv), false);

    // test missing elements
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i]);
    buffer.Write(data, 14);
    ASSERT_EQ(decoder.ReadValue(&dv), false);

    // test all ok
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i]);
    buffer.Write(data, 15);
    ASSERT_EQ(decoder.ReadValue(&dv), true);
    ASSERT_EQ(dv.type(), Value::Type::String);
    std::string &str = dv.ValueString();
    for (int j = 0; j < 15; ++j) EXPECT_EQ((uint8_t)str[j], data[j]);
  }
}

TEST_F(BoltDecoder, StringLarge) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);
  Value dv;

  uint8_t header[6] = "\xD2\x00\x01\x86\xA0";

  // test missing data
  buffer.Clear();
  buffer.Write(header, 5);
  buffer.Write(data, 10);
  ASSERT_EQ(decoder.ReadValue(&dv), false);

  // test all ok
  buffer.Clear();
  buffer.Write(header, 5);
  buffer.Write(data, 100'000);
  ASSERT_EQ(decoder.ReadValue(&dv), true);
  ASSERT_EQ(dv.type(), Value::Type::String);
  std::string &str = dv.ValueString();
  for (int j = 0; j < 100'000; ++j) EXPECT_EQ((uint8_t)str[j], data[j]);
}

TEST_F(BoltDecoder, List) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);

  Value dv;

  uint8_t headers[][6] = {"\x9F", "\xD4\x0F", "\xD5\x00\x0F", "\xD6\x00\x00\x00\x0F"};
  int headers_len[] = {1, 2, 3, 5};

  for (int i = 0; i < 4; ++i) {
    // test missing data in header
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i] - 1);
    ASSERT_EQ(decoder.ReadValue(&dv), false);

    // test missing elements
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i]);
    for (uint8_t j = 0; j < 14; ++j) buffer.Write(&j, 1);
    ASSERT_EQ(decoder.ReadValue(&dv), false);

    // test all ok
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i]);
    for (uint8_t j = 0; j < 15; ++j) buffer.Write(&j, 1);
    ASSERT_EQ(decoder.ReadValue(&dv), true);
    ASSERT_EQ(dv.type(), Value::Type::List);
    std::vector<Value> &val = dv.ValueList();
    ASSERT_EQ(val.size(), 15);
    for (int j = 0; j < 15; ++j) EXPECT_EQ(val[j].ValueInt(), j);
  }
}

TEST_F(BoltDecoder, ListLengthExceedingBufferIsRejectedBeforeAllocating) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);
  Value dv;

  // A List32 marker and a count of 2^32-1, in five bytes, with nothing after it. The
  // whole message is already in the buffer by the time it is decoded, so a count that
  // large can never be satisfied and must be refused before the list is sized. Sizing
  // first lets five bytes on the wire ask for hundreds of gigabytes, since every element
  // is a Value.
  buffer.Write((const uint8_t *)"\xD6\xFF\xFF\xFF\xFF", 5);
  ASSERT_EQ(decoder.ReadValue(&dv), false);
}

TEST_F(BoltDecoder, StringLengthExceedingBufferIsRejectedBeforeAllocating) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);
  Value dv;

  // A String32 marker and a length of 2^32-1, in five bytes, with nothing after it.
  // Sizing first takes the length at its word and allocates up to 4 GiB in one call.
  buffer.Write((const uint8_t *)"\xD2\xFF\xFF\xFF\xFF", 5);
  ASSERT_EQ(decoder.ReadValue(&dv), false);
}

TEST_F(BoltDecoder, ListWithEnoughBytesButTooFewElementsIsRejected) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);
  Value dv;

  // An element can be wider than a byte, so a count the byte check admits can still run
  // the buffer dry mid-element. Fourteen one-byte elements then an Int16 missing its
  // second payload byte: sixteen bytes present against a declared fifteen, so the count
  // passes the byte check and the read loop is what has to refuse it.
  buffer.Write((const uint8_t *)"\xD4\x0F", 2);
  for (uint8_t i = 0; i < 14; ++i) buffer.Write(&i, 1);
  buffer.Write((const uint8_t *)"\xC9\x01", 2);

  ASSERT_EQ(decoder.ReadValue(&dv), false);
}

TEST_F(BoltDecoder, MultiChunkListArrivingOverManyBufferLoadsIsNotRefused) {
  // The size bound compares the declared element count against the bytes the buffer
  // holds, so it is only sound if the whole message is buffered before decoding starts.
  // A client sending a list too large for one chunk is the case that tells the two
  // apart: were the bound to see a single chunk, this legitimate list would be refused.
  // Driven through the real ChunkedDecoderBuffer rather than the stub used above.
  using memgraph::communication::bolt::kChunkMaxDataSize;
  constexpr uint32_t kElements = 100'000;

  std::vector<uint8_t> message;
  message.push_back(0xD6);  // List32
  for (int shift = 24; shift >= 0; shift -= 8) {
    message.push_back(static_cast<uint8_t>((kElements >> shift) & 0xFF));
  }
  for (uint32_t i = 0; i < kElements; ++i) {
    message.push_back(static_cast<uint8_t>(i % 0x7F));  // one-byte tiny int
  }

  // Framed the way a client frames it: chunks no larger than kChunkMaxDataSize, then
  // the zero-length end marker. A size well under the maximum keeps several chunks in
  // flight without filling the raw buffer exactly.
  constexpr size_t kChunkSize = 20'000;
  static_assert(kChunkSize <= kChunkMaxDataSize);
  std::vector<uint8_t> framed;
  for (size_t offset = 0; offset < message.size();) {
    auto const take = std::min<size_t>(kChunkSize, message.size() - offset);
    framed.push_back(static_cast<uint8_t>((take >> 8) & 0xFF));
    framed.push_back(static_cast<uint8_t>(take & 0xFF));
    framed.insert(framed.end(), message.begin() + offset, message.begin() + offset + take);
    offset += take;
  }
  framed.push_back(0);
  framed.push_back(0);

  // The session sizes the raw buffer to hold one chunk and refills it from the socket,
  // so the message arrives over many loads of it. Deliver it in socket-sized pieces,
  // draining chunks between them, to decode it the way the session does. What the size
  // bound reads is the decoder buffer's accumulator, which keeps every chunk taken so
  // far, rather than whatever the raw buffer happens to hold at the time.
  memgraph::communication::Buffer raw;
  raw.write_end()->Resize(memgraph::communication::bolt::kChunkWholeSize);

  memgraph::communication::bolt::ChunkedDecoderBuffer<memgraph::communication::Buffer::ReadEnd> decoder_buffer(
      *raw.read_end());
  memgraph::communication::bolt::Decoder<decltype(decoder_buffer)> decoder(decoder_buffer);

  constexpr size_t kSocketRead = 4096;
  auto chunk_state = memgraph::communication::bolt::ChunkState::Partial;
  size_t delivered = 0;
  int loads = 0;
  int whole_chunks = 0;
  while (chunk_state != memgraph::communication::bolt::ChunkState::Done && delivered < framed.size()) {
    auto const stream_buffer = raw.write_end()->GetBuffer();
    auto const take = std::min({kSocketRead, stream_buffer.len, framed.size() - delivered});
    ASSERT_GT(take, 0U) << "raw buffer full and nothing consumed, so no progress is possible";
    memcpy(stream_buffer.data, framed.data() + delivered, take);
    raw.write_end()->Written(take);
    delivered += take;
    ++loads;

    for (chunk_state = decoder_buffer.GetChunk(); chunk_state == memgraph::communication::bolt::ChunkState::Whole;
         chunk_state = decoder_buffer.GetChunk()) {
      ++whole_chunks;
    }
  }
  ASSERT_EQ(chunk_state, memgraph::communication::bolt::ChunkState::Done);
  ASSERT_GT(whole_chunks, 1) << "one chunk only, so this tests nothing";
  ASSERT_GT(loads, 2) << "arrived in one load, so the split is untested";

  Value dv;
  ASSERT_EQ(decoder.ReadValue(&dv), true);
  ASSERT_EQ(dv.type(), Value::Type::List);
  ASSERT_EQ(dv.ValueList().size(), kElements);
}

TEST_F(BoltDecoder, Map) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);

  Value dv;

  uint8_t headers[][6] = {"\xAF", "\xD8\x0F", "\xD9\x00\x0F", "\xDA\x00\x00\x00\x0F"};
  int headers_len[] = {1, 2, 3, 5};

  uint8_t index[] = "\x81\x61";
  uint8_t wrong_index = 1;

  for (int i = 0; i < 4; ++i) {
    // test missing data in header
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i] - 1);
    ASSERT_EQ(decoder.ReadValue(&dv), false);

    // test wrong index type
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i]);
    buffer.Write(&wrong_index, 1);
    buffer.Write(&wrong_index, 1);
    ASSERT_EQ(decoder.ReadValue(&dv), false);

    // test missing element data
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i]);
    buffer.Write(index, 2);
    ASSERT_EQ(decoder.ReadValue(&dv), false);

    // test missing elements
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i]);
    for (uint8_t j = 0; j < 14; ++j) {
      buffer.Write(index, 2);
      buffer.Write(&j, 1);
    }
    ASSERT_EQ(decoder.ReadValue(&dv), false);

    // test elements with same index
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i]);
    for (uint8_t j = 0; j < 15; ++j) {
      buffer.Write(index, 2);
      buffer.Write(&j, 1);
    }
    ASSERT_EQ(decoder.ReadValue(&dv), false);

    // test all ok
    buffer.Clear();
    buffer.Write(headers[i], headers_len[i]);
    for (uint8_t j = 0; j < 15; ++j) {
      uint8_t tmp = 'a' + j;
      buffer.Write(index, 1);
      buffer.Write(&tmp, 1);
      buffer.Write(&j, 1);
    }
    ASSERT_EQ(decoder.ReadValue(&dv), true);
    ASSERT_EQ(dv.type(), Value::Type::Map);
    auto &val = dv.ValueMap();
    ASSERT_EQ(val.size(), 15);
    for (int j = 0; j < 15; ++j) {
      char tmp_chr = 'a' + j;
      Value tmp_dv = val[std::string(1, tmp_chr)];
      EXPECT_EQ(tmp_dv.type(), Value::Type::Int);
      EXPECT_EQ(tmp_dv.ValueInt(), j);
    }
  }
}

TEST_F(BoltDecoder, Vertex) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);

  Value dv;

  uint8_t header[] = "\xB3\x4E";
  uint8_t wrong_header[] = "\x00\x00";
  uint8_t test_int[] = "\x01";
  uint8_t test_str[] = "\x81\x61";
  uint8_t test_list[] = "\x91";
  uint8_t test_map[] = "\xA1";

  // test missing signature
  buffer.Clear();
  buffer.Write(wrong_header, 1);
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Vertex), false);

  // test wrong marker
  buffer.Clear();
  buffer.Write(wrong_header, 2);
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Vertex), false);

  // test wrong signature
  buffer.Clear();
  buffer.Write(header, 1);
  buffer.Write(wrong_header, 1);
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Vertex), false);

  // test ID wrong type
  buffer.Clear();
  buffer.Write(header, 2);
  buffer.Write(test_str, 2);
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Vertex), false);

  // test labels wrong outer type
  buffer.Clear();
  buffer.Write(header, 2);
  buffer.Write(test_int, 1);
  buffer.Write(test_int, 1);
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Vertex), false);

  // test labels wrong inner type
  buffer.Clear();
  buffer.Write(header, 2);
  buffer.Write(test_int, 1);
  buffer.Write(test_list, 1);
  buffer.Write(test_int, 1);
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Vertex), false);

  // test properties wrong outer type
  buffer.Clear();
  buffer.Write(header, 2);
  buffer.Write(test_int, 1);
  buffer.Write(test_list, 1);
  buffer.Write(test_str, 2);
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Vertex), false);

  // test all ok
  buffer.Clear();
  buffer.Write(header, 2);
  buffer.Write(test_int, 1);
  buffer.Write(test_list, 1);
  buffer.Write(test_str, 2);
  buffer.Write(test_map, 1);
  buffer.Write(test_str, 2);
  buffer.Write(test_int, 1);
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Vertex), true);
  auto &vertex = dv.ValueVertex();
  ASSERT_EQ(vertex.id.AsUint(), 1);
  ASSERT_EQ(vertex.labels[0], std::string("a"));
  ASSERT_EQ(vertex.properties[std::string("a")].ValueInt(), 1);
}

TEST_F(BoltDecoder, Edge) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);

  Value de;

  uint8_t header[] = "\xB5\x52";
  uint8_t wrong_header[] = "\x00\x00";
  uint8_t test_int1[] = "\x01";
  uint8_t test_int2[] = "\x02";
  uint8_t test_int3[] = "\x03";
  uint8_t test_str[] = "\x81\x61";
  uint8_t test_map[] = "\xA1";

  // test missing signature
  buffer.Clear();
  buffer.Write(wrong_header, 1);
  ASSERT_EQ(decoder.ReadValue(&de, Value::Type::Edge), false);

  // test wrong marker
  buffer.Clear();
  buffer.Write(wrong_header, 2);
  ASSERT_EQ(decoder.ReadValue(&de, Value::Type::Edge), false);

  // test wrong signature
  buffer.Clear();
  buffer.Write(header, 1);
  buffer.Write(wrong_header, 1);
  ASSERT_EQ(decoder.ReadValue(&de, Value::Type::Edge), false);

  // test ID wrong type
  buffer.Clear();
  buffer.Write(header, 2);
  buffer.Write(test_str, 2);
  ASSERT_EQ(decoder.ReadValue(&de, Value::Type::Edge), false);

  // test from_id wrong type
  buffer.Clear();
  buffer.Write(header, 2);
  buffer.Write(test_int1, 1);
  buffer.Write(test_str, 2);
  ASSERT_EQ(decoder.ReadValue(&de, Value::Type::Edge), false);

  // test to_id wrong type
  buffer.Clear();
  buffer.Write(header, 2);
  buffer.Write(test_int1, 1);
  buffer.Write(test_int2, 1);
  buffer.Write(test_str, 2);
  ASSERT_EQ(decoder.ReadValue(&de, Value::Type::Edge), false);

  // test type wrong type
  buffer.Clear();
  buffer.Write(header, 2);
  buffer.Write(test_int1, 1);
  buffer.Write(test_int2, 1);
  buffer.Write(test_int3, 1);
  buffer.Write(test_int1, 1);
  ASSERT_EQ(decoder.ReadValue(&de, Value::Type::Edge), false);

  // test properties wrong outer type
  buffer.Clear();
  buffer.Write(header, 2);
  buffer.Write(test_int1, 1);
  buffer.Write(test_int2, 1);
  buffer.Write(test_int3, 1);
  buffer.Write(test_str, 2);
  buffer.Write(test_int1, 1);
  ASSERT_EQ(decoder.ReadValue(&de, Value::Type::Edge), false);

  // test all ok
  buffer.Clear();
  buffer.Write(header, 2);
  buffer.Write(test_int1, 1);
  buffer.Write(test_int2, 1);
  buffer.Write(test_int3, 1);
  buffer.Write(test_str, 2);
  buffer.Write(test_map, 1);
  buffer.Write(test_str, 2);
  buffer.Write(test_int1, 1);
  ASSERT_EQ(decoder.ReadValue(&de, Value::Type::Edge), true);
  auto &edge = de.ValueEdge();
  ASSERT_EQ(edge.id.AsUint(), 1);
  ASSERT_EQ(edge.from.AsUint(), 2);
  ASSERT_EQ(edge.to.AsUint(), 3);
  ASSERT_EQ(edge.type, std::string("a"));
  ASSERT_EQ(edge.properties[std::string("a")].ValueInt(), 1);
}

// Temporal types testing starts here

template <typename T>
constexpr uint8_t Cast(T marker) {
  return static_cast<uint8_t>(marker);
}

void AssertThatDatesAreEqual(const memgraph::utils::Date &d1, const memgraph::utils::Date &d2) {
  ASSERT_EQ(d1.day, d2.day);
  ASSERT_EQ(d1.month, d2.month);
  ASSERT_EQ(d1.year, d2.year);
}

TEST_F(BoltDecoder, DateOld) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);

  Value dv;

  using Marker = memgraph::communication::bolt::Marker;
  using Sig = memgraph::communication::bolt::Signature;
  const auto date = memgraph::utils::Date({1970, 1, 1});
  const auto days = date.DaysSinceEpoch();
  ASSERT_EQ(days, 0);
  // clang-format off
  std::array<uint8_t, 3> data = {
      Cast(Marker::TinyStruct1),
      Cast(Sig::Date),
      0x0 };
  // clang-format on
  buffer.Clear();
  buffer.Write(data.data(), data.size());
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Date), true);
  AssertThatDatesAreEqual(dv.ValueDate(), date);
}

TEST_F(BoltDecoder, DateRecent) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);
  Value dv;
  using Marker = memgraph::communication::bolt::Marker;
  using Sig = memgraph::communication::bolt::Signature;
  const auto date = memgraph::utils::Date({2021, 7, 20});
  const auto days = date.DaysSinceEpoch();
  ASSERT_EQ(days, 18'828);
  const auto *d_bytes = std::bit_cast<const uint8_t *>(&days);
  // clang-format off
  std::array<uint8_t, 7> data = {
      Cast(Marker::TinyStruct1),
      Cast(Sig::Date),
      Cast(Marker::Int32),
      d_bytes[3],
      d_bytes[2],
      d_bytes[1],
      d_bytes[0] };
  // clang-format on
  buffer.Clear();
  buffer.Write(data.data(), data.size());
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Date), true);
  AssertThatDatesAreEqual(dv.ValueDate(), date);
}

TEST_F(BoltDecoder, DurationOneSec) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);
  Value dv;
  const auto value = Value(memgraph::utils::Duration(1));
  const auto &dur = value.ValueDuration();
  const auto nanos = dur.SubSecondsAsNanoseconds();
  ASSERT_EQ(dur.Days(), 0);
  ASSERT_EQ(dur.SubDaysAsSeconds(), 0);
  ASSERT_EQ(nanos, 1000);
  const auto *n_bytes = std::bit_cast<const uint8_t *>(&nanos);
  using Marker = memgraph::communication::bolt::Marker;
  using Sig = memgraph::communication::bolt::Signature;
  // clang-format off
  std::array<uint8_t, 8> data = {
        Cast(Marker::TinyStruct4),
        Cast(Sig::Duration),
        0x0,
        0x0,
        0x0,
        Cast(Marker::Int16),
        n_bytes[1], n_bytes[0] };
  // clang-format on
  buffer.Clear();
  buffer.Write(data.data(), data.size());
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Duration), true);
  ASSERT_EQ(dv.ValueDuration().microseconds, dur.microseconds);
}

TEST_F(BoltDecoder, DurationMinusOneSec) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);
  Value dv;
  const auto value = Value(memgraph::utils::Duration(-1));
  const auto &dur = value.ValueDuration();
  const auto nanos = dur.SubSecondsAsNanoseconds();
  ASSERT_EQ(dur.Days(), 0);
  ASSERT_EQ(dur.SubDaysAsSeconds(), 0);
  ASSERT_EQ(nanos, -1000);
  const auto *n_bytes = std::bit_cast<const uint8_t *>(&nanos);
  using Marker = memgraph::communication::bolt::Marker;
  using Sig = memgraph::communication::bolt::Signature;
  // clang-format off
  std::array<uint8_t, 8> data = {
        Cast(Marker::TinyStruct4),
        Cast(Sig::Duration),
        0x0,
        0x0,
        0x0,
        Cast(Marker::Int16),
        n_bytes[1], n_bytes[0] };
  // clang-format on
  buffer.Clear();
  buffer.Write(data.data(), data.size());
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Duration), true);
  ASSERT_EQ(dv.ValueDuration().microseconds, dur.microseconds);
}

TEST_F(BoltDecoder, ArbitraryDuration) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);
  Value dv;
  const auto value = Value(memgraph::utils::Duration({15, 1, 2, 3, 5, 0}));
  const auto &dur = value.ValueDuration();
  ASSERT_EQ(dur.Days(), 15);
  const auto secs = dur.SubDaysAsSeconds();
  ASSERT_EQ(secs, 3723);
  const auto *sec_bytes = std::bit_cast<const uint8_t *>(&secs);
  const auto nanos = dur.SubSecondsAsNanoseconds();
  ASSERT_EQ(nanos, 5'000'000);
  const auto *nano_bytes = std::bit_cast<const uint8_t *>(&nanos);
  using Marker = memgraph::communication::bolt::Marker;
  using Sig = memgraph::communication::bolt::Signature;
  // clang-format off
  std::array<uint8_t, 12> data = {
        Cast(Marker::TinyStruct4),
        Cast(Sig::Duration),
        0x0,
        0xF,
        Cast(Marker::Int16),
        sec_bytes[1],
        sec_bytes[0],
        Cast(Marker::Int32),
        nano_bytes[3],
        nano_bytes[2],
        nano_bytes[1],
        nano_bytes[0] };

  // clang-format on
  buffer.Clear();
  buffer.Write(data.data(), data.size());
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Duration), true);
  ASSERT_EQ(dv.ValueDuration().microseconds, dur.microseconds);
}

void AssertThatLocalTimeIsEqual(memgraph::utils::LocalTime t1, memgraph::utils::LocalTime t2) {
  ASSERT_EQ(t1.hour, t2.hour);
  ASSERT_EQ(t1.minute, t2.minute);
  ASSERT_EQ(t1.second, t2.second);
  ASSERT_EQ(t1.microsecond, t2.microsecond);
  ASSERT_EQ(t1.millisecond, t2.millisecond);
}

TEST_F(BoltDecoder, LocalTimeOneMicro) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);
  Value dv;
  const auto value = Value(memgraph::utils::LocalTime(1));
  const auto &local_time = value.ValueLocalTime();
  const auto nanos = local_time.NanosecondsSinceEpoch();
  ASSERT_EQ(nanos, 1000);
  const auto *n_bytes = std::bit_cast<const uint8_t *>(&nanos);
  using Marker = memgraph::communication::bolt::Marker;
  using Sig = memgraph::communication::bolt::Signature;
  // clang-format off
  std::array<uint8_t, 5> data = {
          Cast(Marker::TinyStruct1),
          Cast(Sig::LocalTime),
          Cast(Marker::Int16),
          n_bytes[1],
          n_bytes[0] };
  // clang-format on
  buffer.Clear();
  buffer.Write(data.data(), data.size());
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::LocalTime), true);
  AssertThatLocalTimeIsEqual(dv.ValueLocalTime(), local_time);
}

TEST_F(BoltDecoder, LocalTimeOneThousandMicro) {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);
  Value dv;
  const auto value = Value(memgraph::utils::LocalTime(1000));
  const auto &local_time = value.ValueLocalTime();
  const auto nanos = local_time.NanosecondsSinceEpoch();
  ASSERT_EQ(nanos, 1'000'000);
  const auto *n_bytes = std::bit_cast<const uint8_t *>(&nanos);
  using Marker = memgraph::communication::bolt::Marker;
  using Sig = memgraph::communication::bolt::Signature;
  // clang-format off
  std::array<uint8_t, 7> data = {
          Cast(Marker::TinyStruct1),
          Cast(Sig::LocalTime),
          Cast(Marker::Int32),
          n_bytes[3], n_bytes[2],
          n_bytes[1], n_bytes[0] };
  // clang-format on
  buffer.Clear();
  buffer.Write(data.data(), data.size());
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::LocalTime), true);
  AssertThatLocalTimeIsEqual(dv.ValueLocalTime(), local_time);
}

void test_LocalDateTime() {
  TestDecoderBuffer buffer;
  DecoderT decoder(buffer);

  Value dv;

  const auto local_time = memgraph::utils::LocalTime(memgraph::utils::LocalTimeParameters({0, 0, 30, 1, 0}));
  const auto date = memgraph::utils::Date(std::chrono::microseconds{1});
  const auto value = Value(memgraph::utils::LocalDateTime(date, local_time));
  const auto local_date_time = value.ValueLocalDateTime();
  const auto secs = local_date_time.SecondsSinceEpoch();
  ASSERT_EQ(secs, 30);
  const auto *sec_bytes = std::bit_cast<const uint8_t *>(&secs);
  const auto nanos = local_date_time.SubSecondsAsNanoseconds();
  ASSERT_EQ(nanos, 1'000'000);
  const auto *nano_bytes = std::bit_cast<const uint8_t *>(&nanos);
  using Marker = memgraph::communication::bolt::Marker;
  using Sig = memgraph::communication::bolt::Signature;
  // clang-format off
  std::array<uint8_t, 8> data = {
          Cast(Marker::TinyStruct2),
          Cast(Sig::LocalDateTime),
          // Seconds
          sec_bytes[0],
          // Nanoseconds
          Cast(Marker::Int32),
          nano_bytes[3], nano_bytes[2],
          nano_bytes[1], nano_bytes[0] };

  // clang-format on
  buffer.Clear();
  buffer.Write(data.data(), data.size());
  ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::LocalDateTime), true);
  AssertThatDatesAreEqual(dv.ValueLocalDateTime().date(), local_date_time.date());
  AssertThatLocalTimeIsEqual(dv.ValueLocalDateTime().local_time(), local_date_time.local_time());
}

TEST_F(BoltDecoder, LocalDateTime) { test_LocalDateTime(); }

TEST_F(BoltDecoder, LocalDateTimeTZ) {
  HandleTimezone htz;
  htz.Set("Europe/Rome");
  test_LocalDateTime();
  htz.Set("America/Los_Angeles");
  test_LocalDateTime();
}

TEST_F(BoltDecoder, ZonedDateTime) {
  using Marker = memgraph::communication::bolt::Marker;

  auto check_case = [](const auto &zdt, const uint8_t version, const auto &expected) {
    TestDecoderBuffer buffer;
    DecoderT decoder(buffer);
    decoder.UpdateVersion(version);

    Value dv;

    std::vector<uint8_t> data{
        Cast(Marker::TinyStruct3),
    };
    data.push_back(static_cast<uint8_t>(expected.type));
    data.insert(data.end(), expected.seconds.begin(), expected.seconds.end());
    data.insert(data.end(), expected.nanoseconds.begin(), expected.nanoseconds.end());
    data.insert(data.end(), expected.tz.begin(), expected.tz.end());

    buffer.Clear();
    buffer.Write(data.data(), data.size());
    ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::ZonedDateTime), true);
    ASSERT_EQ(dv.ValueZonedDateTime(), zdt);
  };

  const std::array test_cases{
      std::make_tuple(zdt_testdata::zdt, 5, zdt_testdata::expected_zdt),
      std::make_tuple(zdt_testdata::zdt_offset, 5, zdt_testdata::expected_zdt_offset),
      std::make_tuple(zdt_testdata::zdt, 4, zdt_testdata::expected_legacy_zdt),
      std::make_tuple(zdt_testdata::zdt_offset, 4, zdt_testdata::expected_legacy_zdt_offset),
  };

  for (const auto &[zdt, version, expected] : test_cases) {
    check_case(zdt, version, expected);
  }
}

TEST_F(BoltDecoder, Point2d) {
  using Marker = memgraph::communication::bolt::Marker;
  using Sig = memgraph::communication::bolt::Signature;
  using enum memgraph::storage::CoordinateReferenceSystem;
  using Point2d = memgraph::storage::Point2d;

  auto run_test = [](Point2d const &point_2d) {
    auto assert_points_are_equal = [](auto const &point1, auto const &point2) {
      ASSERT_EQ(point1.crs(), point2.crs());
      ASSERT_EQ(point1.x(), point2.x());
      ASSERT_EQ(point1.y(), point2.y());
    };

    TestDecoderBuffer buffer;
    DecoderT decoder(buffer);
    Value dv;

    auto const x = point_2d.x();
    auto const y = point_2d.y();
    auto const srid = memgraph::storage::CrsToSrid(point_2d.crs());

    auto const *x_bytes = std::bit_cast<const uint8_t *>(&x);
    auto const *y_bytes = std::bit_cast<const uint8_t *>(&y);
    auto const *srid_bytes = std::bit_cast<const uint8_t *>(&srid);

    // clang-format off
    auto const data = std::array<uint8_t, 26> {
                              Cast(Marker::TinyStruct3),
                              Cast(Sig::Point2d),
                              Cast(Marker::Int16),
                              srid_bytes[1], srid_bytes[0],
                              Cast(Marker::Float64),
                              x_bytes[7], x_bytes[6], x_bytes[5], x_bytes[4],
                              x_bytes[3], x_bytes[2], x_bytes[1], x_bytes[0],
                              Cast(Marker::Float64),
                              y_bytes[7], y_bytes[6], y_bytes[5], y_bytes[4],
                              y_bytes[3], y_bytes[2], y_bytes[1], y_bytes[0]};
    // clang-format on
    buffer.Write(data.data(), data.size());
    ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Point2d), true);
    ASSERT_EQ(dv.type(), Value::Type::Point2d);
    assert_points_are_equal(dv.ValuePoint2d(), point_2d);
  };

  auto const point_wgs = memgraph::storage::Point2d(WGS84_2d, 1.0, 2.0);
  auto const point_cartesian = memgraph::storage::Point2d(Cartesian_2d, 3.0, 4.0);

  std::invoke(run_test, point_wgs);
  std::invoke(run_test, point_cartesian);
}

TEST_F(BoltDecoder, Point3d) {
  using Marker = memgraph::communication::bolt::Marker;
  using Sig = memgraph::communication::bolt::Signature;
  using enum memgraph::storage::CoordinateReferenceSystem;
  using Point3d = memgraph::storage::Point3d;

  auto run_test = [](Point3d const &point_3d) {
    auto assert_points_are_equal = [](auto const &point1, auto const &point2) {
      ASSERT_EQ(point1.crs(), point2.crs());
      ASSERT_EQ(point1.x(), point2.x());
      ASSERT_EQ(point1.y(), point2.y());
      ASSERT_EQ(point1.z(), point2.z());
    };

    TestDecoderBuffer buffer;
    DecoderT decoder(buffer);
    Value dv;

    auto const x = point_3d.x();
    auto const y = point_3d.y();
    auto const z = point_3d.z();
    auto const srid = memgraph::storage::CrsToSrid(point_3d.crs());

    auto const *x_bytes = std::bit_cast<const uint8_t *>(&x);
    auto const *y_bytes = std::bit_cast<const uint8_t *>(&y);
    auto const *z_bytes = std::bit_cast<const uint8_t *>(&z);
    auto const *srid_bytes = std::bit_cast<const uint8_t *>(&srid);

    // clang-format off
    auto const data = std::array<uint8_t, 33> {
                              Cast(Marker::TinyStruct4),
                              Cast(Sig::Point3d),
                              Cast(Marker::Int16),
                              srid_bytes[1], srid_bytes[0],
                              Cast(Marker::Float64),
                              x_bytes[7], x_bytes[6], x_bytes[5], x_bytes[4],
                              x_bytes[3], x_bytes[2], x_bytes[1], x_bytes[0],
                              Cast(Marker::Float64),
                              y_bytes[7], y_bytes[6], y_bytes[5], y_bytes[4],
                              y_bytes[3], y_bytes[2], y_bytes[1], y_bytes[0],
                              Cast(Marker::Float64),
                              z_bytes[7], z_bytes[6], z_bytes[5], z_bytes[4],
                              z_bytes[3], z_bytes[2], z_bytes[1], z_bytes[0]};
    // clang-format on
    buffer.Write(data.data(), data.size());
    ASSERT_EQ(decoder.ReadValue(&dv, Value::Type::Point3d), true);
    ASSERT_EQ(dv.type(), Value::Type::Point3d);
    assert_points_are_equal(dv.ValuePoint3d(), point_3d);
  };

  auto const point_wgs = memgraph::storage::Point3d(WGS84_3d, 1.0, 2.0, 3.0);
  auto const point_cartesian = memgraph::storage::Point3d(Cartesian_3d, 4.0, 5.0, 6.0);

  std::invoke(run_test, point_wgs);
  std::invoke(run_test, point_cartesian);
}
