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

#include <array>
#include <concepts>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <optional>
#include <string_view>

#include "storage/v2/config.hpp"
#include "storage/v2/durability/marker.hpp"
#include "storage/v2/property_value.hpp"
#include "utils/crc_accumulator.hpp"
#include "utils/file.hpp"

namespace memgraph::storage::durability {

/// Encoder interface class. Used to implement streams to different targets
/// (e.g. file and network).
class BaseEncoder {
 protected:
  ~BaseEncoder() = default;

 public:
  virtual void WriteMarker(Marker marker) = 0;
  virtual void WriteBool(bool value) = 0;
  virtual void WriteUint(uint64_t value) = 0;
  virtual uint32_t WriteCrc() = 0;
  virtual void WriteDouble(double value) = 0;
  virtual void WriteString(std::string_view value) = 0;
  virtual void WriteEnum(storage::Enum value) = 0;
  virtual void WritePoint2d(storage::Point2d value) = 0;
  virtual void WritePoint3d(storage::Point3d value) = 0;
  virtual void WriteExternalPropertyValue(const ExternalPropertyValue &value) = 0;
  virtual auto GetPosition() -> uint64_t = 0;

  virtual void ResetCrcAcc() = 0;

  virtual auto CrcAccValue() const -> uint32_t = 0;
};

/// Encoder that is used to generate a snapshot/WAL.
template <typename FileType>
class Encoder final : public BaseEncoder {
 public:
  Encoder() = default;

  explicit Encoder(utils::OnNoSpace on_no_space) noexcept : file_{on_no_space} {}

  // Pending writes belong to this encoder; copying and moving are unsupported.
  Encoder(Encoder const &) = delete;
  Encoder &operator=(Encoder const &) = delete;
  Encoder(Encoder &&) = delete;
  Encoder &operator=(Encoder &&) = delete;

  // Staged bytes go to the file; WalFile is destroyed without closing its encoder.
  ~Encoder() { DrainStage(); }

  /// Opens the file. If it couldn't be opened, running out of space is reported as `kNoSpace`.
  std::expected<void, utils::FileWriteError> Initialize(const std::filesystem::path &path);
  std::expected<void, utils::FileWriteError> Initialize(const std::filesystem::path &path, std::string_view magic,
                                                        uint64_t version);

  bool OpenExisting(const std::filesystem::path &path);

  void Close();
  void Write(const uint8_t *data, uint64_t size);

  /// See NonConcurrentOutputFile::AppendFrom.
  [[nodiscard]] std::expected<uint64_t, utils::FileWriteError> AppendFrom(int src_fd, uint64_t size)
    requires std::same_as<FileType, utils::NonConcurrentOutputFile>;

  void WriteMarker(Marker marker) override;
  void WriteBool(bool value) override;
  void WriteUint(uint64_t value) override;
  uint32_t WriteCrc() override;
  void WriteCrcAt(uint64_t position, uint32_t crc);
  void WriteDouble(double value) override;
  void WriteString(std::string_view value) override;
  void WriteEnum(storage::Enum value) override;
  void WritePoint2d(storage::Point2d value) override;
  void WritePoint3d(storage::Point3d value) override;
  void WriteExternalPropertyValue(const ExternalPropertyValue &value) override;

  uint64_t GetPosition() override;
  void SetPosition(uint64_t position);

  /// Running out of space in an earlier write is reported here, see `utils::OnNoSpace`.
  std::expected<void, utils::FileWriteError> Sync();

  /// See OutputFile::WriteFailed. Staged bytes reach the file when the stage drains, so this trails
  /// the stream by up to one stage, as it already trails it by the file's own buffer.
  bool WriteFailed() const { return file_.WriteFailed(); }

  /// See NonConcurrentOutputFile::EnableWritebackPacing.
  void EnableWritebackPacing(size_t window_bytes,
                             utils::PageCachePolicy completed_window = utils::PageCachePolicy::kDrop)
    requires std::same_as<FileType, utils::NonConcurrentOutputFile>
  {
    file_.EnableWritebackPacing(window_bytes, completed_window);
  }

  /// Syncs and closes the file, disposing of its pages as `page_cache` says. If the file ran out of
  /// space, now or in an earlier write, it is left open and the error is returned instead.
  std::expected<void, utils::FileWriteError> Finalize(
      utils::PageCachePolicy page_cache = utils::PageCachePolicy::kKeep);

  // Disable flushing of the internal buffer.
  void DisableFlushing()
    requires std::same_as<FileType, utils::OutputFile>;
  // Enable flushing of the internal buffer.
  void EnableFlushing()
    requires std::same_as<FileType, utils::OutputFile>;
  // Try flushing the internal buffer.
  void TryFlushing()
    requires std::same_as<FileType, utils::OutputFile>;
  // Get the current internal buffer with its size.
  std::pair<const uint8_t *, size_t> CurrentFileBuffer() const;

  // Get the total size of the current file.
  size_t GetSize();

  auto GetPath() const { return file_.path(); }

  // A CRC reset marks a point in the stream, so whatever is staged belongs to the stream before it.
  void ResetCrcAcc() override {
    DrainStage();
    crc_acc.Reset();
  }

  // The accumulator only covers bytes handed to the file; fold the staged tail in without disturbing it.
  auto CrcAccValue() const -> uint32_t override {
    auto acc = crc_acc;
    acc.Update(stage_.data(), static_cast<uint32_t>(staged_));
    return acc.Value();
  }

 private:
  // Batch small writes so the file call and the CRC update are paid per stage, not per fragment.
  // Position and size are logical; every call that hands bytes on (seek, sync, flush, close, append)
  // or starts a new CRC section drains the stage first.
  static constexpr size_t kStageCapacity = 16'384;
  void WriteToFile(const uint8_t *data, uint64_t size);
  void DrainStage();

  FileType file_;
  utils::CrcAccumulator crc_acc;
  std::array<uint8_t, kStageCapacity> stage_;  // intentionally uninitialized for performance
  size_t staged_{0};
  // Logical write position: the file offset plus the bytes still staged or sitting in file_'s buffer. Tracked
  // here so GetPosition never has to flush the buffer and seek — two syscalls per query which, on the
  // WAL hot path (every transaction records its start and end positions), defeat write batching.
  uint64_t logical_position_{0};
  // High-water mark of logical_position_: the size of everything this encoder wrote, so GetSize
  // never has to seek to the end of the file. Encoders write files from scratch or from their end
  // (Initialize/OpenExisting), so the watermark is the file size.
  uint64_t logical_size_{0};
};

/// Decoder interface class. Used to implement streams from different sources
/// (e.g. file and network).
class BaseDecoder {
 protected:
  // An interface base with a protected destructor still has to say what its special members are, or
  // a derived class that owns a move-only handle silently loses its move constructor to the
  // deprecated implicit copy.
  BaseDecoder() = default;
  BaseDecoder(const BaseDecoder &) = default;
  BaseDecoder(BaseDecoder &&) = default;
  BaseDecoder &operator=(const BaseDecoder &) = default;
  BaseDecoder &operator=(BaseDecoder &&) = default;
  ~BaseDecoder() = default;

 public:
  virtual std::optional<Marker> ReadMarker() = 0;
  virtual std::optional<bool> ReadBool() = 0;
  virtual std::optional<uint64_t> ReadUint() = 0;
  virtual std::optional<double> ReadDouble() = 0;
  virtual std::optional<std::string> ReadString() = 0;
  virtual std::optional<Enum> ReadEnumValue() = 0;
  virtual std::optional<Point2d> ReadPoint2dValue() = 0;
  virtual std::optional<Point3d> ReadPoint3dValue() = 0;
  virtual std::optional<ExternalPropertyValue> ReadExternalPropertyValue() = 0;

  virtual bool SkipString() = 0;
  virtual bool SkipExternalPropertyValue() = 0;

  virtual void ResetCrcAcc() = 0;
  virtual auto CrcAccValue() -> uint32_t = 0;
};

/// Decoder that is used to read a generated snapshot/WAL.
class Decoder final : public BaseDecoder {
 public:
  std::optional<uint64_t> Initialize(const std::filesystem::path &path, const std::string &magic);

  // Main read functions, the only one that are allowed to read from the `file_`
  // directly.
  bool Read(uint8_t *data, size_t size);
  bool Peek(uint8_t *data, size_t size);

  /// See InputFile::DropCachedPages.
  void DropCachedPages() const { file_.DropCachedPages(); }

  std::optional<Marker> PeekMarker();

  std::optional<Marker> ReadMarker() override;
  std::optional<bool> ReadBool() override;
  std::optional<uint64_t> ReadUint() override;
  std::optional<double> ReadDouble() override;
  std::optional<std::string> ReadString() override;
  std::optional<Enum> ReadEnumValue() override;
  std::optional<Point2d> ReadPoint2dValue() override;
  std::optional<Point3d> ReadPoint3dValue() override;
  std::optional<ExternalPropertyValue> ReadExternalPropertyValue() override;
  bool SkipString() override;
  bool SkipExternalPropertyValue() override;

  uint64_t GetSize();
  uint64_t GetPosition();
  bool SetPosition(uint64_t position);

  void ResetCrcAcc() override { file_.ResetCrc(); }

  auto CrcAccValue() -> uint32_t override { return file_.CrcValue(); }

 private:
  utils::InputFile file_;
};

}  // namespace memgraph::storage::durability
