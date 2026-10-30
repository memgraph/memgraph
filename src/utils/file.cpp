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

#include "utils/file.hpp"

#include <fcntl.h>
#include <sys/sendfile.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <mutex>
#include <ranges>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "utils/exceptions.hpp"
#include "utils/logging.hpp"

namespace memgraph::utils {

std::filesystem::path GetExecutablePath() { return std::filesystem::read_symlink("/proc/self/exe"); }

std::vector<std::string> ReadLines(const std::filesystem::path &path) noexcept {
  std::vector<std::string> lines;

  std::ifstream stream(path.c_str());
  // We don't have to check the failed bit of the stream because `getline` won't
  // read anything in that case and that is exactly the behavior that we want.
  std::string line;
  while (std::getline(stream, line)) {
    lines.emplace_back(std::move(line));
  }

  return lines;
}

bool EnsureDir(const std::filesystem::path &dir) noexcept {
  std::error_code error_code;  // For exception suppression.
  if (std::filesystem::exists(dir, error_code)) return std::filesystem::is_directory(dir, error_code);
  return std::filesystem::create_directories(dir, error_code);
}

void EnsureDirOrDie(const std::filesystem::path &dir) {
  MG_ASSERT(EnsureDir(dir),
            "Couldn't create directory '{}' due to a permission issue or the "
            "path exists and isn't a directory!",
            dir);
}

bool DirExists(const std::filesystem::path &dir) {
  std::error_code error_code;  // For exception suppression.
  return std::filesystem::is_directory(dir, error_code);
}

bool DeleteDir(const std::filesystem::path &dir) noexcept {
  std::error_code error_code;  // For exception suppression.
  if (!std::filesystem::is_directory(dir, error_code)) return false;
  return std::filesystem::remove_all(dir, error_code) > 0;
}

auto GetFilesFromDir(std::filesystem::path const &dir) -> std::vector<std::filesystem::path> {
  if (!utils::DirExists(dir)) {
    spdlog::error("Directory {} doesn't exist", dir);
    return {};
  }
  std::error_code error_code;
  return std::filesystem::directory_iterator(dir, error_code) |
         std::views::transform([](auto const &dir_entry) { return dir_entry.path(); }) |
         std::views::filter([](std::filesystem::path const &path) { return path.filename() != ".old"; }) |
         std::ranges::to<std::vector>();
}

bool DeleteFile(const std::filesystem::path &file) noexcept {
  std::error_code error_code;  // For exception suppression.
  auto const res = std::filesystem::remove(file, error_code);
  if (!res) {
    spdlog::error("Couldn't delete file {}. Error code message: {}", file.string(), error_code.message());
  }
  return res;
}

bool CopyFile(const std::filesystem::path &src, const std::filesystem::path &dst) noexcept {
  std::error_code error_code;  // For exception suppression.
  auto const res = std::filesystem::copy_file(src, dst, error_code);
  if (!res) {
    spdlog::error("Error code message: {}", error_code.message());
  }
  return res;
}

bool RenamePath(const std::filesystem::path &src, const std::filesystem::path &dst) {
  std::error_code error_code;  // For exception suppression.
  std::filesystem::rename(src, dst, error_code);
  if (error_code) {
    spdlog::error("Error code message: {}", error_code.message());
  }
  return !error_code;
}

bool HasReadAccess(const std::filesystem::path &path) { return access(path.c_str(), R_OK) == 0; }

std::optional<std::filesystem::path> FindExecutableInPath(std::string_view name, std::string_view search_path) {
  if (name.empty() || name.contains('/')) return std::nullopt;
  for (auto const entry : search_path | std::views::split(':')) {
    std::string_view const dir(entry.begin(), entry.end());
    if (dir.empty()) continue;
    auto candidate = std::filesystem::path(dir) / name;
    std::error_code ec;
    if (std::filesystem::is_regular_file(candidate, ec) && access(candidate.c_str(), X_OK) == 0) return candidate;
  }
  return std::nullopt;
}

// `len == 0` means "to the end of the file".
int DropCachedPages(int fd) { return ::posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED); }

namespace {
// A refusal cannot be repaired and must not fail the operation it belongs to: the caller asked for
// memory back, not for an outcome. It is still worth saying, because a release the kernel declines
// frees nothing and leaves no other sign that it did not.
void WarnIfPagesKept(int result, const std::filesystem::path &path) {
  if (result == 0) return;
  spdlog::warn(
      "Releasing the page cache for {} was refused: {} ({}). Its pages stay cached.", path, strerror(result), result);
}
}  // namespace

static_assert(std::is_same_v<off_t, ssize_t>, "off_t must fit into ssize_t!");

InputFile::~InputFile() { Close(); }

InputFile::InputFile(InputFile &&other) noexcept
    : fd_(other.fd_),
      path_(std::move(other.path_)),
      file_size_(other.file_size_),
      file_position_(other.file_position_),
      buffer_(other.buffer_),
      buffer_start_(other.buffer_start_),
      buffer_size_(other.buffer_size_),
      buffer_position_(other.buffer_position_),
      crc_acc_(other.crc_acc_),
      crc_fold_position_(other.crc_fold_position_) {
  other.fd_ = -1;
  other.file_size_ = 0;
  other.file_position_ = 0;
  other.buffer_start_ = std::nullopt;
  other.buffer_size_ = 0;
  other.buffer_position_ = 0;
  other.crc_acc_.Reset();
  other.crc_fold_position_ = 0;
}

InputFile &InputFile::operator=(InputFile &&other) noexcept {
  Close();

  fd_ = other.fd_;
  path_ = std::move(other.path_);
  file_size_ = other.file_size_;
  file_position_ = other.file_position_;
  buffer_ = other.buffer_;
  buffer_start_ = other.buffer_start_;
  buffer_size_ = other.buffer_size_;
  buffer_position_ = other.buffer_position_;
  crc_acc_ = other.crc_acc_;
  crc_fold_position_ = other.crc_fold_position_;

  other.fd_ = -1;
  other.file_size_ = 0;
  other.file_position_ = 0;
  other.buffer_start_ = std::nullopt;
  other.buffer_size_ = 0;
  other.buffer_position_ = 0;
  other.crc_acc_.Reset();
  other.crc_fold_position_ = 0;

  return *this;
}

bool InputFile::Open(const std::filesystem::path &path) {
  if (IsOpen()) return false;

  path_ = path;

  while (true) {
    fd_ = open(path_.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd_ == -1 && errno == EINTR) {
      // The call was interrupted, try again...
      continue;
    }
    // All other possible errors are fatal errors and are handled with the
    // return value.
    break;
  }

  if (fd_ == -1) return false;

  // Get file size.
  auto size = SetPosition(Position::RELATIVE_TO_END, 0);
  if (!size || !SetPosition(Position::SET, 0)) {
    Close();
    return false;
  }
  file_size_ = *size;

  ResetCrc();

  return true;
}

bool InputFile::IsOpen() const { return fd_ != -1; }

const std::filesystem::path &InputFile::path() const { return path_; }

bool InputFile::Read(uint8_t *data, size_t size) {
  uint8_t *write_ptr = data;
  while (size != 0) {
    auto buffer_left = buffer_size_ - buffer_position_;
    if (buffer_left == 0) {
      if (!LoadBuffer()) return false;
      buffer_left = buffer_size_ - buffer_position_;
    }
    auto to_copy = std::min(size, buffer_left);
    memcpy(write_ptr, buffer_.data() + buffer_position_, to_copy);
    size -= to_copy;
    write_ptr += to_copy;
    buffer_position_ += to_copy;
  }

  return true;
}

bool InputFile::Peek(uint8_t *data, size_t size) {
  auto old_buffer_start = buffer_start_;
  auto old_buffer_position = buffer_position_;
  auto real_position = GetPosition();

  // A peek that leaves the current buffer goes through `LoadBuffer`/`SetPosition`, which fold pending bytes into the
  // CRC as if they were consumed. Settle the CRC over the genuinely consumed bytes now and restore that state
  // afterwards so peeked bytes never enter it. A peek served from the current buffer doesn't touch the CRC at all.
  bool const leaves_buffer = !buffer_start_ || buffer_size_ - buffer_position_ < size;
  if (leaves_buffer) FoldPendingCrc();
  auto const settled_crc_acc = crc_acc_;

  auto ret = Read(data, size);

  if (buffer_start_ == old_buffer_start) {
    // If we are still within the same buffer (eg. the `size` was small enough),
    // we don't reset the buffer and just set the buffer position to the old
    // buffer position.
    buffer_position_ = old_buffer_position;
  } else {
    SetPosition(Position::SET, static_cast<ssize_t>(real_position));
  }

  if (leaves_buffer) {
    crc_acc_ = settled_crc_acc;
    crc_fold_position_ = real_position;
  }

  return ret;
}

size_t InputFile::GetSize() const { return file_size_; }

size_t InputFile::GetPosition() {
  if (buffer_start_) return *buffer_start_ + buffer_position_;
  return file_position_;
}

// TODO: (andi) SetPosition is not safe w.r.t to CRC loading
std::optional<size_t> InputFile::SetPosition(Position position, ssize_t offset) {
  // It would be wrong not to take into account buffering
  if (position == Position::RELATIVE_TO_CURRENT) {
    offset = static_cast<ssize_t>(GetPosition()) + offset;
    position = Position::SET;
  }

  // Optimization if the new position fits within the old buffer
  if (position == Position::SET && buffer_start_.has_value()) {
    auto target = static_cast<size_t>(offset);
    if (target >= *buffer_start_ && target < *buffer_start_ + buffer_size_) {
      buffer_position_ = target - *buffer_start_;
      crc_fold_position_ = target;
      return target;
    }
  }

  int whence = 0;
  switch (position) {
    case Position::SET:
      whence = SEEK_SET;
      break;
    case Position::RELATIVE_TO_CURRENT:
      whence = SEEK_CUR;
      break;
    case Position::RELATIVE_TO_END:
      whence = SEEK_END;
      break;
  }
  while (true) {
    auto pos = lseek(fd_, offset, whence);
    if (pos == -1 && errno == EINTR) {
      continue;
    }
    if (pos < 0) return std::nullopt;
    file_position_ = pos;

    buffer_start_ = std::nullopt;
    buffer_size_ = 0;
    buffer_position_ = 0;
    crc_fold_position_ = pos;
    return pos;
  }
}

void InputFile::Close() noexcept {
  if (!IsOpen()) return;

  int ret = 0;
  while (true) {
    ret = close(fd_);
    if (ret == -1 && errno == EINTR) {
      // The call was interrupted, try again...
      continue;
    }
    // All other possible errors are fatal errors and are handled in the
    // MG_ASSERT below.
    break;
  }

  if (ret != 0) {
    spdlog::error("While trying to close {} an error occured: {} ({})", path_, strerror(errno), errno);
  }

  fd_ = -1;
  path_ = "";
}

void InputFile::ResetCrc() {
  crc_acc_.Reset();
  crc_fold_position_ = GetPosition();
}

auto InputFile::CrcValue() -> uint32_t {
  FoldPendingCrc();
  return crc_acc_.Value();
}

void InputFile::FoldPendingCrc() {
  if (!buffer_start_) return;  // Nothing buffered; all consumed bytes are already folded.
  auto const consumed_up_to = *buffer_start_ + buffer_position_;
  if (crc_fold_position_ >= consumed_up_to) return;
  DMG_ASSERT(crc_fold_position_ >= *buffer_start_, "CRC fold position fell behind the current buffer");
  crc_acc_.Update(buffer_.data() + (crc_fold_position_ - *buffer_start_),
                  static_cast<uint32_t>(consumed_up_to - crc_fold_position_));
  crc_fold_position_ = consumed_up_to;
}

void InputFile::DropCachedPages() const { WarnIfPagesKept(utils::DropCachedPages(fd_), path_); }

bool InputFile::LoadBuffer() {
  // The buffer is about to be discarded; fold its consumed bytes into the CRC first. When the buffer was fully
  // consumed this is the single CRC computation covering it.
  FoldPendingCrc();

  buffer_start_ = std::nullopt;
  buffer_size_ = 0;
  buffer_position_ = 0;

  size_t size = kFileBufferSize;
  if (file_position_ + size >= file_size_) {
    size = file_size_ - file_position_;
  }
  if (size == 0) return false;
  buffer_size_ = size;

  size_t offset = 0;
  while (size > 0) {
    auto got = read(fd_, buffer_.data() + offset, size);
    if (got == -1 && errno == EINTR) {
      continue;
    }

    if (got <= 0) {
      return false;
    }

    size -= got;
    offset += got;
  }

  buffer_start_ = file_position_;
  file_position_ += buffer_size_;

  return true;
}

std::unexpected<FileWriteError> NoSpaceHandling::Fail(std::string_view const operation,
                                                      std::filesystem::path const &path, int const error) {
  spdlog::error(
      "While trying to {} {} an error occurred: {} ({}). The file is incomplete and nothing more will be "
      "written to it.",
      operation,
      path,
      strerror(error),
      error);
  failed_ = true;
  return std::unexpected{FileWriteError::kNoSpace};
}

OutputFile::~OutputFile() {
  if (IsOpen()) Close();
}

OutputFile::OutputFile(OutputFile &&other) noexcept
    : fd_(other.fd_),
      buffer_position_(other.buffer_position_.load(std::memory_order_acquire)),
      written_since_last_sync_(other.written_since_last_sync_),
      no_space_(other.no_space_),
      buffer_(other.buffer_),
      path_(std::move(other.path_)) {
  other.fd_ = -1;
  other.written_since_last_sync_ = 0;
  other.no_space_.Reset();
  other.buffer_position_.store(0, std::memory_order_release);
}

OutputFile &OutputFile::operator=(OutputFile &&other) noexcept {
  if (IsOpen()) Close();

  fd_ = other.fd_;
  written_since_last_sync_ = other.written_since_last_sync_;
  path_ = std::move(other.path_);
  buffer_position_ = other.buffer_position_.load();
  buffer_ = other.buffer_;
  no_space_ = other.no_space_;

  other.fd_ = -1;
  other.written_since_last_sync_ = 0;
  other.no_space_.Reset();
  other.buffer_position_ = 0;

  return *this;
}

std::expected<void, FileWriteError> OutputFile::Open(const std::filesystem::path &path, Mode mode) {
  MG_ASSERT(!IsOpen(),
            "While trying to open {} for writing the database"
            " used a handle that already has {} opened in it!",
            path,
            path_);
  path_ = path;
  written_since_last_sync_ = 0;
  no_space_.Reset();

  int flags = O_WRONLY | O_CLOEXEC | O_CREAT;
  if (mode == Mode::APPEND_TO_EXISTING) flags |= O_APPEND;

  while (true) {
    // The permissions are set to ((rw-r-----) & ~umask)
    fd_ = open(path_.c_str(), flags, 0640);
    if (fd_ == -1 && errno == EINTR) {
      // The call was interrupted, try again...
      continue;
    }
    // All other possible errors are fatal errors and are handled in the
    // MG_ASSERT below.
    break;
  }

  if (fd_ == -1) {
    auto const error = errno;
    spdlog::error("While trying to open {} for writing an error occurred: {} ({})", path_, strerror(error), error);
    return std::unexpected{NoSpaceHandling::IsOutOfSpace(error) ? FileWriteError::kNoSpace : FileWriteError::kOther};
  }
  return {};
}

bool OutputFile::IsOpen() const { return fd_ != -1; }

const std::filesystem::path &OutputFile::path() const { return path_; }

std::expected<void, FileWriteError> OutputFile::Write(const uint8_t *data, size_t size) {
  std::unique_lock flush_guard(flush_lock_);
  MG_ASSERT(IsOpen(), "Trying to write to an unopened file!");
  if (no_space_.Failed()) return std::unexpected{FileWriteError::kNoSpace};
  auto const buffer_start = buffer_position_.load(std::memory_order_acquire);

  auto *write_ptr = buffer_.data() + buffer_start;
  auto buffer_remaining = kFileBufferSize - buffer_start;
  while (size > 0) {
    if (buffer_remaining == 0) {
      MG_ASSERT(IsOpen(), "Flushing an unopened file.");
      if (auto flushed = FlushBufferInternal(kFileBufferSize); !flushed) return flushed;
      buffer_remaining = kFileBufferSize;
      write_ptr = buffer_.data();
    }

    auto const amount_to_write = std::min(size, buffer_remaining);
    memcpy(write_ptr, data, amount_to_write);
    size -= amount_to_write;
    data += amount_to_write;
    write_ptr += amount_to_write;
    buffer_remaining -= amount_to_write;
    written_since_last_sync_ += amount_to_write;
  }
  buffer_position_.store(write_ptr - buffer_.data(), std::memory_order_release);
  return {};
}

std::expected<void, FileWriteError> OutputFile::Write(const char *data, size_t size) {
  return Write(reinterpret_cast<const uint8_t *>(data), size);
}

std::expected<void, FileWriteError> OutputFile::Write(const std::string_view data) {
  return Write(data.data(), data.size());
}

size_t OutputFile::SeekFile(const Position position, const ssize_t offset) {
  int whence = 0;
  switch (position) {
    case Position::SET:
      whence = SEEK_SET;
      break;
    case Position::RELATIVE_TO_CURRENT:
      whence = SEEK_CUR;
      break;
    case Position::RELATIVE_TO_END:
      whence = SEEK_END;
      break;
  }
  while (true) {
    auto pos = lseek(fd_, offset, whence);
    if (pos == -1 && errno == EINTR) {
      continue;
    }
    MG_ASSERT(
        pos >= 0, "While trying to set the position in {} an error occured: {} ({})", path_, strerror(errno), errno);
    return pos;
  }
}

size_t OutputFile::GetPosition() { return SetPosition(Position::RELATIVE_TO_CURRENT, 0); }

size_t OutputFile::SetPosition(Position position, ssize_t offset) {
  // A failed flush is remembered and reported by the next Write or Sync.
  std::ignore = FlushBuffer();
  return SeekFile(position, offset);
}

// logical constness
// NOLINTNEXTLINE (readability-make-member-function-const)
bool OutputFile::AcquireLock() {
  MG_ASSERT(IsOpen(), "Trying to acquire a write lock on an unopened file!");
  int ret = -1;
  while (true) {
    struct flock lock = {.l_type = F_WRLCK, .l_whence = SEEK_SET, .l_start = 0, .l_len = 0};
    ret = fcntl(fd_, F_SETLK, &lock);
    if (ret == -1 && errno == EINTR) {
      // The call was interrupted, try again...
      continue;
    } else {
      // All other possible errors are handled in the return below.
      break;
    }
  }
  return ret != -1;
}

auto OutputFile::AcquireLockWithTimeout(uint32_t data_dir_lock_acquisition_timeout_sec, uint16_t const sleep_time_ms)
    -> bool {
  if (data_dir_lock_acquisition_timeout_sec == 0) return AcquireLock();
  auto const start_time = std::chrono::steady_clock::now();
  auto const lock_file_timeout = std::chrono::seconds{data_dir_lock_acquisition_timeout_sec};
  while (true) {
    if (AcquireLock()) return true;
    if (std::chrono::steady_clock::now() - start_time > lock_file_timeout) {
      return false;
    }
    spdlog::trace("Failed to acquire lock on {}, retrying in {}ms...", path_, sleep_time_ms);
    std::this_thread::sleep_for(std::chrono::milliseconds(sleep_time_ms));
  }
  std::unreachable();
}

std::expected<void, FileWriteError> OutputFile::Sync() {
  if (auto flushed = FlushBuffer(); !flushed) return flushed;

  int ret = 0;
  while (true) {
    ret = fsync(fd_);
    if (ret == -1 && errno == EINTR) {
      // The call was interrupted, try again...
      continue;
    } else {
      // All other possible errors are fatal errors and are handled in the
      // MG_ASSERT below.
      break;
    }
  }

  if (ret == -1 && no_space_.Reports(errno)) return ReportNoSpace("sync", errno);

  // In this check we are extremely rigorous because any error except EINTR is
  // treated as a fatal error that will crash the database. The errors that will
  // mainly occur are EIO which indicates an I/O error on the physical device
  // and ENOSPC (documented only in new kernels) which indicates that the
  // physical device doesn't have any space left. If we don't succeed in
  // syncing pending data to the physical device there is no mechanism to
  // determine which parts of the `write` calls weren't synced. That is why
  // we call this a fatal error and we don't continue further.
  //
  // A good description of issues with `fsync` can be seen here:
  // https://stackoverflow.com/questions/42434872/writing-programs-to-cope-with-i-o-errors-causing-lost-writes-on-linux
  //
  // A discussion between PostgreSQL developers of what to do when `fsync`
  // fails can be seen here:
  // https://www.postgresql.org/message-id/flat/CAMsr%2BYE5Gs9iPqw2mQ6OHt1aC5Qk5EuBFCyG%2BvzHun1EqMxyQg%40mail.gmail.com#CAMsr+YE5Gs9iPqw2mQ6OHt1aC5Qk5EuBFCyG+vzHun1EqMxyQg@mail.gmail.com
  //
  // A brief of the `fsync` semantics can be seen here (part of the mailing list
  // discussion linked above):
  // https://www.postgresql.org/message-id/20180402185320.GM11627%40technoir
  //
  // The PostgreSQL developers decided to do the same thing (die) when such an
  // error occurs:
  // https://www.postgresql.org/message-id/20180427222842.in2e4mibx45zdth5@alap3.anarazel.de
  MG_ASSERT(ret == 0,
            "While trying to sync {}, an error occurred: {} ({}). Possibly {} "
            "bytes from previous write calls were lost.",
            path_,
            strerror(errno),
            errno,
            written_since_last_sync_);

  // Reset the counter.
  written_since_last_sync_ = 0;
  return {};
}

void OutputFile::DropCachedPages() const { WarnIfPagesKept(utils::DropCachedPages(fd_), path_); }

void OutputFile::Close() noexcept {
  // Running out of space here is logged by the flush itself; nothing more can be done about it while closing.
  std::ignore = FlushBuffer();

  int ret = 0;
  while (true) {
    ret = close(fd_);
    if (ret == -1 && errno == EINTR) {
      // The call was interrupted, try again...
      continue;
    } else {
      // All other possible errors are fatal errors and are handled in the
      // MG_ASSERT below.
      break;
    }
  }

  if (ret == -1 && no_space_.Reports(errno)) {
    spdlog::error("While trying to close {}, an error occurred: {} ({})", path_, strerror(errno), errno);
  } else {
    MG_ASSERT(ret == 0,
              "While trying to close {}, an error occurred: {} ({}). Possibly {} "
              "bytes from previous write calls were lost.",
              path_,
              strerror(errno),
              errno,
              written_since_last_sync_);
  }

  fd_ = -1;
  written_since_last_sync_ = 0;
  no_space_.Reset();
  buffer_position_.store(0, std::memory_order_release);
  path_ = "";
}

std::expected<void, FileWriteError> OutputFile::FlushBuffer() {
  MG_ASSERT(IsOpen(), "Flushing an unopened file.");

  std::unique_lock flush_guard(flush_lock_);
  return FlushBufferInternal();
}

std::expected<void, FileWriteError> OutputFile::FlushBufferInternal(size_t to_write) {
  if (no_space_.Failed()) return std::unexpected{FileWriteError::kNoSpace};
  // Doesn't update buffer_position_ to avoid using atomics
  auto *buffer = buffer_.data();
  while (to_write > 0) {
    auto written = write(fd_, buffer, to_write);
    if (written == -1 && errno == EINTR) {
      continue;
    }
    if (written == -1 && no_space_.Reports(errno)) {
      return ReportNoSpace("write to", errno);
    }

    MG_ASSERT(written > 0,
              "while trying to write to {} an error occurred: {} ({}). "
              "Possibly {} bytes of data were lost from this call and "
              "possibly {} bytes were lost from previous calls.",
              path_,
              strerror(errno),
              errno,
              buffer_position_,
              written_since_last_sync_);

    to_write -= written;
    buffer += written;
  }
  return {};
}

std::expected<void, FileWriteError> OutputFile::FlushBufferInternal() {
  auto to_write = buffer_position_.load(std::memory_order_acquire);
  MG_ASSERT(to_write <= kFileBufferSize,
            "While trying to write to {} more file was written to the "
            "buffer than the buffer has space!",
            path_);
  if (auto flushed = FlushBufferInternal(to_write); !flushed) return flushed;
  buffer_position_.store(0, std::memory_order_release);
  return {};
}

std::unexpected<FileWriteError> OutputFile::ReportNoSpace(std::string_view const operation, int const error) {
  buffer_position_.store(0, std::memory_order_release);
  return no_space_.Fail(operation, path_, error);
}

void OutputFile::DisableFlushing() { flush_lock_.lock_shared(); }

void OutputFile::EnableFlushing() { flush_lock_.unlock_shared(); }

std::pair<const uint8_t *, size_t> OutputFile::CurrentBuffer() const {
  return {buffer_.data(), buffer_position_.load(std::memory_order_acquire)};
}

size_t OutputFile::GetSize() {
  // There's an alternative way of fetching the files size using fstat.
  // lseek should be faster for smaller number of clients while fstat
  // should have an advantage for high number of clients.
  // The reason for this is the way those functions implement the
  // support for multi-threading. While lseek uses locks, fstat is lockfree.
  // For now, lseek should be good enough. If at any point this proves to
  // be a bottleneck, fstat should be considered.
  return SeekFile(Position::RELATIVE_TO_END, 0) + buffer_position_.load(std::memory_order_acquire);
}

void OutputFile::TryFlushing() {
  if (std::unique_lock guard(flush_lock_, std::try_to_lock); guard.owns_lock()) {
    // A failed flush is remembered and reported by the next Write or Sync.
    std::ignore = FlushBufferInternal();
  }
}

NonConcurrentOutputFile::~NonConcurrentOutputFile() {
  if (IsOpen()) Close();
}

std::expected<void, FileWriteError> NonConcurrentOutputFile::Open(const std::filesystem::path &path, Mode mode) {
  MG_ASSERT(!IsOpen(),
            "While trying to open {} for writing the database"
            " used a handle that already has {} opened in it!",
            path,
            path_);
  path_ = path;
  written_since_last_sync_ = 0;
  no_space_.Reset();
  RestartPacing(0);  // otherwise a reused handle carries the previous file's offset into this one

  int flags = O_WRONLY | O_CLOEXEC | O_CREAT;
  if (mode == Mode::APPEND_TO_EXISTING) flags |= O_APPEND;

  while (true) {
    // The permissions are set to ((rw-r-----) & ~umask)
    fd_ = open(path_.c_str(), flags, 0640);
    if (fd_ == -1 && errno == EINTR) {
      // The call was interrupted, try again...
      continue;
    } else {
      // All other possible errors are fatal errors and are handled in the
      // MG_ASSERT below.
      break;
    }
  }

  if (fd_ == -1) {
    auto const error = errno;
    spdlog::error("While trying to open {} for writing an error occurred: {} ({})", path_, strerror(error), error);
    return std::unexpected{NoSpaceHandling::IsOutOfSpace(error) ? FileWriteError::kNoSpace : FileWriteError::kOther};
  }
  return {};
}

bool NonConcurrentOutputFile::IsOpen() const { return fd_ != -1; }

const std::filesystem::path &NonConcurrentOutputFile::path() const { return path_; }

std::expected<void, FileWriteError> NonConcurrentOutputFile::Write(const uint8_t *data, size_t size) {
  if (no_space_.Failed()) return std::unexpected{FileWriteError::kNoSpace};
  auto const buffer_start = buffer_position_;

  auto *write_ptr = buffer_.data() + buffer_start;
  auto buffer_remaining = kFileBufferSize - buffer_start;
  while (size > 0) {
    if (buffer_remaining == 0) {
      MG_ASSERT(IsOpen(), "Flushing an unopened file.");
      if (auto flushed = FlushBufferInternal(kFileBufferSize); !flushed) return flushed;
      buffer_remaining = kFileBufferSize;
      write_ptr = buffer_.data();
    }

    auto const amount_to_write = std::min(size, buffer_remaining);
    memcpy(write_ptr, data, amount_to_write);
    size -= amount_to_write;
    data += amount_to_write;
    write_ptr += amount_to_write;
    buffer_remaining -= amount_to_write;
    written_since_last_sync_ += amount_to_write;
  }
  buffer_position_ = write_ptr - buffer_.data();
  return {};
}

std::expected<void, FileWriteError> NonConcurrentOutputFile::Write(const char *data, size_t size) {
  return Write(reinterpret_cast<const uint8_t *>(data), size);
}

std::expected<void, FileWriteError> NonConcurrentOutputFile::Write(const std::string_view data) {
  return Write(data.data(), data.size());
}

size_t NonConcurrentOutputFile::SeekFile(const Position position, const ssize_t offset) {
  int whence = 0;
  switch (position) {
    case Position::SET:
      whence = SEEK_SET;
      break;
    case Position::RELATIVE_TO_CURRENT:
      whence = SEEK_CUR;
      break;
    case Position::RELATIVE_TO_END:
      whence = SEEK_END;
      break;
  }
  while (true) {
    auto pos = lseek(fd_, offset, whence);
    if (pos == -1 && errno == EINTR) {
      continue;
    }
    MG_ASSERT(
        pos >= 0, "While trying to set the position in {} an error occured: {} ({})", path_, strerror(errno), errno);
    // A seek that does not move is not a move. Asking a file for its position is such a seek, and
    // the snapshot writer asks at every batch boundary, so treating it as one would abandon the
    // window in flight over and over: its bytes never handed to writeback, and the window before
    // it never disposed of.
    if (std::cmp_not_equal(pos, pacing_offset_)) RestartPacing(static_cast<size_t>(pos));
    return pos;
  }
}

size_t NonConcurrentOutputFile::GetPosition() { return SetPosition(Position::RELATIVE_TO_CURRENT, 0); }

size_t NonConcurrentOutputFile::SetPosition(Position position, ssize_t offset) {
  // A failed flush is remembered and reported by the next Write or Sync.
  std::ignore = FlushBuffer();
  return SeekFile(position, offset);
}

// NOLINTNEXTLINE (readability-make-member-function-const)
bool NonConcurrentOutputFile::AcquireLock() {
  MG_ASSERT(IsOpen(), "Trying to acquire a write lock on an unopened file!");
  int ret = -1;
  while (true) {
    struct flock lock;
    memset(&lock, 0, sizeof(lock));
    lock.l_type = F_WRLCK;
    lock.l_whence = SEEK_SET;
    lock.l_start = 0;
    lock.l_len = 0;
    ret = fcntl(fd_, F_SETLK, &lock);
    if (ret == -1 && errno == EINTR) {
      // The call was interrupted, try again...
      continue;
    } else {
      // All other possible errors are handled in the return below.
      break;
    }
  }
  return ret != -1;
}

std::expected<void, FileWriteError> NonConcurrentOutputFile::Sync() {
  if (auto flushed = FlushBuffer(); !flushed) return flushed;

  int ret = 0;
  while (true) {
    ret = fsync(fd_);
    if (ret == -1 && errno == EINTR) {
      // The call was interrupted, try again...
      continue;
    } else {
      // All other possible errors are fatal errors and are handled in the
      // MG_ASSERT below.
      break;
    }
  }

  if (ret == -1 && no_space_.Reports(errno)) return ReportNoSpace("sync", errno);

  // In this check we are extremely rigorous because any error except EINTR is
  // treated as a fatal error that will crash the database. The errors that will
  // mainly occur are EIO which indicates an I/O error on the physical device
  // and ENOSPC (documented only in new kernels) which indicates that the
  // physical device doesn't have any space left. If we don't succeed in
  // syncing pending data to the physical device there is no mechanism to
  // determine which parts of the `write` calls weren't synced. That is why
  // we call this a fatal error and we don't continue further.
  //
  // A good description of issues with `fsync` can be seen here:
  // https://stackoverflow.com/questions/42434872/writing-programs-to-cope-with-i-o-errors-causing-lost-writes-on-linux
  //
  // A discussion between PostgreSQL developers of what to do when `fsync`
  // fails can be seen here:
  // https://www.postgresql.org/message-id/flat/CAMsr%2BYE5Gs9iPqw2mQ6OHt1aC5Qk5EuBFCyG%2BvzHun1EqMxyQg%40mail.gmail.com#CAMsr+YE5Gs9iPqw2mQ6OHt1aC5Qk5EuBFCyG+vzHun1EqMxyQg@mail.gmail.com
  //
  // A brief of the `fsync` semantics can be seen here (part of the mailing list
  // discussion linked above):
  // https://www.postgresql.org/message-id/20180402185320.GM11627%40technoir
  //
  // The PostgreSQL developers decided to do the same thing (die) when such an
  // error occurs:
  // https://www.postgresql.org/message-id/20180427222842.in2e4mibx45zdth5@alap3.anarazel.de
  MG_ASSERT(ret == 0,
            "While trying to sync {}, an error occurred: {} ({}). Possibly {} "
            "bytes from previous write calls were lost.",
            path_,
            strerror(errno),
            errno,
            written_since_last_sync_);

  // Reset the counter.
  written_since_last_sync_ = 0;
  return {};
}

void NonConcurrentOutputFile::Close() noexcept {
  // Running out of space here is logged by the flush itself; nothing more can be done about it while closing.
  std::ignore = FlushBuffer();

  int ret = 0;
  while (true) {
    ret = close(fd_);
    if (ret == -1 && errno == EINTR) {
      // The call was interrupted, try again...
      continue;
    } else {
      // All other possible errors are fatal errors and are handled in the
      // MG_ASSERT below.
      break;
    }
  }

  if (ret == -1 && no_space_.Reports(errno)) {
    spdlog::error("While trying to close {}, an error occurred: {} ({})", path_, strerror(errno), errno);
  } else {
    MG_ASSERT(ret == 0,
              "While trying to close {}, an error occurred: {} ({}). Possibly {} "
              "bytes from previous write calls were lost.",
              path_,
              strerror(errno),
              errno,
              written_since_last_sync_);
  }

  fd_ = -1;
  written_since_last_sync_ = 0;
  no_space_.Reset();
  buffer_position_ = 0;
  path_ = "";
}

std::expected<void, FileWriteError> NonConcurrentOutputFile::FlushBuffer() {
  MG_ASSERT(IsOpen(), "Flushing an unopened file.");

  return FlushBufferInternal();
}

std::expected<void, FileWriteError> NonConcurrentOutputFile::FlushBufferInternal(size_t to_write) {
  if (no_space_.Failed()) return std::unexpected{FileWriteError::kNoSpace};
  auto *buffer = buffer_.data();
  auto const flushed = to_write;
  while (to_write > 0) {
    auto written = write(fd_, buffer, to_write);
    if (written == -1 && errno == EINTR) {
      continue;
    }
    if (written == -1 && no_space_.Reports(errno)) {
      return ReportNoSpace("write to", errno);
    }

    MG_ASSERT(written > 0,
              "while trying to write to {} an error occurred: {} ({}). "
              "Possibly {} bytes of data were lost from this call and "
              "possibly {} bytes were lost from previous calls.",
              path_,
              strerror(errno),
              errno,
              buffer_position_,
              written_since_last_sync_);

    to_write -= written;
    buffer += written;
  }

  return PaceWriteback(flushed);
}

void NonConcurrentOutputFile::EnableWritebackPacing(size_t window_bytes, PageCachePolicy completed_window) {
  pacing_window_ = window_bytes;
  pacing_completed_window_ = completed_window;
  pacing_windows_completed_ = 0;
  RestartPacing(0);
}

void NonConcurrentOutputFile::RestartPacing(size_t offset) {
  pacing_offset_ = offset;
  pacing_pending_start_ = offset;
  pacing_prev_start_ = 0;
  pacing_prev_len_ = 0;
}

void NonConcurrentOutputFile::DropCachedPages() {
  WarnIfPagesKept(utils::DropCachedPages(fd_), path_);
  // The windows in flight describe ranges that are no longer cached, so nothing is owed on them.
  RestartPacing(pacing_offset_);
}

std::expected<uint64_t, FileWriteError> NonConcurrentOutputFile::AppendFrom(int src_fd, uint64_t size) {
  // Whatever is buffered belongs in front of the copied bytes.
  if (auto flushed = FlushBuffer(); !flushed) return std::unexpected{flushed.error()};

  uint64_t copied = 0;
  off_t src_offset = 0;
  while (copied < size) {
    // Copied a buffer at a time rather than in one call, so that pacing sees the same granularity
    // of output here as it does from the buffered path. Handed a whole file at once it would treat
    // that file as a single window and bound nothing.
    auto const chunk = std::min<uint64_t>(size - copied, kFileBufferSize);
    auto const sent = ::sendfile(fd_, src_fd, &src_offset, chunk);
    if (sent == -1) {
      if (errno == EINTR) continue;
      if (no_space_.Reports(errno)) return ReportNoSpace("append to", errno);
      return std::unexpected{FileWriteError::kOther};
    }
    if (sent == 0) break;  // the source ended early
    copied += static_cast<uint64_t>(sent);
    if (auto paced = PaceWriteback(static_cast<size_t>(sent)); !paced) return std::unexpected{paced.error()};
  }
  return copied;
}

std::expected<void, FileWriteError> NonConcurrentOutputFile::PaceWriteback(size_t bytes) {
  if (pacing_window_ == 0) return {};
  pacing_offset_ += bytes;

  auto const pending_len = pacing_offset_ - pacing_pending_start_;
  if (pending_len < pacing_window_) return {};

  // What a failed `sync_file_range` means. EIO and ENOSPC are the same class of failure that makes
  // a failed `fsync` fatal in this file, and they must not be swallowed: Linux reports a given
  // writeback error to an open file once, so a pacing call that consumes one and drops it leaves
  // the later `fsync` in `Sync` free to report success for data that never reached the disk. Every
  // other failure says pacing does not apply to this descriptor rather than that anything is wrong
  // with the data; the file is written exactly as it was before pacing, so pacing turns itself off
  // and the file carries on. A descriptor pacing cannot work on will not become one.
  //
  // A file that reports running out of space instead of crashing reports it here too, and it must:
  // on filesystems with delayed allocation a full disk often surfaces only at writeback.
  //
  // Returns whether pacing is still on. Retrying the whole range after EINTR is what `Sync` does
  // with `fsync`, and is safe because handing the same range over again asks for the same work.
  auto const sync_range = [this](
                              uint64_t start, uint64_t len, unsigned int flags) -> std::expected<bool, FileWriteError> {
    while (::sync_file_range(fd_, static_cast<off64_t>(start), static_cast<off64_t>(len), flags) != 0) {
      auto const err = errno;
      if (err == EINTR) continue;
      if (no_space_.Reports(err)) {
        pacing_window_ = 0;
        return ReportNoSpace("wait for writeback of", err);
      }
      MG_ASSERT(err != EIO && err != ENOSPC,
                "While waiting for writeback of {} an error occurred: {} ({}). Data already written to this "
                "file may not have reached the physical device, and no later fsync will report it.",
                path_,
                strerror(err),
                err);
      // A closed descriptor is this class losing track of its own file, which no filesystem can
      // cause and disabling pacing would hide.
      DMG_ASSERT(err != EBADF, "Writeback pacing for {} was given a closed descriptor.", path_);
      spdlog::warn(
          "Disabling writeback pacing for {}: sync_file_range failed with {} ({}).", path_, strerror(err), err);
      pacing_window_ = 0;
      return false;
    }
    return true;
  };

  // Two windows are in flight: the one just completed is handed to writeback, and the one handed
  // over previously is waited for and then disposed of. Dropping has to come after the pages are
  // clean, because POSIX_FADV_DONTNEED silently does nothing to a dirty page; that is what the
  // WAIT_BEFORE on the older window buys.
  //
  // The WRITE-only call is asynchronous in intent, but the kernel may still block it once the range
  // exceeds the device's request queue. That is the trade pacing exists to make: this writer waits
  // instead of every writer on the machine waiting at `dirty_ratio`.
  auto const written = sync_range(pacing_pending_start_, pending_len, SYNC_FILE_RANGE_WRITE);
  if (!written) return std::unexpected{written.error()};
  if (!*written) return {};
  ++pacing_windows_completed_;

  if (pacing_prev_len_ != 0) {
    auto const waited = sync_range(pacing_prev_start_, pacing_prev_len_, SYNC_FILE_RANGE_WAIT_BEFORE);
    if (!waited) return std::unexpected{waited.error()};
    if (!*waited) return {};
    if (pacing_completed_window_ == PageCachePolicy::kDrop) {
      ::posix_fadvise(
          fd_, static_cast<off_t>(pacing_prev_start_), static_cast<off_t>(pacing_prev_len_), POSIX_FADV_DONTNEED);
    }
  }

  pacing_prev_start_ = pacing_pending_start_;
  pacing_prev_len_ = pending_len;
  pacing_pending_start_ = pacing_offset_;
  return {};
}

std::expected<void, FileWriteError> NonConcurrentOutputFile::FlushBufferInternal() {
  auto to_write = buffer_position_;
  MG_ASSERT(to_write <= kFileBufferSize,
            "While trying to write to {} more file was written to the "
            "buffer than the buffer has space!",
            path_);
  if (auto flushed = FlushBufferInternal(to_write); !flushed) return flushed;
  buffer_position_ = 0;
  return {};
}

std::unexpected<FileWriteError> NonConcurrentOutputFile::ReportNoSpace(std::string_view const operation,
                                                                       int const error) {
  buffer_position_ = 0;
  return no_space_.Fail(operation, path_, error);
}

std::pair<const uint8_t *, size_t> NonConcurrentOutputFile::CurrentBuffer() const {
  return {buffer_.data(), buffer_position_};
}

size_t NonConcurrentOutputFile::GetSize() {
  // There's an alternative way of fetching the files size using fstat.
  // lseek should be faster for smaller number of clients while fstat
  // should have an advantage for high number of clients.
  // The reason for this is the way those functions implement the
  // support for multi-threading. While lseek uses locks, fstat is lockfree.
  // For now, lseek should be good enough. If at any point this proves to
  // be a bottleneck, fstat should be considered.
  return SeekFile(Position::RELATIVE_TO_END, 0) + buffer_position_;
}
#ifdef MG_ENTERPRISE

std::expected<void, std::string> SyncDirectory(const std::filesystem::path &dir) {
  const int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd < 0) {
    return std::unexpected("cannot open directory '" + dir.string() + "': " + std::strerror(errno));
  }
  int rc = 0;
  do {
    rc = ::fsync(fd);
  } while (rc != 0 && errno == EINTR);
  const int fsync_errno = errno;
  ::close(fd);  // a close failure after a successful fsync loses nothing
  if (rc != 0) {
    return std::unexpected("cannot fsync directory '" + dir.string() + "': " + std::strerror(fsync_errno));
  }
  return {};
}
#endif

}  // namespace memgraph::utils
