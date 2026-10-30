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

/**
 * @file
 *
 * This file contains utilities for operations with files.
 * `InputFile` and `OutputFile` classes are provided which emulate a `fstream`.
 */
#pragma once

#include <unistd.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <expected>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "utils/crc_accumulator.hpp"
#include "utils/rw_spin_lock.hpp"

namespace memgraph::utils {

/// What an output file does when its device runs out of space or quota.
enum class OnNoSpace : uint8_t {
  kCrash,        ///< Like on every other write error.
  kReportError,  ///< For files that are deleted rather than trusted when writing them fails.
};

/// Why writing to an output file failed.
enum class FileWriteError : uint8_t {
  kNoSpace,  ///< Out of space or quota. Writes report it only on files opened with `OnNoSpace::kReportError`.
  kOther,    ///< Any other failure. `AppendFrom` leaves `errno` for the caller.
};

constexpr std::string_view FileWriteErrorToString(FileWriteError const error) {
  switch (error) {
    case FileWriteError::kNoSpace:
      return "no space left on device";
    case FileWriteError::kOther:
      return "write failed";
  }
  return "unknown error";
}

/// An output file's `OnNoSpace` policy and whether writing it has already run out of space. Shared by
/// the output files, which differ only in how they drop their buffer once it has.
class NoSpaceHandling {
 public:
  NoSpaceHandling() = default;

  explicit NoSpaceHandling(OnNoSpace on_no_space) noexcept : on_no_space_{on_no_space} {}

  static bool IsOutOfSpace(int error) { return error == ENOSPC || error == EDQUOT; }

  /// Whether a call that failed with `error` is reported instead of crashing.
  bool Reports(int error) const { return on_no_space_ == OnNoSpace::kReportError && IsOutOfSpace(error); }

  /// Set once writing ran out of space; every later write and sync then fails without touching the file.
  bool Failed() const { return failed_; }

  void Reset() { failed_ = false; }

  /// Logs that `operation` on `path` failed with `error` and marks the file failed.
  std::unexpected<FileWriteError> Fail(std::string_view operation, std::filesystem::path const &path, int error);

 private:
  OnNoSpace on_no_space_{OnNoSpace::kCrash};
  bool failed_{false};
};

using FileUniquePtr = std::unique_ptr<FILE, decltype(&std::fclose)>;

/// Get the path of the current executable.
///
/// @throw std::filesystem::filesystem_error
/// @throw std::bad_alloc
std::filesystem::path GetExecutablePath();

/// Reads all lines from the file specified by path. If the file doesn't exist
/// or there is an access error the function returns an empty list.
std::vector<std::string> ReadLines(const std::filesystem::path &path) noexcept;

/// Ensures that the given directory either exists after this call. If the
/// directory didn't exist prior to the call it is created, if it existed prior
/// to the call it is left as is.
bool EnsureDir(const std::filesystem::path &dir) noexcept;

/// Calls `EnsureDir` and terminates the program if the call failed. It prints
/// an error message for which directory the ensuring failed.
void EnsureDirOrDie(const std::filesystem::path &dir);

/// Returns a boolean indicating whether the directory exists.
bool DirExists(const std::filesystem::path &dir);

/// Deletes everything from the given directory including the directory.
bool DeleteDir(const std::filesystem::path &dir) noexcept;

auto GetFilesFromDir(std::filesystem::path const &dir) -> std::vector<std::filesystem::path>;

/// Deletes just the specified file. Symlinks are not followed.
bool DeleteFile(const std::filesystem::path &file) noexcept;

/// Copies the file from `src` to `dst`.
bool CopyFile(const std::filesystem::path &src, const std::filesystem::path &dst) noexcept;

/// Renames the path from `src` to `dst`. If the `dst` contains directories that
/// don't exist, the renaming fails. Symlinks are not followed.
bool RenamePath(const std::filesystem::path &src, const std::filesystem::path &dst);

/// Checks if process has read access to the file.
bool HasReadAccess(const std::filesystem::path &path);

/// Looks for the program `name` in each directory of `search_path`, a colon-separated list such as $PATH, and returns
/// the first regular file this process may execute. Empty entries are skipped rather than taken to mean the current
/// directory, and a `name` containing '/' is never found.
///
/// @throw std::bad_alloc
std::optional<std::filesystem::path> FindExecutableInPath(std::string_view name, std::string_view search_path);

/// Buffer size used for `InputFile` and `OutputFile` implementations. Using
/// system calls is very expensive and we can't afford to call either `read` or
/// `write` for each of our (very small) logical reads/writes. Because of that,
/// `read` or `write` is only called when the buffer is full and/or needs
/// emptying.
inline constexpr size_t kFileBufferSize = 262'144;

/// What should happen to a file's pages in the operating system's page cache once we are done with
/// them.
///
/// `kDrop` suits output nothing will read again, which stops a large finished file competing for
/// memory with the working set. `kKeep` suits a file about to be read back, where dropping only
/// means fetching the same bytes off the device again; clean pages cost a reader nothing to
/// reclaim, so keeping them does not recreate the memory pressure dropping exists to relieve.
enum class PageCachePolicy : uint8_t { kKeep, kDrop };

/// Drop `fd`'s pages from the page cache, best effort. Returns the error number POSIX_FADV_DONTNEED
/// answered with, zero when the advice was accepted.
///
/// Only clean pages go: POSIX_FADV_DONTNEED silently skips dirty ones, so call this after a sync,
/// and only when the file is not about to be read back. Advisory, and it reports a refusal by
/// returning an error number rather than by setting errno. A refusal leaves the pages where they
/// are, so a caller has nothing to undo; what it loses is the memory the call was asking back.
///
/// Acceptance is not eviction. A filesystem that keeps the file in memory whatever it is told,
/// tmpfs among them, answers zero and keeps every page.
[[nodiscard]] int DropCachedPages(int fd);

/// This class implements a file handler that is used to read binary files. It
/// was developed because the C++ standard library has an awful API and makes
/// handling of binary data extremely tedious.
///
/// This class *isn't* thread safe. It is implemented as a wrapper around low
/// level system calls used for file manipulation.
class InputFile {
 public:
  enum class Position : uint8_t {
    SET,
    RELATIVE_TO_CURRENT,
    RELATIVE_TO_END,
  };

  InputFile() = default;
  ~InputFile();

  InputFile(const InputFile &) = delete;
  InputFile &operator=(const InputFile &) = delete;

  InputFile(InputFile &&other) noexcept;
  InputFile &operator=(InputFile &&other) noexcept;

  /// This method opens the file used for reading. If the file can't be opened
  /// or doesn't exist it returns `false`.
  bool Open(const std::filesystem::path &path);

  /// Returns a boolean indicating whether a file is opened.
  bool IsOpen() const;

  /// Returns the path to the currently opened file. If a file isn't opened the
  /// path is empty.
  const std::filesystem::path &path() const;

  /// Reads `size` bytes from the file into the memory pointed by `data` and
  /// returns a boolean indicating whether the read succeeded. Reading the file
  /// changes the current position in the file.
  bool Read(uint8_t *data, size_t size);

  /// Peeks `size` bytes from the file into the memory pointed by `data` and
  /// returns a boolean indicating whether the peek succeeded. Peeking the file
  /// doesn't change the current position in the file.
  bool Peek(uint8_t *data, size_t size);

  /// This method gets the size of the file.
  size_t GetSize() const;

  /// This method gets the current absolute position in the file.
  size_t GetPosition();

  /// This method sets the current position in the file and returns the absolute
  /// set position in the file. The position is set to `offset` with the
  /// starting point taken from `position`. On failure it returns
  /// `std::nullopt`.
  std::optional<size_t> SetPosition(Position position, ssize_t offset);

  /// Closes the currently opened file. On failure it crashes the program.
  void Close() noexcept;

  /// See `utils::DropCachedPages`. Reading leaves clean pages behind, so no sync is needed first.
  /// A refusal is logged and otherwise passes.
  void DropCachedPages() const;

  /// Restarts CRC accumulation from the current position.
  void ResetCrc();

  /// Returns the CRC-32 of all bytes consumed via `Read` since the last `ResetCrc` (or `Open`). Bytes skipped over
  /// with `SetPosition` are not included; bytes inspected with `Peek` enter the CRC only once they are `Read`.
  /// Accumulation is folded lazily at internal buffer granularity, so this is much cheaper than folding every `Read`.
  auto CrcValue() -> uint32_t;

 private:
  bool LoadBuffer();

  // Folds the consumed-but-not-yet-folded byte range of the current buffer into the CRC. Must be called before the
  // buffer is discarded (reload or seek), since the pending bytes are only available there.
  void FoldPendingCrc();

  int fd_{-1};
  std::filesystem::path path_;
  size_t file_size_{0};
  size_t file_position_{0};

  std::array<uint8_t, kFileBufferSize> buffer_;  // intentionally uninitialized for performance
  std::optional<size_t> buffer_start_;
  size_t buffer_size_{0};
  size_t buffer_position_{0};

  CrcAccumulator crc_acc_;
  // Absolute file offset up to which consumed bytes have been folded into `crc_acc_`. Invariant: it either equals the
  // current position (nothing pending) or lies within the current buffer, at or before the current position.
  size_t crc_fold_position_{0};
};

/// This class implements a file handler that is used for mission critical files
/// that need to be written and synced to permanent storage. Typical usage for
/// this class is in implementation of write-ahead logging or anything similar
/// that requires that data that is written *must* be stored in permanent
/// storage.
///
/// If any of the methods fails with a critical error *they will crash* the
/// whole program. The reasoning is that if you have some data that is mission
/// critical to be written to permanent storage and you fail in doing so you
/// aren't safe to continue your operation. The errors that can occur are mainly
/// EIO (unrecoverable underlying storage error) or ENOSPC (the underlying
/// storage has no more space).
///
/// The typical usage for this class when writing data to the file is that you
/// call `Write` as many times as necessary to write one logical part of your
/// data and only then you call `Sync`. For the write-ahead log example that
/// would mean that you call `Write` until you write a whole single state delta
/// and only after that you call `Sync` to ensure that the whole delta was
/// written to permanent storage.
///
/// This class *isn't* thread safe. It is implemented as a wrapper around low
/// level system calls used for file manipulation. It allows concurrent
/// READING of the file that is being written. To read the file, disable the
/// flushing of the internal buffer using `DisableFlushing`. Don't forget to
/// enable flushing again after you're done with reading using the
/// 'EnableFlushing' method! The buffer is then flushed by the next write.
class OutputFile {
 public:
  enum class Mode : uint8_t {
    OVERWRITE_EXISTING,
    APPEND_TO_EXISTING,
  };

  enum class Position : uint8_t {
    SET,
    RELATIVE_TO_CURRENT,
    RELATIVE_TO_END,
  };

  OutputFile() = default;

  explicit OutputFile(OnNoSpace on_no_space) noexcept : no_space_{on_no_space} {}

  ~OutputFile();

  OutputFile(const OutputFile &) = delete;
  OutputFile &operator=(const OutputFile &) = delete;

  OutputFile(OutputFile &&other) noexcept;
  OutputFile &operator=(OutputFile &&other) noexcept;

  /// This method opens a new file used for writing. If the file doesn't exist
  /// it is created. The `mode` flags controls whether data is appended to the
  /// file or the file is wiped on first write. Files are created with a
  /// restrictive permission mask (0640). On failure it returns why, after logging it.
  std::expected<void, FileWriteError> Open(const std::filesystem::path &path, Mode mode);

  /// Returns a boolean indicating whether a file is opened.
  bool IsOpen() const;

  /// Returns the path to the currently opened file. If a file isn't opened the
  /// path is empty.
  const std::filesystem::path &path() const;

  /// Writes data to the currently opened file. Running out of space is reported per the
  /// `OnNoSpace` policy; any other failure and misuse crash the program.
  std::expected<void, FileWriteError> Write(const uint8_t *data, size_t size);
  std::expected<void, FileWriteError> Write(const char *data, size_t size);
  std::expected<void, FileWriteError> Write(std::string_view data);

  /// This method gets the current absolute position in the file. On failure and
  /// misuse it crashes the program.
  size_t GetPosition();

  /// This method sets the current position in the file and returns the absolute
  /// set position in the file. The position is set to `offset` with the
  /// starting point taken from `position`. On failure and misuse it crashes the
  /// program.
  size_t SetPosition(Position position, ssize_t offset);

  /// This function tries to acquire a POSIX write lock on the file. The
  /// acquired lock is valid during the whole lifetime of the process and can't
  /// be acquired again. The function returns `true` if the lock was required
  /// successfully, `false` is returned otherwise. On misuse it crashes the
  /// program.
  bool AcquireLock();

  /// Does exactly the same as AcquireLock() function but additionally waits for maximum of
  /// FLAGS_data_dir_lock_acquisition_timeout_sec before returning false. Used when it's possible
  /// that some other process cannot immediately release the lock but will do in a brief time window so it
  /// pays off for us to wait
  auto AcquireLockWithTimeout(uint32_t data_dir_lock_acquisition_timeout_sec, uint16_t sleep_time_ms = 250) -> bool;

  /// Syncs currently pending data to the currently opened file. Running out of space, now or in an
  /// earlier write, is reported per the `OnNoSpace` policy; any other failure and misuse crash the
  /// program.
  std::expected<void, FileWriteError> Sync();

  /// Whether writing has run out of space since the file was opened, so a long write can stop early
  /// instead of finding out at `Sync`.
  bool WriteFailed() const { return no_space_.Failed(); }

  /// See `utils::DropCachedPages`. A refusal is logged and otherwise passes.
  void DropCachedPages() const;

  /// Closes the currently opened file. It doesn't perform a `Sync` on the
  /// file. On failure and misuse it crashes the program.
  void Close() noexcept;

  /// Disable flushing of the internal buffer.
  void DisableFlushing();

  /// Enable flushing of the internal buffer. The buffer is not flushed here
  /// but by the next write: another thread may be waiting to close the file
  /// and may do so the moment flushing is enabled, so nothing touches the
  /// file after the flush lock is released.
  void EnableFlushing();

  /// Try flushing the internal buffer.
  void TryFlushing();

  /// Get the internal buffer with its current size.
  std::pair<const uint8_t *, size_t> CurrentBuffer() const;

  /// Get the size of the file.
  size_t GetSize();

  /// Get the POSIX file handle
  auto fd() const { return fd_; }

 private:
  std::expected<void, FileWriteError> FlushBuffer();
  std::expected<void, FileWriteError> FlushBufferInternal();
  std::expected<void, FileWriteError> FlushBufferInternal(size_t to_write);
  // Marks the file failed and drops its buffer. `OnNoSpace::kReportError` is for a single writer: the
  // failed flag is set and read only by the thread writing the file, sometimes without `flush_lock_`
  // (from `Sync`). Other threads may still read the buffer, since `buffer_position_` is atomic.
  std::unexpected<FileWriteError> ReportNoSpace(std::string_view operation, int error);

  // Runs without `flush_lock_`, unlike the flush path. Any per-file state touched by both would
  // race, which is why writeback pacing is offered on `NonConcurrentOutputFile` and not here.
  size_t SeekFile(Position position, ssize_t offset);

  // put flush lock on its own cacheline
  alignas(64) utils::RWSpinLock flush_lock_;

  // ensure the rest start on a new cacheline
  alignas(64) int fd_{-1};
  std::atomic<size_t> buffer_position_{0};
  size_t written_since_last_sync_{0};
  // Cleared by Open and Close; a move hands it to the new owner and clears it on the moved-from file.
  NoSpaceHandling no_space_;
  std::array<uint8_t, kFileBufferSize> buffer_;  // intentionally uninitialized for performance

  // Path should be cold data
  std::filesystem::path path_;
};

// Like OutputFile but without concurrent access to its buffer
class NonConcurrentOutputFile {
 public:
  enum class Mode : uint8_t {
    OVERWRITE_EXISTING,
    APPEND_TO_EXISTING,
  };

  enum class Position : uint8_t {
    SET,
    RELATIVE_TO_CURRENT,
    RELATIVE_TO_END,
  };

  NonConcurrentOutputFile() = default;

  explicit NonConcurrentOutputFile(OnNoSpace on_no_space) noexcept : no_space_{on_no_space} {}

  ~NonConcurrentOutputFile();

  NonConcurrentOutputFile(const NonConcurrentOutputFile &) = delete;
  NonConcurrentOutputFile &operator=(const NonConcurrentOutputFile &) = delete;

  NonConcurrentOutputFile(NonConcurrentOutputFile &&) = delete;
  NonConcurrentOutputFile &operator=(NonConcurrentOutputFile &&) = delete;

  /// This method opens a new file used for writing. If the file doesn't exist
  /// it is created. The `mode` flags controls whether data is appended to the
  /// file or the file is wiped on first write. Files are created with a
  /// restrictive permission mask (0640). On failure it returns why, after logging it.
  std::expected<void, FileWriteError> Open(const std::filesystem::path &path, Mode mode);

  /// Returns a boolean indicating whether a file is opened.
  bool IsOpen() const;

  /// Returns the path to the currently opened file. If a file isn't opened the
  /// path is empty.
  const std::filesystem::path &path() const;

  /// Writes data to the currently opened file. Running out of space is reported per the
  /// `OnNoSpace` policy; any other failure and misuse crash the program.
  std::expected<void, FileWriteError> Write(const uint8_t *data, size_t size);
  std::expected<void, FileWriteError> Write(const char *data, size_t size);
  std::expected<void, FileWriteError> Write(std::string_view data);

  /// This method gets the current absolute position in the file. On failure and
  /// misuse it crashes the program.
  size_t GetPosition();

  /// This method sets the current position in the file and returns the absolute
  /// set position in the file. The position is set to `offset` with the
  /// starting point taken from `position`. On failure and misuse it crashes the
  /// program.
  size_t SetPosition(Position position, ssize_t offset);

  /// This function tries to acquire a POSIX write lock on the file. The
  /// acquired lock is valid during the whole lifetime of the process and can't
  /// be acquired again. The function returns `true` if the lock was required
  /// successfully, `false` is returned otherwise. On misuse it crashes the
  /// program.
  bool AcquireLock();

  /// Syncs currently pending data to the currently opened file. Running out of space, now or in an
  /// earlier write, is reported per the `OnNoSpace` policy; any other failure and misuse crash the
  /// program.
  std::expected<void, FileWriteError> Sync();

  /// Whether writing has run out of space since the file was opened, so a long write can stop early
  /// instead of finding out at `Sync`.
  bool WriteFailed() const { return no_space_.Failed(); }

  /// Bound the dirty page cache this file is allowed to accumulate, in `window_bytes` at a time.
  ///
  /// A multi-gigabyte streaming write otherwise fills the page cache with its own dirty pages until
  /// the kernel throttles *every* writer on the machine at `dirty_ratio`, and evicts the working
  /// set on the way out. Each window is handed to writeback as it is produced and then treated
  /// according to `completed_window`, so the dirty footprint stays at about two windows however
  /// large the file grows.
  ///
  /// Opt-in, and `window_bytes == 0` opts back out, because it is the wrong trade for a small
  /// latency-sensitive file: it gives up a little throughput here so this file stops disturbing
  /// everything else. Enabling restarts pacing from offset 0, so a reused handle cannot carry a
  /// stale offset into a new file.
  void EnableWritebackPacing(size_t window_bytes, PageCachePolicy completed_window = PageCachePolicy::kDrop);

  /// See `utils::DropCachedPages`. Independent of pacing, and honoured either way: bounding the
  /// dirty footprint while writing and disposing of the finished file are separate decisions.
  ///
  /// On a paced file one call also collects what the windows could not: the final partial window,
  /// the window whose drop was scheduled for a boundary that never came, the windows abandoned by
  /// each seek, and the pages the writer went back to patch after their region had been dropped.
  ///
  /// A refusal is logged and otherwise passes.
  void DropCachedPages();

  /// Appends up to `size` bytes from the start of `src_fd` to this file, copying within the kernel.
  ///
  /// Returns the number of bytes appended, which is short of `size` only if `src_fd` ends early,
  /// or the reason the copy failed. For `kOther`, `errno` is left for the caller to report against
  /// a path it knows and this does not.
  ///
  /// Anything buffered is flushed first, so it lands in front of the copied bytes.
  [[nodiscard]] std::expected<uint64_t, FileWriteError> AppendFrom(int src_fd, uint64_t size);

  /// Where writeback pacing believes the file position is. Test-only: pacing is advisory
  /// throughout, so this is the only thing separating pacing that works from pacing that stopped.
  size_t PacingOffset() const { return pacing_offset_; }

  /// Windows handed to writeback since pacing was enabled. Test-only, for the same reason: what
  /// the page cache holds afterwards is the kernel's decision, this is what pacing did.
  size_t PacingWindowsCompleted() const { return pacing_windows_completed_; }

  /// Closes the currently opened file. It doesn't perform a `Sync` on the
  /// file. On failure and misuse it crashes the program.
  void Close() noexcept;

  /// Get the internal buffer with its current size.
  std::pair<const uint8_t *, size_t> CurrentBuffer() const;

  /// Get the size of the file.
  size_t GetSize();

 private:
  std::expected<void, FileWriteError> FlushBuffer();
  std::expected<void, FileWriteError> FlushBufferInternal();
  std::expected<void, FileWriteError> FlushBufferInternal(size_t to_write);
  // Marks the file failed and drops its buffer.
  std::unexpected<FileWriteError> ReportNoSpace(std::string_view operation, int error);

  size_t SeekFile(Position position, ssize_t offset);

  // Hand the window `bytes` just completed to writeback and dispose of the one before it. Call
  // after every successful write to the descriptor, whatever route those bytes took. Running out of
  // space during writeback is reported per the `OnNoSpace` policy.
  std::expected<void, FileWriteError> PaceWriteback(size_t bytes);

  // Abandon the windows in flight and treat `offset` as the current file position. Pacing knows
  // where it is by counting bytes written, which is the file offset only while the file is
  // append-only. The snapshot writer is not: it seeks back to patch batch sizes and the offset
  // table, and without this the windows would silently address the wrong ranges from the first
  // seek onwards. That is harmless to the data, since both syscalls are advisory, but pacing would
  // stop doing anything useful. Leaves the configuration alone; only the progress is reset.
  void RestartPacing(size_t offset);

  int fd_{-1};
  size_t buffer_position_{0};
  size_t written_since_last_sync_{0};
  // Cleared by Open and Close.
  NoSpaceHandling no_space_;

  // Writeback pacing; see `EnableWritebackPacing`. A zero window means pacing is off, whether
  // because it was never enabled or because a `sync_file_range` failure turned it off.
  size_t pacing_window_{0};
  PageCachePolicy pacing_completed_window_{PageCachePolicy::kDrop};
  size_t pacing_offset_{0};         // bytes written to the file so far
  size_t pacing_pending_start_{0};  // start of the window not yet handed to writeback
  size_t pacing_prev_start_{0};     // window handed to writeback, not yet disposed of
  size_t pacing_prev_len_{0};
  size_t pacing_windows_completed_{0};

  std::array<uint8_t, kFileBufferSize> buffer_;  // intentionally uninitialized for performance

  // Path should be cold data
  std::filesystem::path path_;
};
#ifdef MG_ENTERPRISE

/// Flushes the directory entry changes (create, rename, unlink) of `dir` to disk.
/// @return an error message (including strerror) if the directory cannot be opened or fsynced
std::expected<void, std::string> SyncDirectory(const std::filesystem::path &dir);
#endif

}  // namespace memgraph::utils
