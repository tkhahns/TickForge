// Append-only, memory-mapped, column-oriented tick store.
//
// One directory per session and one flat binary file per column, native
// little-endian and fixed width, plus `_rows` holding the committed row count:
//
//   ticks/2026-11-11/ts.u64  locate.u16  type.u8  side.u8  price.u32  qty.u32  _rows
//
//   append   a store into a MAP_SHARED mapping: no write() call per row
//   growth   a chunk at a time: ftruncate, map the next chunk, then
//            msync(MS_ASYNC) and unmap the finished one, so mapped memory
//            stays bounded however long the session runs
//   commit   write the row count to `_rows` after the columns. Readers trust
//            only rows below it, so they can read while the writer appends
//
// Call it from a writer thread fed by its own SPSC queue, never from the book
// thread: a page-cache stall here must not back up into the feed path.
#pragma once
#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include "book.hpp"

namespace tf {

template <class T>
class Column {
 public:
  explicit Column(const std::string& path, size_t chunk_rows = size_t(1) << 20)
      : chunk_rows_(chunk_rows), chunk_bytes_(chunk_rows * sizeof(T)) {
    fd_ = ::open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd_ < 0) throw std::runtime_error("open " + path + ": " + std::strerror(errno));
    map_next();
  }
  Column(const Column&) = delete;
  Column& operator=(const Column&) = delete;
  ~Column() { close(); }

  void push(T v) noexcept {
    if (i_ == chunk_rows_) [[unlikely]] map_next();
    cur_[i_++] = v;
    ++rows_;
  }
  uint64_t rows() const noexcept { return rows_; }

  void close() noexcept {
    if (fd_ < 0) return;
    if (cur_) {
      msync(cur_, chunk_bytes_, MS_SYNC);
      munmap(cur_, chunk_bytes_);
      cur_ = nullptr;
    }
    // Trim the unused tail of the last chunk. If this fails the file stays
    // padded, which is harmless: `_rows` still bounds what readers use.
    if (ftruncate(fd_, off_t(rows_ * sizeof(T))) != 0) {}
    ::close(fd_);
    fd_ = -1;
  }

 private:
  void map_next() {
    if (cur_) {
      msync(cur_, chunk_bytes_, MS_ASYNC);  // hand the finished chunk to write-back, do not wait for it
      munmap(cur_, chunk_bytes_);
      cur_ = nullptr;
    }
    const off_t off = off_t(rows_ * sizeof(T));
    if (ftruncate(fd_, off + off_t(chunk_bytes_)) != 0) throw std::runtime_error("ftruncate failed");
    void* p = mmap(nullptr, chunk_bytes_, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, off);
    if (p == MAP_FAILED) throw std::runtime_error("mmap failed");
    madvise(p, chunk_bytes_, MADV_SEQUENTIAL);
    cur_ = static_cast<T*>(p);
    i_ = 0;
  }

  const size_t chunk_rows_, chunk_bytes_;
  int fd_ = -1;
  T* cur_ = nullptr;
  size_t i_ = 0;
  uint64_t rows_ = 0;
};

class TickStore {
 public:
  explicit TickStore(const std::string& dir)
      : dir_(make_dir(dir)),
        ts_(dir + "/ts.u64"),
        locate_(dir + "/locate.u16"),
        type_(dir + "/type.u8"),
        side_(dir + "/side.u8"),
        price_(dir + "/price.u32"),
        qty_(dir + "/qty.u32") {
    rows_fd_ = ::open((dir + "/_rows").c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (rows_fd_ < 0) throw std::runtime_error("open " + dir + "/_rows");
    commit();
  }
  TickStore(const TickStore&) = delete;
  TickStore& operator=(const TickStore&) = delete;
  ~TickStore() { close(); }

  void append(const Tick& t) noexcept {
    ts_.push(t.ts);
    locate_.push(t.locate);
    type_.push(t.type);
    side_.push(t.side);
    price_.push(t.price);
    qty_.push(t.qty);
  }
  uint64_t rows() const noexcept { return ts_.rows(); }

  // Publish the row count. Every column already holds rows [0, n), so a
  // reader that sees n may read all of them.
  void commit() noexcept {
    const uint64_t n = ts_.rows();
    if (pwrite(rows_fd_, &n, sizeof n, 0) != ssize_t(sizeof n)) {}  // on failure readers keep the previous count
  }

  void close() noexcept {
    if (rows_fd_ < 0) return;
    ts_.close(); locate_.close(); type_.close(); side_.close(); price_.close(); qty_.close();
    commit();
    fsync(rows_fd_);
    ::close(rows_fd_);
    rows_fd_ = -1;
  }

 private:
  static const std::string& make_dir(const std::string& d) {
    // mkdir -p
    for (size_t i = 1; i <= d.size(); ++i)
      if (i == d.size() || d[i] == '/') ::mkdir(d.substr(0, i).c_str(), 0755);
    return d;
  }
  std::string dir_;
  Column<uint64_t> ts_;
  Column<uint16_t> locate_;
  Column<uint8_t> type_, side_;
  Column<uint32_t> price_, qty_;
  int rows_fd_ = -1;
};

// Read side: map each column once, read-only, and trust rows below `_rows`.
class TickReader {
 public:
  explicit TickReader(const std::string& dir) {
    const int fd = ::open((dir + "/_rows").c_str(), O_RDONLY);
    if (fd < 0) throw std::runtime_error("open " + dir + "/_rows");
    if (pread(fd, &rows_, sizeof rows_, 0) != ssize_t(sizeof rows_)) rows_ = 0;
    ::close(fd);
    ts_ = map<uint64_t>(dir + "/ts.u64");
    locate_ = map<uint16_t>(dir + "/locate.u16");
    type_ = map<uint8_t>(dir + "/type.u8");
    side_ = map<uint8_t>(dir + "/side.u8");
    price_ = map<uint32_t>(dir + "/price.u32");
    qty_ = map<uint32_t>(dir + "/qty.u32");
  }
  uint64_t rows() const noexcept { return rows_; }
  Tick at(uint64_t i) const noexcept { return Tick{ts_[i], price_[i], qty_[i], locate_[i], type_[i], side_[i]}; }

 private:
  template <class T>
  const T* map(const std::string& path) {
    if (rows_ == 0) return nullptr;
    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) throw std::runtime_error("open " + path);
    struct stat st{};
    fstat(fd, &st);
    if (uint64_t(st.st_size) < rows_ * sizeof(T)) { ::close(fd); throw std::runtime_error(path + " is shorter than _rows says"); }
    void* p = mmap(nullptr, rows_ * sizeof(T), PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (p == MAP_FAILED) throw std::runtime_error("mmap " + path);
    return static_cast<const T*>(p);
  }
  uint64_t rows_ = 0;
  const uint64_t* ts_ = nullptr;
  const uint16_t* locate_ = nullptr;
  const uint8_t* type_ = nullptr;
  const uint8_t* side_ = nullptr;
  const uint32_t* price_ = nullptr;
  const uint32_t* qty_ = nullptr;
};

// Running checksum of a tick stream (FNV-1a over the fields, order-sensitive),
// used to prove that what was read back is what was written.
struct TickSum {
  uint64_t h = 0xCBF29CE484222325ull;
  void add(const Tick& t) noexcept {
    mix(t.ts); mix(t.price); mix(t.qty); mix(t.locate); mix(t.type); mix(t.side);
  }
 private:
  void mix(uint64_t v) noexcept { h = (h ^ v) * 0x100000001B3ull; }
};

}  // namespace tf
