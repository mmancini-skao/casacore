// # BucketIoUring.cc: Linux io_uring ring buffer for BucketCache
// # Copyright (C) 2026
// # Associated Universities, Inc. Washington DC, USA.
// #
// # This library is free software; you can redistribute it and/or modify it
// # under the terms of the GNU Library General Public License as published by
// # the Free Software Foundation; either version 2 of the License, or (at your
// # option) any later version.
// #
// # This library is distributed in the hope that it will be useful, but WITHOUT
// # ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
// # FITNESS FOR A PARTICULAR PURPOSE.  See the GNU Library General Public
// # License for more details.
// #
// # You should have received a copy of the GNU Library General Public License
// # along with this library; if not, write to the Free Software Foundation,
// # Inc., 675 Massachusetts Ave, Cambridge, MA 02139, USA.

#include <casacore/casa/IO/BucketIoUring.h>
#include <casacore/casa/Exceptions/Error.h>
#include <casacore/casa/System/AipsrcValue.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <string>

#ifdef __linux__
#include <linux/io_uring.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace casacore {

namespace {
constexpr uint64_t kTagWrite = 1ULL << 56;
constexpr uint64_t kTagReadAhead = 2ULL << 56;
constexpr uint64_t kTagDirectRead = 3ULL << 56;
constexpr uint64_t kTagKindMask = 0xFFULL << 56;
constexpr uint64_t kTagSlotMask = 0xFFFFFFFFULL;
}  // namespace

std::unique_ptr<BucketIoUring> BucketIoUring::create(int fd, unsigned int bucketSize,
                                                     unsigned int writeSlots,
                                                     unsigned int readSlots) {
#ifdef __linux__
  if (fd < 0 || bucketSize == 0) return nullptr;
  if (const char* env = std::getenv("CASACORE_IO_URING")) {
    if (env[0] == '0' && env[1] == '\0') return nullptr;
  }
  bool enable = true;
  AipsrcValue<bool>::find(enable, "io.uring.enable", true);
  if (!enable) return nullptr;
  int cfgWrite = static_cast<int>(writeSlots);
  int cfgRead = static_cast<int>(readSlots);
  AipsrcValue<int>::find(cfgWrite, "io.uring.writeslots", cfgWrite);
  AipsrcValue<int>::find(cfgRead, "io.uring.readslots", cfgRead);
  writeSlots = std::clamp(
      static_cast<unsigned int>(std::max(cfgWrite, 2)), 2U,
      std::max(2U, static_cast<unsigned int>((32ULL << 20) / bucketSize)));
  readSlots = std::min(
      static_cast<unsigned int>(std::max(cfgRead, 0)),
      std::max(2U, static_cast<unsigned int>((16ULL << 20) / bucketSize)));
  std::unique_ptr<BucketIoUring> ring(new BucketIoUring(fd, bucketSize, writeSlots, readSlots));
  unsigned int entries = 1;
  while (entries < writeSlots + readSlots + 8) entries <<= 1;
  return ring->initRing(entries) ? std::move(ring) : nullptr;
#else
  (void)fd; (void)bucketSize; (void)writeSlots; (void)readSlots;
  return nullptr;
#endif
}

BucketIoUring::BucketIoUring(int fd, unsigned int bucketSize, unsigned int writeSlots,
                             unsigned int readSlots)
    : itsFd(fd),
      itsBucketSize(bucketSize),
      itsWriteBufs(static_cast<size_t>(writeSlots) * bucketSize, 0),
      itsReadBufs(static_cast<size_t>(readSlots) * bucketSize, 0),
      itsWriteSlots(writeSlots),
      itsReadSlots(readSlots) {}

BucketIoUring::~BucketIoUring() {
  try { drainAll(); } catch (...) {}
  destroyRing();
}

int BucketIoUring::findSlot(const std::vector<Slot>& slots, unsigned int bucketNr,
                            bool onlyInFlight) const {
  for (size_t i = 0; i < slots.size(); ++i) {
    if (slots[i].bucketNr == bucketNr &&
        (onlyInFlight ? slots[i].state == State::InFlight : slots[i].state != State::Free)) {
      return static_cast<int>(i);
    }
  }
  return -1;
}

bool BucketIoUring::initRing(unsigned int entries) {
#ifdef __linux__
  struct io_uring_params p {};
  itsRingFd = static_cast<int>(syscall(__NR_io_uring_setup, entries, &p));
  if (itsRingFd < 0) return false;

  itsSqRingSize = p.sq_off.array + p.sq_entries * sizeof(uint32_t);
  itsCqRingSize = p.cq_off.cqes + p.cq_entries * sizeof(struct io_uring_cqe);
  if (p.features & IORING_FEAT_SINGLE_MMAP) {
    itsSqRingSize = itsCqRingSize = std::max(itsSqRingSize, itsCqRingSize);
  }
  itsSqRingPtr = mmap(nullptr, itsSqRingSize, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE,
                      itsRingFd, IORING_OFF_SQ_RING);
  if (itsSqRingPtr == MAP_FAILED) { itsSqRingPtr = nullptr; destroyRing(); return false; }

  itsCqRingPtr = (p.features & IORING_FEAT_SINGLE_MMAP)
                     ? itsSqRingPtr
                     : mmap(nullptr, itsCqRingSize, PROT_READ | PROT_WRITE,
                            MAP_SHARED | MAP_POPULATE, itsRingFd, IORING_OFF_CQ_RING);
  if (itsCqRingPtr == MAP_FAILED) { itsCqRingPtr = nullptr; destroyRing(); return false; }

  itsSqesSize = p.sq_entries * sizeof(struct io_uring_sqe);
  itsSqesPtr = mmap(nullptr, itsSqesSize, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE,
                    itsRingFd, IORING_OFF_SQES);
  if (itsSqesPtr == MAP_FAILED) { itsSqesPtr = nullptr; destroyRing(); return false; }

  auto* sq = static_cast<char*>(itsSqRingPtr);
  auto* cq = static_cast<char*>(itsCqRingPtr);
  itsSqHead = reinterpret_cast<uint32_t*>(sq + p.sq_off.head);
  itsSqTail = reinterpret_cast<uint32_t*>(sq + p.sq_off.tail);
  itsSqMask = reinterpret_cast<uint32_t*>(sq + p.sq_off.ring_mask);
  itsSqEntries = reinterpret_cast<uint32_t*>(sq + p.sq_off.ring_entries);
  itsSqArray = reinterpret_cast<uint32_t*>(sq + p.sq_off.array);
  itsCqHead = reinterpret_cast<uint32_t*>(cq + p.cq_off.head);
  itsCqTail = reinterpret_cast<uint32_t*>(cq + p.cq_off.tail);
  itsCqMask = reinterpret_cast<uint32_t*>(cq + p.cq_off.ring_mask);
  itsCqes = cq + p.cq_off.cqes;
  return true;
#else
  (void)entries;
  return false;
#endif
}

void BucketIoUring::destroyRing() {
#ifdef __linux__
  if (itsSqesPtr) { munmap(itsSqesPtr, itsSqesSize); itsSqesPtr = nullptr; }
  if (itsCqRingPtr && itsCqRingPtr != itsSqRingPtr) munmap(itsCqRingPtr, itsCqRingSize);
  itsCqRingPtr = nullptr;
  if (itsSqRingPtr) { munmap(itsSqRingPtr, itsSqRingSize); itsSqRingPtr = nullptr; }
  if (itsRingFd >= 0) { ::close(itsRingFd); itsRingFd = -1; }
#endif
}

void BucketIoUring::enqueueSqe(uint8_t opcode, void* buf, unsigned int len, int64_t offset,
                               uint64_t userData) {
#ifdef __linux__
  uint32_t tail = *itsSqTail;
  uint32_t head = *itsSqHead;
  std::atomic_thread_fence(std::memory_order_acquire);
  if (tail - head >= *itsSqEntries) {
    submitSqes(1);
    reap(0);
    tail = *itsSqTail;
  }
  uint32_t idx = tail & *itsSqMask;
  auto* sqe = static_cast<struct io_uring_sqe*>(itsSqesPtr) + idx;
  std::memset(sqe, 0, sizeof(*sqe));
  sqe->opcode = opcode;
  sqe->fd = itsFd;
  sqe->off = static_cast<uint64_t>(offset);
  sqe->addr = reinterpret_cast<uint64_t>(buf);
  sqe->len = len;
  sqe->user_data = userData;
  itsSqArray[idx] = idx;
  std::atomic_thread_fence(std::memory_order_release);
  *itsSqTail = tail + 1;
  itsPendingSqes++;
#else
  (void)opcode; (void)buf; (void)len; (void)offset; (void)userData;
#endif
}

void BucketIoUring::submitSqes(unsigned int minComplete) {
#ifdef __linux__
  if (itsPendingSqes == 0 && minComplete == 0) return;
  unsigned int flags = minComplete ? IORING_ENTER_GETEVENTS : 0;
  while (true) {
    int ret = static_cast<int>(syscall(__NR_io_uring_enter, itsRingFd, itsPendingSqes, minComplete,
                                       flags, nullptr, 0));
    if (ret >= 0) {
      itsPendingSqes = (static_cast<unsigned int>(ret) >= itsPendingSqes)
                           ? 0 : itsPendingSqes - static_cast<unsigned int>(ret);
      if (itsPendingSqes == 0 || minComplete == 0) break;
    } else if (errno != EINTR) {
      throw AipsError(String("BucketIoUring: io_uring_enter failed: ") + std::strerror(errno));
    }
  }
#else
  (void)minComplete;
#endif
}

void BucketIoUring::reap(unsigned int minWait) {
#ifdef __linux__
  unsigned int reaped = 0;
  while (true) {
    uint32_t head = *itsCqHead;
    uint32_t tail = *itsCqTail;
    std::atomic_thread_fence(std::memory_order_acquire);
    if (head != tail) {
      auto* cqes = static_cast<struct io_uring_cqe*>(itsCqes);
      while (head != tail) {
        const auto& cqe = cqes[head++ & *itsCqMask];
        uint64_t kind = cqe.user_data & kTagKindMask;
        unsigned int slot = static_cast<unsigned int>(cqe.user_data & kTagSlotMask);
        if (kind == kTagWrite) {
          if (cqe.res < 0 && !itsWriteError) itsWriteError = -cqe.res;
          else if (cqe.res >= 0 && static_cast<unsigned int>(cqe.res) != itsBucketSize && !itsWriteError)
            itsWriteError = EIO;
          itsWriteSlots[slot].state = State::Free;
          if (itsInFlightWrites > 0) itsInFlightWrites--;
        } else if (kind == kTagReadAhead) {
          itsReadSlots[slot].res = cqe.res;
          itsReadSlots[slot].state = State::Ready;
          if (itsInFlightReads > 0) itsInFlightReads--;
        } else if (kind == kTagDirectRead) {
          itsDirectReadRes = cqe.res;
          itsDirectReadPending = false;
        }
        reaped++;
      }
      std::atomic_thread_fence(std::memory_order_release);
      *itsCqHead = head;
      if (reaped >= minWait) break;
    } else if (reaped >= minWait) {
      break;
    } else {
      submitSqes(minWait - reaped);
    }
  }
#else
  (void)minWait;
#endif
}

char* BucketIoUring::acquireWriteSlot(unsigned int bucketNr, unsigned int& slotIdx) {
  if (itsPinnedReadSlot >= 0) {
    itsReadSlots[itsPinnedReadSlot].state = State::Free;
    itsPinnedReadSlot = -1;
  }
  if (int ri = findSlot(itsReadSlots, bucketNr, false); ri >= 0) {
    while (itsReadSlots[ri].state == State::InFlight) reap(1);
    itsReadSlots[ri].state = State::Free;
  }
  reap(0);
  if (int wi = findSlot(itsWriteSlots, bucketNr, true); wi >= 0) {
    submitSqes(0);
    while (itsWriteSlots[wi].state == State::InFlight) reap(1);
  }
  const unsigned int n = static_cast<unsigned int>(itsWriteSlots.size());
  while (true) {
    for (unsigned int i = 0; i < n; ++i) {
      unsigned int idx = (itsNextWriteSlot + i) % n;
      if (itsWriteSlots[idx].state == State::Free) {
        itsNextWriteSlot = (idx + 1) % n;
        slotIdx = idx;
        return itsWriteBufs.data() + static_cast<size_t>(idx) * itsBucketSize;
      }
    }
    submitSqes(1);
    reap(1);
  }
}

void BucketIoUring::submitWriteSlot(unsigned int slotIdx, unsigned int bucketNr, int64_t offset,
                                    unsigned int len) {
#ifdef __linux__
  itsWriteSlots[slotIdx] = {State::InFlight, bucketNr, 0};
  itsInFlightWrites++;
  enqueueSqe(IORING_OP_WRITE, itsWriteBufs.data() + static_cast<size_t>(slotIdx) * itsBucketSize,
             len, offset, kTagWrite | slotIdx);
  if (itsPendingSqes >= 4) { submitSqes(0); reap(0); }
#else
  (void)slotIdx; (void)bucketNr; (void)offset; (void)len;
#endif
}

void BucketIoUring::drainWrites() {
  if (itsPendingSqes > 0) submitSqes(0);
  while (itsInFlightWrites > 0) reap(1);
  if (itsWriteError != 0) {
    int err = itsWriteError;
    itsWriteError = 0;
    throw AipsError(String("BucketIoUring: async write error: ") + std::strerror(err));
  }
}

void BucketIoUring::invalidateReadAhead() {
  itsPinnedReadSlot = -1;
  if (itsPendingSqes > 0) submitSqes(0);
  while (itsInFlightReads > 0) reap(1);
  for (auto& s : itsReadSlots) s.state = State::Free;
  itsLastReadBucket = -2;
  itsSeqStreak = 0;
}

void BucketIoUring::maybeReadAhead(unsigned int bucketNr, int64_t startOffset,
                                   unsigned int curNrOfBuckets) {
#ifdef __linux__
  itsSeqStreak = (static_cast<int64_t>(bucketNr) == itsLastReadBucket + 1) ? itsSeqStreak + 1 : 0;
  itsLastReadBucket = static_cast<int64_t>(bucketNr);
  if (itsSeqStreak < 1 || itsReadSlots.empty()) return;

  unsigned int ahead = std::min(static_cast<unsigned int>(itsReadSlots.size()), itsSeqStreak + 2);
  bool any = false;
  for (unsigned int k = 1; k <= ahead && bucketNr + k < curNrOfBuckets; ++k) {
    unsigned int nextB = bucketNr + k;
    if (findSlot(itsReadSlots, nextB, false) >= 0 || findSlot(itsWriteSlots, nextB, true) >= 0) {
      continue;
    }
    int freeIdx = -1;
    for (int pass = 0; pass < 2 && freeIdx < 0; ++pass) {
      for (size_t i = 0; i < itsReadSlots.size(); ++i) {
        if (static_cast<int>(i) == itsPinnedReadSlot) continue;
        if ((pass == 0 && itsReadSlots[i].state == State::Free) ||
            (pass == 1 && itsReadSlots[i].state == State::Ready && itsReadSlots[i].bucketNr < bucketNr)) {
          freeIdx = static_cast<int>(i);
          break;
        }
      }
    }
    if (freeIdx < 0) break;
    itsReadSlots[freeIdx] = {State::InFlight, nextB, 0};
    itsInFlightReads++;
    enqueueSqe(IORING_OP_READ, itsReadBufs.data() + static_cast<size_t>(freeIdx) * itsBucketSize,
               itsBucketSize, startOffset + static_cast<int64_t>(nextB) * itsBucketSize,
               kTagReadAhead | static_cast<uint64_t>(freeIdx));
    any = true;
  }
  if (any) submitSqes(0);
#else
  (void)bucketNr; (void)startOffset; (void)curNrOfBuckets;
#endif
}

const char* BucketIoUring::readBucket(unsigned int bucketNr, int64_t startOffset,
                                      unsigned int curNrOfBuckets, char* fallbackBuf) {
#ifdef __linux__
  if (itsPinnedReadSlot >= 0) {
    itsReadSlots[itsPinnedReadSlot].state = State::Free;
    itsPinnedReadSlot = -1;
  }
  reap(0);
  if (int wi = findSlot(itsWriteSlots, bucketNr, true); wi >= 0) {
    std::memcpy(fallbackBuf, itsWriteBufs.data() + static_cast<size_t>(wi) * itsBucketSize,
                itsBucketSize);
    maybeReadAhead(bucketNr, startOffset, curNrOfBuckets);
    return fallbackBuf;
  }
  if (int ri = findSlot(itsReadSlots, bucketNr, false); ri >= 0) {
    if (itsReadSlots[ri].state == State::InFlight) {
      submitSqes(0);
      while (itsReadSlots[ri].state == State::InFlight) reap(1);
    }
    int32_t res = itsReadSlots[ri].res;
    if (res < 0 || static_cast<unsigned int>(res) != itsBucketSize) {
      itsReadSlots[ri].state = State::Free;
      throw AipsError(res < 0 ? String("BucketIoUring: read error: ") + std::strerror(-res)
                              : "BucketIoUring: short read");
    }
    itsPinnedReadSlot = ri;
    maybeReadAhead(bucketNr, startOffset, curNrOfBuckets);
    return itsReadBufs.data() + static_cast<size_t>(ri) * itsBucketSize;
  }
  itsDirectReadPending = true;
  itsDirectReadRes = 0;
  enqueueSqe(IORING_OP_READ, fallbackBuf, itsBucketSize,
             startOffset + static_cast<int64_t>(bucketNr) * itsBucketSize, kTagDirectRead);
  maybeReadAhead(bucketNr, startOffset, curNrOfBuckets);
  submitSqes(1);
  while (itsDirectReadPending) reap(1);
  if (itsDirectReadRes < 0 || static_cast<unsigned int>(itsDirectReadRes) != itsBucketSize) {
    throw AipsError(itsDirectReadRes < 0
                        ? String("BucketIoUring: read error: ") + std::strerror(-itsDirectReadRes)
                        : "BucketIoUring: short read");
  }
  return fallbackBuf;
#else
  (void)bucketNr; (void)startOffset; (void)curNrOfBuckets;
  return fallbackBuf;
#endif
}

}  // namespace casacore
