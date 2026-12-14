// # BucketIoUring.h: Linux io_uring ring buffer for BucketCache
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

#ifndef CASA_BUCKETIOURING_H
#define CASA_BUCKETIOURING_H

#include <casacore/casa/aips.h>
#include <cstdint>
#include <memory>
#include <vector>

namespace casacore {

// Linux io_uring write-behind and sequential read-ahead ring buffer for BucketCache.
// Uses raw <linux/io_uring.h> syscalls (zero external deps); returns nullptr on
// non-Linux, if io_uring_setup fails, or when CASACORE_IO_URING=0.
class BucketIoUring {
 public:
  static std::unique_ptr<BucketIoUring> create(int fd, unsigned int bucketSize,
                                               unsigned int writeSlots = 32,
                                               unsigned int readSlots = 8);
  ~BucketIoUring();
  BucketIoUring(const BucketIoUring&) = delete;
  BucketIoUring& operator=(const BucketIoUring&) = delete;

  int fd() const { return itsFd; }
  char* acquireWriteSlot(unsigned int bucketNr, unsigned int& slotIdx);
  void submitWriteSlot(unsigned int slotIdx, unsigned int bucketNr, int64_t offset,
                       unsigned int len);
  const char* readBucket(unsigned int bucketNr, int64_t startOffset, unsigned int curNrOfBuckets,
                         char* fallbackBuf);
  void drainWrites();
  void invalidateReadAhead();
  void drainAll() {
    drainWrites();
    invalidateReadAhead();
  }

 private:
  enum class State : uint8_t { Free = 0, InFlight = 1, Ready = 2 };
  struct Slot {
    State state = State::Free;
    unsigned int bucketNr = 0;
    int32_t res = 0;
  };

  BucketIoUring(int fd, unsigned int bucketSize, unsigned int writeSlots, unsigned int readSlots);
  bool initRing(unsigned int entries);
  void destroyRing();
  void enqueueSqe(uint8_t opcode, void* buf, unsigned int len, int64_t offset, uint64_t userData);
  void submitSqes(unsigned int minComplete);
  void reap(unsigned int minWait);
  void maybeReadAhead(unsigned int bucketNr, int64_t startOffset, unsigned int curNrOfBuckets);
  int findSlot(const std::vector<Slot>& slots, unsigned int bucketNr, bool onlyInFlight) const;

  int itsFd;
  unsigned int itsBucketSize;
  std::vector<char> itsWriteBufs;
  std::vector<char> itsReadBufs;
  std::vector<Slot> itsWriteSlots;
  std::vector<Slot> itsReadSlots;
  unsigned int itsNextWriteSlot = 0;
  unsigned int itsInFlightWrites = 0;
  unsigned int itsInFlightReads = 0;
  unsigned int itsPendingSqes = 0;
  int64_t itsLastReadBucket = -2;
  unsigned int itsSeqStreak = 0;
  int32_t itsWriteError = 0;
  bool itsDirectReadPending = false;
  int32_t itsDirectReadRes = 0;
  int itsPinnedReadSlot = -1;

  int itsRingFd = -1;
  void* itsSqRingPtr = nullptr;
  size_t itsSqRingSize = 0;
  void* itsCqRingPtr = nullptr;
  size_t itsCqRingSize = 0;
  void* itsSqesPtr = nullptr;
  size_t itsSqesSize = 0;
  uint32_t* itsSqHead = nullptr;
  uint32_t* itsSqTail = nullptr;
  uint32_t* itsSqMask = nullptr;
  uint32_t* itsSqEntries = nullptr;
  uint32_t* itsSqArray = nullptr;
  uint32_t* itsCqHead = nullptr;
  uint32_t* itsCqTail = nullptr;
  uint32_t* itsCqMask = nullptr;
  void* itsCqes = nullptr;
};

}  // namespace casacore

#endif
