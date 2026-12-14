// Copyright (C) 2026 ASTRON (Netherlands Institute for Radio Astronomy)
// SPDX-License-Identifier: LGPL-2.0-or-later

#ifndef CASA_BUCKETIOURING_H
#define CASA_BUCKETIOURING_H

#include <casacore/casa/aips.h>
#include <cstdint>
#include <memory>
#include <vector>

namespace casacore {

// Linux io_uring write-behind and sequential read-ahead ring buffer for BucketCache.
// Configured via .casarc (io.uring.enable, io.uring.writeslots, io.uring.readslots)
// or disabled via CASACORE_IO_URING=0; returns nullptr when unavailable.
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
  unsigned int itsNextReadSlot = 0;
  unsigned int itsInFlightWrites = 0;
  unsigned int itsInFlightReads = 0;
  unsigned int itsPendingSqes = 0;
  int64_t itsLastReadBucket = -2;
  unsigned int itsSeqStreak = 0;
  unsigned int itsReadAheadEnd = 0;
  int32_t itsWriteError = 0;
  int itsPinnedReadSlot = -1;

  int itsRingFd = -1;
  void* itsRingPtr = nullptr;
  size_t itsRingSize = 0;
  void* itsSqesPtr = nullptr;
  size_t itsSqesSize = 0;
  uint32_t *itsSqHead = nullptr, *itsSqTail = nullptr, *itsSqMask = nullptr,
           *itsSqEntries = nullptr, *itsSqArray = nullptr;
  uint32_t *itsCqHead = nullptr, *itsCqTail = nullptr, *itsCqMask = nullptr;
  void* itsCqes = nullptr;
};

}  // namespace casacore

#endif
