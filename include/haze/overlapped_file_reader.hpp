/*
 * Copyright (c) Atmosphère-NX
 *
 * This program is free software; you can redistribute it and/or modify it
 * under the terms and conditions of the GNU General Public License,
 * version 2, as published by the Free Software Foundation.
 *
 * This program is distributed in the hope it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General Public License for
 * more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
#pragma once

#include <haze/common.hpp>
#include <haze/ptp_responder_types.hpp>
#include <malloc.h>

namespace haze {

    /* Reads a device-to-host file transfer on a second thread so the SD card reads ahead
     * into ring slots while USB sends the previous slot. Reuses the same heap headroom as
     * OverlappedFileWriter (zero extra static RAM); falls back to synchronous in-place reads
     * for files <= FsBufferSize or if memory/threads are unavailable. */
    class OverlappedFileReader {
        private:
            static constexpr int MaxHeapSlots       = 2;
            static constexpr int MaxSlots           = 1 + MaxHeapSlots;
            static constexpr size_t ThreadStackSize = 16_KB;

            struct Slot {
                u8 *buffer;
                u32 size;
            };
        private:
            FsFile *m_file;
            s64 m_offset;
            u64 m_remaining;

            Slot m_slots[MaxSlots];
            int m_num_slots;
            bool m_heap_slots;

            /* Guarded by m_mutex. */
            Mutex m_mutex;
            CondVar m_cond;
            int m_produce_index;
            int m_consume_index;
            int m_ready;
            bool m_eof;
            bool m_stop;
            Result m_result;

            Thread m_thread;
            bool m_threaded;
        private:
            static void ThreadEntry(void *arg) {
                static_cast<OverlappedFileReader *>(arg)->ReaderLoop();
            }

            void ReaderLoop() {
                s64 offset = m_offset;
                u64 remaining = m_remaining;

                mutexLock(std::addressof(m_mutex));
                while (!m_stop && remaining > 0) {
                    while (m_ready == m_num_slots && !m_stop) {
                        condvarWait(std::addressof(m_cond), std::addressof(m_mutex));
                    }
                    if (m_stop) {
                        break;
                    }

                    const int idx = m_produce_index;
                    u8 * const buf = m_slots[idx].buffer;
                    const u64 to_read = std::min<u64>(FsBufferSize, remaining);
                    mutexUnlock(std::addressof(m_mutex));

                    u64 bytes_read = 0;
                    const Result rc = fsFileRead(m_file, offset, buf, to_read, FsReadOption_None, std::addressof(bytes_read));

                    mutexLock(std::addressof(m_mutex));
                    if (R_FAILED(rc)) {
                        m_result = rc;
                        m_eof = true;
                        condvarWakeAll(std::addressof(m_cond));
                        break;
                    }

                    if (bytes_read == 0) {
                        m_eof = true;
                        condvarWakeAll(std::addressof(m_cond));
                        break;
                    }

                    m_slots[idx].size = static_cast<u32>(bytes_read);
                    m_produce_index = (m_produce_index + 1) % m_num_slots;
                    m_ready++;
                    offset += static_cast<s64>(bytes_read);
                    remaining -= bytes_read;

                    if (bytes_read < to_read || remaining == 0) {
                        m_eof = true;
                    }
                    condvarWakeAll(std::addressof(m_cond));
                }

                if (remaining == 0) {
                    m_eof = true;
                    condvarWakeAll(std::addressof(m_cond));
                }
                mutexUnlock(std::addressof(m_mutex));
            }

            void Stop() {
                if (!m_threaded) {
                    return;
                }

                mutexLock(std::addressof(m_mutex));
                m_stop = true;
                condvarWakeAll(std::addressof(m_cond));
                mutexUnlock(std::addressof(m_mutex));

                threadWaitForExit(std::addressof(m_thread));
                threadClose(std::addressof(m_thread));
                m_threaded = false;
            }

            void ReleaseSlots() {
                if (m_heap_slots) {
                    for (int i = 1; i <= MaxHeapSlots; i++) {
                        if (m_slots[i].buffer != nullptr) {
                            free(m_slots[i].buffer);
                            m_slots[i].buffer = nullptr;
                        }
                    }
                    m_heap_slots = false;
                }
            }
        public:
            explicit OverlappedFileReader(FsFile *file, u8 *static_buffer, s64 start_offset, u64 total_size)
                : m_file(file), m_offset(start_offset), m_remaining(total_size),
                  m_slots(), m_num_slots(1), m_heap_slots(false),
                  m_mutex(), m_cond(), m_produce_index(0), m_consume_index(0), m_ready(0),
                  m_eof(total_size == 0), m_stop(false), m_result(ResultSuccess()),
                  m_thread(), m_threaded(false)
            {
                mutexInit(std::addressof(m_mutex));
                condvarInit(std::addressof(m_cond));

                m_slots[0].buffer = static_buffer;

                if (total_size <= FsBufferSize) {
                    return;
                }

                m_heap_slots = true;
                for (int i = 1; i <= MaxHeapSlots; i++) {
                    m_slots[i].buffer = static_cast<u8 *>(memalign(0x1000, FsBufferSize));
                    if (m_slots[i].buffer == nullptr) {
                        break;
                    }
                    m_num_slots++;
                }

                if (m_num_slots < 2) {
                    return;
                }

                s32 priority = 0x2C;
                svcGetThreadPriority(std::addressof(priority), CUR_THREAD_HANDLE);

                if (R_SUCCEEDED(threadCreate(std::addressof(m_thread), ThreadEntry, this, nullptr, ThreadStackSize, priority, -2))) {
                    if (R_SUCCEEDED(threadStart(std::addressof(m_thread)))) {
                        m_threaded = true;
                    } else {
                        threadClose(std::addressof(m_thread));
                    }
                }

                if (!m_threaded) {
                    this->ReleaseSlots();
                    m_slots[0].buffer = static_buffer;
                    m_num_slots = 1;
                }

                HAZE_LOG("  file reader: %d slots of %u KiB, %s", m_num_slots,
                         static_cast<u32>(FsBufferSize / 1024), m_threaded ? "threaded" : "serial");
            }

            ~OverlappedFileReader() {
                this->Stop();
                this->ReleaseSlots();
            }

            OverlappedFileReader(const OverlappedFileReader &) = delete;
            OverlappedFileReader &operator=(const OverlappedFileReader &) = delete;

            /* Returns the next filled chunk. Sets *out_size = 0 at EOF.
             * Must be paired with ReleaseChunk() when *out_size > 0. */
            Result AcquireChunk(const u8 **out_buffer, u32 *out_size) {
                if (!m_threaded) {
                    if (m_remaining == 0) {
                        *out_buffer = nullptr;
                        *out_size = 0;
                        R_SUCCEED();
                    }

                    const u64 to_read = std::min<u64>(FsBufferSize, m_remaining);
                    u64 bytes_read = 0;
                    R_TRY(fsFileRead(m_file, m_offset, m_slots[0].buffer, to_read, FsReadOption_None, std::addressof(bytes_read)));
                    m_offset += static_cast<s64>(bytes_read);
                    m_remaining -= bytes_read;
                    if (bytes_read < to_read) {
                        m_remaining = 0;
                    }

                    *out_buffer = m_slots[0].buffer;
                    *out_size = static_cast<u32>(bytes_read);
                    R_SUCCEED();
                }

                mutexLock(std::addressof(m_mutex));
                while (m_ready == 0 && !m_eof && R_SUCCEEDED(m_result)) {
                    condvarWait(std::addressof(m_cond), std::addressof(m_mutex));
                }

                if (m_ready == 0) {
                    const Result rc = m_result;
                    mutexUnlock(std::addressof(m_mutex));
                    R_TRY(rc);
                    *out_buffer = nullptr;
                    *out_size = 0;
                    R_SUCCEED();
                }

                const int idx = m_consume_index;
                *out_buffer = m_slots[idx].buffer;
                *out_size   = m_slots[idx].size;
                mutexUnlock(std::addressof(m_mutex));
                R_SUCCEED();
            }

            void ReleaseChunk() {
                if (!m_threaded) {
                    return;
                }

                mutexLock(std::addressof(m_mutex));
                m_consume_index = (m_consume_index + 1) % m_num_slots;
                m_ready--;
                condvarWakeAll(std::addressof(m_cond));
                mutexUnlock(std::addressof(m_mutex));
            }
    };

}
