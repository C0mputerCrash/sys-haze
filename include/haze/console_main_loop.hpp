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

#include <haze/event_reactor.hpp>
#include <haze/power_state_monitor.hpp>
#include <haze/ptp_object_heap.hpp>
#include <haze/ptp_responder.hpp>
#include <atomic>

namespace haze {

    class ConsoleMainLoop : public EventConsumer {
        private:
            /* After a failed start (usb:ds busy or missing), the wait before trying again */
            static constexpr u64 RetryDelayNs = 1'000'000'000;

            /* Signalled when the module should close (Switch 2: HEN's request through the
             * plugin service, main.cpp); INVALID_HANDLE when nothing asks it to. */
            static inline Handle s_exit_event = INVALID_HANDLE;
            static inline std::atomic<bool> s_exit_requested = false;
        private:
            EventReactor *m_reactor;
            PtpObjectHeap *m_object_heap;

            Thread m_thread;
            UEvent m_event;
            UEvent m_cancel_event;
            bool m_has_thread;
        private:
            static void Run(void *arg) {
                static_cast<ConsoleMainLoop *>(arg)->Run();
            }

            void Run() {
                /* Sleeps until it is cancelled or asked to close (only spawned when s_exit_event is valid). */
                Waiter waiters[2] = {
                    waiterForUEvent(std::addressof(m_cancel_event)),
                    waiterForHandle(s_exit_event),
                };
                s32 num_waiters = 2;

                int idx;
                while (true) {
                    if (R_FAILED(waitObjects(std::addressof(idx), waiters, num_waiters, UINT64_MAX))) {
                        continue;
                    }

                    /* Asked to close: the main thread stops the session (ProcessEvent). The event
                     * stays signalled, so this thread waits only for the cancel from now on. */
                    if (idx == 1) {
                        s_exit_requested.store(true, std::memory_order_release);
                        ueventSignal(std::addressof(m_event));
                        num_waiters = 1;
                        continue;
                    }

                    /* Cancelled: done. */
                    break;
                }
            }
        public:
            explicit ConsoleMainLoop() : m_reactor(), m_object_heap(), m_thread(), m_event(), m_cancel_event(), m_has_thread(false) { /* ... */ }

            static void SetExitEvent(Handle event) { s_exit_event = event; }
            static bool ExitRequested() { return s_exit_requested.load(std::memory_order_acquire); }

            Result Initialize(EventReactor *reactor, PtpObjectHeap *object_heap) {
                /* Register event reactor and heap. */
                m_reactor     = reactor;
                m_object_heap = object_heap;
                m_has_thread  = false;

                /* On Switch 1, there is no exit event; avoid wasting a kernel thread and stack. */
                if (s_exit_event == INVALID_HANDLE) {
                    R_SUCCEED();
                }

                /* Initialize events. */
                ueventCreate(std::addressof(m_event), true);
                ueventCreate(std::addressof(m_cancel_event), true);

                /* Create the watcher thread with higher priority than the main thread (priority 0x2c). */
                R_TRY(threadCreate(std::addressof(m_thread), ConsoleMainLoop::Run, this, nullptr, 4_KB, 0x2b, svc::IdealCoreUseProcessValue));

                /* Ensure we close the thread on failure. */
                ON_RESULT_FAILURE { threadClose(std::addressof(m_thread)); };

                /* Connect ourselves to the event loop. */
                R_UNLESS(m_reactor->AddConsumer(this, waiterForUEvent(std::addressof(m_event))), haze::ResultRegistrationFailed());

                /* Start the watcher thread. */
                R_TRY(threadStart(std::addressof(m_thread)));
                m_has_thread = true;
                R_SUCCEED();
            }

            void Finalize() {
                if (!m_has_thread) {
                    return;
                }

                /* Signal the watcher thread to shut down. */
                ueventSignal(std::addressof(m_cancel_event));

                /* Wait for the watcher thread to exit and close it. */
                HAZE_R_ABORT_UNLESS(threadWaitForExit(std::addressof(m_thread)));
                HAZE_R_ABORT_UNLESS(threadClose(std::addressof(m_thread)));

                /* Disconnect from the event loop. */
                m_reactor->RemoveConsumer(this);
                m_has_thread = false;
            }
        protected:
            void ProcessEvent() override {
                /* Asked to close: the PTP responder's loop ends with this result. */
                if (ExitRequested()) {
                    m_reactor->SetResult(haze::ResultStopRequested());
                }
            }

            /* Waits up to timeout_ns for the request to close. True: asked to close. */
            static bool WaitForExit(u64 timeout_ns) {
                if (s_exit_event == INVALID_HANDLE) {
                    svcSleepThread(timeout_ns);
                    return false;
                }
                s32 idx;
                if (R_SUCCEEDED(svcWaitSynchronization(std::addressof(idx), std::addressof(s_exit_event), 1, timeout_ns))) {
                    s_exit_requested.store(true, std::memory_order_release);
                }
                return ExitRequested();
            }
        public:
            static void RunApplication() {
                /* Declare the object heap, to hold the database for an active session. */
                PtpObjectHeap ptp_object_heap;

                /* Declare the event reactor, power state monitor, and components which use it. */
                EventReactor event_reactor;
                PowerStateMonitor power_monitor;
                PtpResponder ptp_responder;
                ConsoleMainLoop console_main_loop;

                power_monitor.Initialize();
                ON_SCOPE_EXIT { power_monitor.Finalize(); };

                while (!ExitRequested()) {
                    /* Stay completely idle with usb:ds closed while the Switch is in standby. */
                    power_monitor.WaitUntilAwake();
                    if (ExitRequested()) {
                        break;
                    }

                    /* Clear the event reactor. */
                    event_reactor.SetResult(ResultSuccess());

                    /* Attach power state monitor so sleep immediately interrupts usb:ds waits. */
                    if (!power_monitor.AttachToReactor(std::addressof(event_reactor))) {
                        WaitForExit(RetryDelayNs);
                        continue;
                    }

                    /* Configure the PTP responder and console main loop. A failure (usb:ds in
                     * use, or not there) leaves nothing set up, and is tried again a second later. */
                    if (R_FAILED(ptp_responder.Initialize(std::addressof(event_reactor), std::addressof(ptp_object_heap)))) {
                        ptp_responder.Finalize();
                        power_monitor.DetachFromReactor();
                        WaitForExit(RetryDelayNs);
                        continue;
                    }

                    power_monitor.SetUsbActive(true);

                    if (R_FAILED(console_main_loop.Initialize(std::addressof(event_reactor), std::addressof(ptp_object_heap)))) {
                        ptp_responder.Finalize();
                        power_monitor.SetUsbActive(false);
                        power_monitor.DetachFromReactor();
                        WaitForExit(RetryDelayNs);
                        continue;
                    }

                    {
                        /* Ensure we maintain a clean state on exit. */
                        ON_SCOPE_EXIT {
                            /* Finalize the console main loop and PTP responder before acknowledging sleep. */
                            console_main_loop.Finalize();
                            ptp_responder.Finalize();
                            power_monitor.SetUsbActive(false);
                            power_monitor.DetachFromReactor();
                        };

                        /* Skip serving if sleep arrived right during Initialize(). */
                        if (!power_monitor.IsSleeping()) {
                            /* Begin processing requests, until sleep, stop request, or error. */
                            static_cast<void>(ptp_responder.LoopProcess());
                        }
                    }
                }
            }
    };

}
