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
#include <haze/event_reactor.hpp>

namespace haze {

#if !defined(__SWITCH2__)
    /* Passively monitors Horizon OS LCD backlight state via read-only lbl IPC so usb:ds
     * is torn down while the console is in standby (or docked on TV) and stays disabled
     * during background standby dark-wakes — preventing repeated USB connect/disconnect
     * chimes on the host PC while asleep.
     *
     * Intentionally avoids registering a blocking psc:m PscPmModule, so spsm/omm sleep
     * transitions can never time out or crash (2165-1001), even when sys-haze is stopped
     * dynamically via ovl-sysmodules. */
    class PowerStateMonitor final : public EventConsumer {
        private:
            static constexpr u64 PollAwakeNs        = 250'000'000ULL;
            static constexpr u64 PollSleepNs        = 500'000'000ULL;
            static constexpr u64 WakeDebounceNs     = 300'000'000ULL;
            static constexpr size_t ThreadStackSize = 8_KB;
        private:
            Thread m_thread;
            UEvent m_cancel_event;
            UEvent m_sleep_event;

            Mutex m_mutex;
            CondVar m_wake_cond;

            EventReactor *m_reactor;
            bool m_initialized;
            bool m_lbl_initialized;
            bool m_attached;
            bool m_sleeping;
        private:
            static bool QueryScreenOff() {
                LblBacklightSwitchStatus status = LblBacklightSwitchStatus_Enabled;
                if (R_FAILED(lblGetBacklightSwitchStatus(std::addressof(status)))) {
                    return false;
                }
                return status == LblBacklightSwitchStatus_Disabled ||
                       status == LblBacklightSwitchStatus_Disabling;
            }

            static void ThreadEntry(void *arg) {
                static_cast<PowerStateMonitor *>(arg)->MonitorLoop();
            }

            void MonitorLoop() {
                Waiter cancel_waiter = waiterForUEvent(std::addressof(m_cancel_event));

                while (true) {
                    const u64 poll_ns = this->IsSleeping() ? PollSleepNs : PollAwakeNs;
                    const Result wait_rc = waitSingle(cancel_waiter, poll_ns);
                    if (R_SUCCEEDED(wait_rc)) {
                        /* Cancel requested. */
                        break;
                    }

                    const bool screen_off = QueryScreenOff();

                    mutexLock(std::addressof(m_mutex));
                    if (screen_off && !m_sleeping) {
                        m_sleeping = true;
                        ueventSignal(std::addressof(m_sleep_event));
                        condvarWakeAll(std::addressof(m_wake_cond));
                    } else if (!screen_off && m_sleeping) {
                        m_sleeping = false;
                        condvarWakeAll(std::addressof(m_wake_cond));
                    }
                    mutexUnlock(std::addressof(m_mutex));
                }
            }
        public:
            explicit PowerStateMonitor()
                : m_thread(), m_cancel_event(), m_sleep_event(),
                  m_mutex(), m_wake_cond(),
                  m_reactor(nullptr), m_initialized(false), m_lbl_initialized(false),
                  m_attached(false), m_sleeping(false)
            {
                mutexInit(std::addressof(m_mutex));
                condvarInit(std::addressof(m_wake_cond));
                ueventCreate(std::addressof(m_cancel_event), true);
                ueventCreate(std::addressof(m_sleep_event), true);
            }

            ~PowerStateMonitor() {
                this->Finalize();
            }

            PowerStateMonitor(const PowerStateMonitor &) = delete;
            PowerStateMonitor &operator=(const PowerStateMonitor &) = delete;

            /* Best-effort initialization: degrades gracefully if lbl is unavailable. */
            void Initialize() {
                if (m_initialized) {
                    return;
                }

                if (R_FAILED(lblInitialize())) {
                    return;
                }
                m_lbl_initialized = true;

                m_sleeping = QueryScreenOff();

                if (R_FAILED(threadCreate(std::addressof(m_thread), ThreadEntry, this, nullptr, ThreadStackSize, 0x2c, svc::IdealCoreUseProcessValue))) {
                    lblExit();
                    m_lbl_initialized = false;
                    m_sleeping = false;
                    return;
                }

                if (R_FAILED(threadStart(std::addressof(m_thread)))) {
                    threadClose(std::addressof(m_thread));
                    lblExit();
                    m_lbl_initialized = false;
                    m_sleeping = false;
                    return;
                }

                m_initialized = true;
            }

            void Finalize() {
                if (m_initialized) {
                    ueventSignal(std::addressof(m_cancel_event));
                    threadWaitForExit(std::addressof(m_thread));
                    threadClose(std::addressof(m_thread));
                    m_initialized = false;
                }

                if (m_lbl_initialized) {
                    lblExit();
                    m_lbl_initialized = false;
                }
            }

            bool AttachToReactor(EventReactor *reactor) {
                if (!m_initialized) {
                    return true;
                }
                m_reactor = reactor;
                m_attached = m_reactor->AddConsumer(this, waiterForUEvent(std::addressof(m_sleep_event)));
                return m_attached;
            }

            void DetachFromReactor() {
                if (m_attached && m_reactor != nullptr) {
                    m_reactor->RemoveConsumer(this);
                    m_attached = false;
                }
                m_reactor = nullptr;
            }

            bool IsSleeping() {
                mutexLock(std::addressof(m_mutex));
                const bool sleeping = m_sleeping;
                mutexUnlock(std::addressof(m_mutex));
                return sleeping;
            }

            void SetUsbActive(bool) {}

            /* Blocks with 0% CPU while the screen is off, plus a short wake debounce so
             * transient wakeups never re-enumerate USB. */
            void WaitUntilAwake() {
                if (!m_initialized) {
                    return;
                }

                mutexLock(std::addressof(m_mutex));
                while (m_sleeping) {
                    condvarWait(std::addressof(m_wake_cond), std::addressof(m_mutex));
                    if (!m_sleeping) {
                        /* Confirm the screen stays on for WakeDebounceNs before re-enabling USB. */
                        condvarWaitTimeout(std::addressof(m_wake_cond), std::addressof(m_mutex), WakeDebounceNs);
                    }
                }
                mutexUnlock(std::addressof(m_mutex));
            }
        protected:
            void ProcessEvent() override {
                if (this->IsSleeping() && m_reactor != nullptr) {
                    m_reactor->SetResult(haze::ResultFocusLost());
                }
            }
    };
#else
    /* Switch 2 stub (kaiHEN manages plugin lifecycle). */
    class PowerStateMonitor final : public EventConsumer {
        public:
            void Initialize() {}
            void Finalize() {}
            bool AttachToReactor(EventReactor *) { return true; }
            void DetachFromReactor() {}
            bool IsSleeping() const { return false; }
            void SetUsbActive(bool) {}
            void WaitUntilAwake() {}
        protected:
            void ProcessEvent() override {}
    };
#endif

}
