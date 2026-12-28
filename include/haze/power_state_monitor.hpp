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
#include <atomic>

namespace haze {

#if !defined(__SWITCH2__)
    /* Listens to Horizon OS psc:m power state transitions so usb:ds is cleanly torn down
     * before entering sleep and stays disabled during background standby dark-wakes
     * (preventing repeated USB connect/disconnect chimes on the host PC while asleep). */
    class PowerStateMonitor final : public EventConsumer {
        private:
            static constexpr PscPmModuleId ModuleId = static_cast<PscPmModuleId>(0x123);
            static constexpr u64 SleepAckTimeoutNs  = 1'500'000'000ULL;
            static constexpr u64 WakeDebounceNs     =   300'000'000ULL;
            static constexpr size_t ThreadStackSize = 4_KB;
        private:
            PscPmModule m_pm_module;
            Thread m_thread;
            UEvent m_cancel_event;
            UEvent m_sleep_event;

            Mutex m_mutex;
            CondVar m_wake_cond;
            CondVar m_usb_stopped_cond;

            EventReactor *m_reactor;
            bool m_initialized;
            bool m_pscm_initialized;
            bool m_attached;
            bool m_sleeping;
            bool m_usb_active;
        private:
            static void ThreadEntry(void *arg) {
                static_cast<PowerStateMonitor *>(arg)->MonitorLoop();
            }

            void MonitorLoop() {
                Waiter waiters[2] = {
                    waiterForUEvent(std::addressof(m_cancel_event)),
                    waiterForEvent(std::addressof(m_pm_module.event)),
                };

                while (true) {
                    s32 idx = 0;
                    if (R_FAILED(waitObjects(std::addressof(idx), waiters, 2, UINT64_MAX))) {
                        continue;
                    }

                    /* Cancel requested. */
                    if (idx == 0) {
                        break;
                    }

                    /* Power state transition request from Horizon OS. */
                    PscPmState state;
                    u32 flags = 0;
                    if (R_FAILED(pscPmModuleGetRequest(std::addressof(m_pm_module), std::addressof(state), std::addressof(flags)))) {
                        continue;
                    }

                    switch (state) {
                        case PscPmState_ReadySleep:
                        case PscPmState_ReadySleepCritical:
                        case PscPmState_ReadyShutdown:
                            {
                                HAZE_LOG("psc:m sleep/shutdown state %u (flags 0x%x): stopping USB", static_cast<u32>(state), flags);
                                mtplog::Flush();

                                mutexLock(std::addressof(m_mutex));
                                m_sleeping = true;
                                condvarWakeAll(std::addressof(m_wake_cond));

                                if (m_usb_active) {
                                    /* Interrupt EventReactor so main loop tears down usb:ds before USB sleeps. */
                                    ueventSignal(std::addressof(m_sleep_event));

                                    const u64 deadline = armGetSystemTick() + armNsToTicks(SleepAckTimeoutNs);
                                    while (m_usb_active) {
                                        const u64 now = armGetSystemTick();
                                        if (now >= deadline) {
                                            break;
                                        }
                                        condvarWaitTimeout(std::addressof(m_usb_stopped_cond), std::addressof(m_mutex), armTicksToNs(deadline - now));
                                    }
                                }
                                mutexUnlock(std::addressof(m_mutex));

                                /* Always acknowledge promptly so Horizon OS never stalls sleep. */
                                pscPmModuleAcknowledge(std::addressof(m_pm_module), state);
                            }
                            break;

                        case PscPmState_Awake:
                            {
                                /* Acknowledge first, then wake main loop to re-enable usb:ds. */
                                pscPmModuleAcknowledge(std::addressof(m_pm_module), state);

                                HAZE_LOG("psc:m awake state (flags 0x%x): enabling USB", flags);
                                mtplog::Flush();

                                mutexLock(std::addressof(m_mutex));
                                m_sleeping = false;
                                condvarWakeAll(std::addressof(m_wake_cond));
                                mutexUnlock(std::addressof(m_mutex));
                            }
                            break;

                        case PscPmState_ReadyAwaken:
                        case PscPmState_ReadyAwakenCritical:
                        default:
                            {
                                /* Do not re-enable USB on dark-wakes / intermediate awaken states;
                                 * wait for full PscPmState_Awake (works in both handheld and docked mode). */
                                pscPmModuleAcknowledge(std::addressof(m_pm_module), state);
                            }
                            break;
                    }
                }
            }
        public:
            explicit PowerStateMonitor()
                : m_pm_module(), m_thread(), m_cancel_event(), m_sleep_event(),
                  m_mutex(), m_wake_cond(), m_usb_stopped_cond(),
                  m_reactor(nullptr), m_initialized(false), m_pscm_initialized(false),
                  m_attached(false), m_sleeping(false), m_usb_active(false)
            {
                mutexInit(std::addressof(m_mutex));
                condvarInit(std::addressof(m_wake_cond));
                condvarInit(std::addressof(m_usb_stopped_cond));
                ueventCreate(std::addressof(m_cancel_event), true);
                ueventCreate(std::addressof(m_sleep_event), true);
            }

            ~PowerStateMonitor() {
                this->Finalize();
            }

            PowerStateMonitor(const PowerStateMonitor &) = delete;
            PowerStateMonitor &operator=(const PowerStateMonitor &) = delete;

            /* Best-effort initialization: degrades gracefully if psc:m is unavailable. */
            void Initialize() {
                if (m_initialized) {
                    return;
                }

                if (R_FAILED(pscmInitialize())) {
                    return;
                }
                m_pscm_initialized = true;

                /* Declare dependencies on USB and FS so we tear down usb:ds BEFORE USB sleeps,
                 * and wake up AFTER USB and FS are ready again. */
                static constexpr u32 Dependencies[] = {
                    PscPmModuleId_Usb,
                    PscPmModuleId_Fs,
                };

                if (R_FAILED(pscmGetPmModule(std::addressof(m_pm_module), ModuleId, Dependencies, util::size(Dependencies), true))) {
                    pscmExit();
                    m_pscm_initialized = false;
                    return;
                }

                if (R_FAILED(threadCreate(std::addressof(m_thread), ThreadEntry, this, nullptr, ThreadStackSize, 0x2b, svc::IdealCoreUseProcessValue))) {
                    pscPmModuleFinalize(std::addressof(m_pm_module));
                    pscPmModuleClose(std::addressof(m_pm_module));
                    pscmExit();
                    m_pscm_initialized = false;
                    return;
                }

                if (R_FAILED(threadStart(std::addressof(m_thread)))) {
                    threadClose(std::addressof(m_thread));
                    pscPmModuleFinalize(std::addressof(m_pm_module));
                    pscPmModuleClose(std::addressof(m_pm_module));
                    pscmExit();
                    m_pscm_initialized = false;
                    return;
                }

                m_initialized = true;
            }

            void Finalize() {
                if (m_initialized) {
                    ueventSignal(std::addressof(m_cancel_event));
                    threadWaitForExit(std::addressof(m_thread));
                    threadClose(std::addressof(m_thread));

                    pscPmModuleFinalize(std::addressof(m_pm_module));
                    pscPmModuleClose(std::addressof(m_pm_module));
                    m_initialized = false;
                }

                if (m_pscm_initialized) {
                    pscmExit();
                    m_pscm_initialized = false;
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

            void SetUsbActive(bool active) {
                mutexLock(std::addressof(m_mutex));
                m_usb_active = active;
                if (!active) {
                    condvarWakeAll(std::addressof(m_usb_stopped_cond));
                }
                mutexUnlock(std::addressof(m_mutex));
            }

            /* Blocks with 0% CPU while the console is asleep, plus a short wake debounce so
             * transient standby wakeups never re-enumerate USB. */
            void WaitUntilAwake() {
                if (!m_initialized) {
                    return;
                }

                mutexLock(std::addressof(m_mutex));
                while (m_sleeping) {
                    condvarWait(std::addressof(m_wake_cond), std::addressof(m_mutex));
                    if (!m_sleeping) {
                        /* Confirm the system stays awake for WakeDebounceNs before re-enabling USB. */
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
