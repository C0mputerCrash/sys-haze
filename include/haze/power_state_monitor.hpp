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

    /* No-op power state monitor: intentionally avoids registering a blocking psc:m module
     * (which can trigger 2165-1001 omm timeouts on sleep) and avoids holding a persistent
     * lbl session (whose tiny max_sessions pool causes 0x615 OutOfSessions panics in
     * Horizon OS / stratosphere fatal). */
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

}
