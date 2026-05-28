// stratum/affinity.hpp — best-effort core pinning. No-op where unsupported.
//
// Linux: pthread_setaffinity_np on the calling thread.
// macOS: thread_policy_set with THREAD_AFFINITY_POLICY (kernel treats this as
//        a hint; with current Darwin builds it does not actually pin, but the
//        call succeeds and incurs no cost).
#pragma once
#include <thread>

#if defined(__linux__)
#  include <pthread.h>
#  include <sched.h>
#elif defined(__APPLE__)
#  include <mach/mach.h>
#  include <mach/thread_policy.h>
#  include <pthread.h>
#endif

namespace stratum {

// Returns true on apparent success, false if the OS rejected the call.
inline bool pin_current_thread_to_core(int core_id) noexcept {
#if defined(__linux__)
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(core_id, &set);
    return pthread_setaffinity_np(pthread_self(), sizeof(set), &set) == 0;
#elif defined(__APPLE__)
    thread_affinity_policy_data_t policy = { core_id + 1 };  // tag, not index
    thread_port_t mach_thread = pthread_mach_thread_np(pthread_self());
    kern_return_t kr = thread_policy_set(
        mach_thread, THREAD_AFFINITY_POLICY,
        reinterpret_cast<thread_policy_t>(&policy), THREAD_AFFINITY_POLICY_COUNT);
    return kr == KERN_SUCCESS;
#else
    (void)core_id;
    return false;
#endif
}

} // namespace stratum
