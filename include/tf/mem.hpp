// Memory and CPU placement for the hot path.
#pragma once
#include <cpuid.h>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <new>
#include <pthread.h>
#include <sched.h>
#include <sys/mman.h>

namespace tf {

constexpr size_t kHugePage = size_t(2) << 20;

// Zeroed, 2 MiB-aligned, pre-faulted memory. Everything the hot path touches
// is allocated here once at start-up, so there is no malloc and no page fault
// afterwards. MADV_HUGEPAGE asks for transparent huge pages; set TF_NO_THP=1
// to refuse them and measure what they are worth.
inline void* huge_alloc(size_t bytes) {
  bytes = (bytes + kHugePage - 1) & ~(kHugePage - 1);
  void* raw = mmap(nullptr, bytes + kHugePage, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (raw == MAP_FAILED) throw std::bad_alloc();
  const uintptr_t addr = (reinterpret_cast<uintptr_t>(raw) + kHugePage - 1) & ~(uintptr_t(kHugePage) - 1);
  void* p = reinterpret_cast<void*>(addr);
  madvise(p, bytes, std::getenv("TF_NO_THP") ? MADV_NOHUGEPAGE : MADV_HUGEPAGE);
  std::memset(p, 0, bytes);  // touch every page now, not on the first packet
  return p;
}

inline bool pin_to_cpu(int cpu) noexcept {
  if (cpu < 0) return false;
  cpu_set_t s;
  CPU_ZERO(&s);
  CPU_SET(cpu, &s);
  return pthread_setaffinity_np(pthread_self(), sizeof s, &s) == 0;
}

inline void name_thread(const char* name) noexcept { pthread_setname_np(pthread_self(), name); }

// One turn of a busy-wait.
//
// On bare metal a spin loop should execute PAUSE: it saves power, frees the
// sibling hyperthread, and avoids a memory-order machine clear when the wait
// ends. Under a hypervisor a tight PAUSE loop is exactly what pause-loop
// exiting is built to catch, so the vCPU traps into the hypervisor every few
// microseconds and is often moved to another core. Measured on WSL 2 with two
// spinning threads in the guest (simulator pacing loop and a one-thread
// handler): the host had 4.9 cores busy with PAUSE in the loops and 2.6
// without.
//
// So: PAUSE on bare metal, a plain spin when CPUID reports a hypervisor.
// TF_SPIN=pause or TF_SPIN=plain overrides the choice.
inline bool detect_spin_pause() noexcept {
  if (const char* e = std::getenv("TF_SPIN")) return std::strcmp(e, "pause") == 0;
  unsigned a = 0, b = 0, c = 0, d = 0;
  if (!__get_cpuid(1, &a, &b, &c, &d)) return true;
  return (c & (1u << 31)) == 0;  // CPUID.1:ECX bit 31 is set when running under a hypervisor
}
inline const bool g_spin_pause = detect_spin_pause();
inline void spin_wait() noexcept {
  if (g_spin_pause) __builtin_ia32_pause();
}
inline const char* spin_mode() noexcept { return g_spin_pause ? "pause" : "plain, hypervisor detected"; }

}  // namespace tf
