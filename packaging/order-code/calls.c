// LD_PRELOAD for a training run: notes in which order the functions of the program are first
// called. Every function starts with a breakpoint, which its first call takes away.
//
// CALLS_FUNCTIONS names a file of the functions' addresses in the ELF file, 64 bits each, in
// ascending order. CALLS_SEEN names the file for the results: a 32-bit number for each function,
// 0 if it was not called, otherwise its place among the first calls, from 1. Another run with the
// same file goes on from there. Processes that run at once, as the nodes of a cluster do, count on
// from the same place, each on its own.
#define _GNU_SOURCE
#include <fcntl.h>
#include <link.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <ucontext.h>
#include <unistd.h>

#if defined(__x86_64__)
typedef uint8_t code;
static const code BREAK = 0xcc;
#define PC(context) ((context)->uc_mcontext.gregs[REG_RIP])
#define PAST_BREAK 1
#elif defined(__aarch64__)
typedef uint32_t code;
static const code BREAK = 0xd4200000;
#define PC(context) ((context)->uc_mcontext.pc)
#define PAST_BREAK 0
#endif

static const uint64_t *functions;
static size_t count;
static uintptr_t base;
static code *original;
static _Atomic uint32_t *seen;
static _Atomic uint32_t calls;

static void called(int signal_number, siginfo_t *info, void *context) {
  (void)info;
  uintptr_t pc = PC((ucontext_t *)context) - PAST_BREAK;
  uint64_t wanted = pc - base;
  size_t low = 0, high = count;
  while (low < high) {
    size_t middle = low + (high - low) / 2;
    if (functions[middle] < wanted) low = middle + 1; else high = middle;
  }
  if (low == count || functions[low] != wanted) {
    signal(signal_number, SIG_DFL);
    return;
  }
  uint32_t none = 0;
  if (atomic_load(&seen[low]) == 0)
    atomic_compare_exchange_strong(&seen[low], &none, atomic_fetch_add(&calls, 1) + 1);
  // Threads that hit the same breakpoint all put the same code back.
  __atomic_store_n((code *)pc, original[low], __ATOMIC_SEQ_CST);
  __builtin___clear_cache((char *)pc, (char *)pc + sizeof(code));
  PC((ucontext_t *)context) = pc;
}

static int program(struct dl_phdr_info *info, size_t size, void *range) {
  (void)size;
  base = info->dlpi_addr;
  for (int i = 0; i < info->dlpi_phnum; i++) {
    const ElfW(Phdr) *header = &info->dlpi_phdr[i];
    if (header->p_type == PT_LOAD && header->p_flags & PF_X) {
      ((uintptr_t *)range)[0] = base + header->p_vaddr;
      ((uintptr_t *)range)[1] = base + header->p_vaddr + header->p_memsz;
    }
  }
  return 1;  // The program itself comes first.
}

static void fail(const char *what) {
  perror(what);
  _exit(96);
}

__attribute__((constructor)) static void start(void) {
  const char *in = getenv("CALLS_FUNCTIONS"), *out = getenv("CALLS_SEEN");
  if (!in || !out) return;
  int file = open(in, O_RDONLY | O_CLOEXEC);
  struct stat status;
  if (file < 0 || fstat(file, &status)) fail(in);
  count = status.st_size / sizeof(uint64_t);
  functions = mmap(NULL, status.st_size, PROT_READ, MAP_PRIVATE, file, 0);
  close(file);
  file = open(out, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
  if (file < 0 || ftruncate(file, count * sizeof(uint32_t))) fail(out);
  seen = mmap(NULL, count * sizeof(uint32_t), PROT_READ | PROT_WRITE, MAP_SHARED, file, 0);
  close(file);
  original = mmap(NULL, count * sizeof(code), PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (functions == MAP_FAILED || seen == MAP_FAILED || original == MAP_FAILED) fail("mmap");
  for (size_t i = 0; i < count; i++)
    if (seen[i] > calls) calls = seen[i];
  uintptr_t text[2] = {0, 0}, page = sysconf(_SC_PAGESIZE);
  dl_iterate_phdr(program, text);
  uintptr_t from = text[0] & ~(page - 1), to = (text[1] + page - 1) & ~(page - 1);
  struct sigaction action;
  memset(&action, 0, sizeof action);
  action.sa_sigaction = called;
  action.sa_flags = SA_SIGINFO | SA_ONSTACK;
  sigfillset(&action.sa_mask);
  if (sigaction(SIGTRAP, &action, NULL)) fail("sigaction");
  if (mprotect((void *)from, to - from, PROT_READ | PROT_WRITE | PROT_EXEC)) fail("mprotect");
  for (size_t i = 0; i < count; i++) {
    code *entry = (code *)(base + functions[i]);
    if ((uintptr_t)entry < text[0] || (uintptr_t)(entry + 1) > text[1]) fail("a function outside of the code");
    original[i] = *entry;
    *entry = BREAK;
  }
  __builtin___clear_cache((char *)from, (char *)to);
  unsetenv("LD_PRELOAD");
}
