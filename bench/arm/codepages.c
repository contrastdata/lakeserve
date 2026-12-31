// LD_PRELOAD: marks every 4 KiB page of the program's code that runs, in the file CODEPAGES (one byte a page).
#define _GNU_SOURCE
#include <fcntl.h>
#include <link.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>
static uintptr_t lo, hi, page; static unsigned char *seen;
static void fault(int s, siginfo_t *i, void *c) {
  uintptr_t a = (uintptr_t)i->si_addr;
  if (a < lo || a >= hi) { signal(SIGSEGV, SIG_DFL); return; }
  uintptr_t p = a & ~(page - 1);
  seen[(p - lo) / page] = 1;
  if (mprotect((void *)p, page, PROT_READ | PROT_EXEC)) { static const char m[] = "codepages: mprotect failed\n"; write(2, m, sizeof m - 1); _exit(97); }
}
static int first(struct dl_phdr_info *d, size_t n, void *x) {
  for (int i = 0; i < d->dlpi_phnum; i++) {
    const ElfW(Phdr) *p = &d->dlpi_phdr[i];
    if (p->p_type == PT_LOAD && p->p_flags & PF_X) {
      uintptr_t v = d->dlpi_addr + p->p_vaddr; lo = v & ~(page - 1); hi = (v + p->p_memsz + page - 1) & ~(page - 1);
      *(uintptr_t *)x = p->p_vaddr & ~(page - 1);
    }
  }
  return 1; // the program itself comes first
}
__attribute__((constructor)) static void start(void) {
  const char *out = getenv("CODEPAGES"); if (!out) return;
  page = sysconf(_SC_PAGESIZE); uintptr_t vaddr = 0; dl_iterate_phdr(first, &vaddr);
  size_t n = (hi - lo) / page; int f = open(out, O_RDWR | O_CREAT, 0644);
  if (f < 0 || ftruncate(f, n)) return;
  seen = mmap(0, n, PROT_READ | PROT_WRITE, MAP_SHARED, f, 0); close(f);
  struct sigaction a; memset(&a, 0, sizeof a); a.sa_sigaction = fault; a.sa_flags = SA_SIGINFO | SA_ONSTACK | SA_NODEFER; sigfillset(&a.sa_mask);
  sigaction(SIGSEGV, &a, 0);
  fprintf(stderr, "codepages: %zu pages from %#lx\n", n, vaddr);
  mprotect((void *)lo, hi - lo, PROT_NONE);
}
