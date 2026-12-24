/* steps <program> [arguments]: runs the program and prints how many instructions its first
 * thread took in user mode, counted by single-stepping it: for a machine that has neither
 * hardware counters nor valgrind. */
#define _GNU_SOURCE
#include <signal.h>
#include <stdio.h>
#include <sys/personality.h>
#include <sys/ptrace.h>
#include <sys/wait.h>
#include <unistd.h>

int main(int argc, char **argv) {
    if (argc < 2) return fprintf(stderr, "steps <program> [arguments]\n"), 2;
    pid_t child = fork();
    if (child == 0) {
        personality(ADDR_NO_RANDOMIZE);
        ptrace(PTRACE_TRACEME, 0, 0, 0);
        execvp(argv[1], argv + 1);
        _exit(127);
    }
    unsigned long steps = 0;
    int status;
    while (waitpid(child, &status, 0) == child && WIFSTOPPED(status)) {
        int sig = WSTOPSIG(status);
        if (sig == SIGTRAP) steps++, sig = 0;
        if (ptrace(PTRACE_SINGLESTEP, child, 0, sig)) return perror("ptrace"), 1;
    }
    if (!WIFEXITED(status) || WEXITSTATUS(status))
        return fprintf(stderr, "%s did not end as it should\n", argv[1]), 1;
    printf("%lu\n", steps);
    return 0;
}
