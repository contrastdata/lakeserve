# Servers that start together on one spill base

`together.py A B ROUNDS SERVERS` starts SERVERS workers of each binary at once, all with their
block cache in one directory and so one spill base, and after two seconds counts those that
failed to start and those that run without their spill directory. It then kills half with SIGKILL,
leaving their directories for the next round to remove, and stops the rest. `startup.py A B RUNS
STALE` times one worker from spawn to its locked spill directory, on an empty base and on one with
STALE directories that stopped servers left. Binaries are read from `~/ls/bin/NAME-service`.

On one 8-vCPU host (Amazon Linux 2023, Linux 6.18), release builds of main 9f89d8b and of the
change:

| | main | change |
| --- | ---: | ---: |
| Starts, 150 rounds of 24 at once | 3,600 | 3,600 |
| Failed to start | 0 | 0 |
| Ran without their spill directory | 1 | 0 |
| Stale directories left after a round, most | 12 | 36 |
| Spawn to locked spill directory, p50 / p95, empty base | 27.7 / 30.4 ms | 27.8 / 29.5 ms |
| Same with 200 stale directories to remove | 34.2 / 38.1 ms | 33.8 / 37.7 ms |

Processes reach their spill setup milliseconds apart, so the race rarely shows between them; the
unit test `servers_that_start_together_on_one_base_all_start` starts 24 servers 100 times on
threads, where it failed 33 of 200 runs on main (4 with EAGAIN, 7 with a running server's directory
removed, 22 with two servers given one name) and none of 500 runs with the change.
