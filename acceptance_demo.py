#!/usr/bin/env python3
"""Short end-to-end demonstration of releases, dependency ordering and views.

Runs the same real loopback scenarios as ``test_acceptance.py`` and prints the
observations called out in the task: actual release rejections, the difference
between plain GET and old/new views, the restart-replayed receipt and the
measured tracemalloc peak delta.

    python3 -B acceptance_demo.py
"""
import json
import tempfile
from pathlib import Path

from test_acceptance import (
    scenario_chain_views, scenario_concurrent, scenario_lifecycle,
    scenario_replay_restart,
)


def print_log(title, log):
    print(f'\n=== {title} ===')
    for item in log:
        print(' -', item)


def main():
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)

        log1 = scenario_lifecycle(root / 'scenario1.db', [])
        print_log('1. Dependency-grouped release / pinned views', log1)

        log2 = scenario_replay_restart(root / 'scenario2-replay.db', [])
        print_log('2a. Discarded receipt -> restart replay / id conflict', log2)

        log3 = scenario_concurrent(root / 'scenario2-concurrent.db', [])
        print_log('2b. Concurrent same-condition releases', log3)

        log4, peak_delta = scenario_chain_views(root / 'scenario3.db', [])
        print_log('3. 24x64 KiB chain, two views, root update, view slots', log4)

    print('\n=== memory measurement ===')
    print(f'tracemalloc peak delta during the stated window: '
          f'{peak_delta} bytes = {peak_delta / 1024:.1f} KiB '
          f'(limit 1024 KiB: {"PASS" if peak_delta < 1024 * 1024 else "FAIL"})')


if __name__ == '__main__':
    main()
