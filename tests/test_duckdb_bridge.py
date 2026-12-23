#!/usr/bin/env python3
"""Smoke test for the optional DuckDB bridge.

Usage: test_duckdb_bridge.py <holotheca-duckdb.exe> <recipes-bundle>
       <incense-bundle> <unselected-bundle>

Checks primary streaming views, explicitly attached schema views, cross-bundle
aggregation, and rejection of unselected bundle paths / malformed attaches.
"""
import json
import os
import signal
import subprocess
import sys
import time


def main():
    if len(sys.argv) != 5:
        print(__doc__)
        return 2
    exe = os.path.abspath(sys.argv[1])
    recipes = os.path.abspath(sys.argv[2])
    incense = os.path.abspath(sys.argv[3])
    unselected = os.path.abspath(sys.argv[4])
    failed = 0
    checks = 0

    def check(name, ok, detail=''):
        nonlocal failed, checks
        checks += 1
        if ok:
            print('ok', name)
        else:
            print('FAIL', name, str(detail)[:300])
            failed += 1

    p = subprocess.run([exe, recipes, "SELECT COUNT(*) AS n FROM recipe"], capture_output=True)
    check('primary bundle view streams rows',
          p.returncode == 0 and json.loads(p.stdout) == [{'n': 4923}], p.stderr)

    sql = ("SELECT 'recipes' AS src, COUNT(*) AS n FROM main.recipe "
           "UNION ALL SELECT 'incense' AS src, COUNT(*) AS n FROM inc.formula "
           "ORDER BY src")
    p = subprocess.run([exe, recipes, sql, '--attach', 'inc=' + incense], capture_output=True)
    check('explicit --attach enables cross-bundle aggregation',
          p.returncode == 0 and json.loads(p.stdout) == [
              {'src': 'incense', 'n': 829}, {'src': 'recipes', 'n': 4923}],
          p.stderr)

    sql = "SELECT COUNT(*) FROM read_holobundle('%s', 'recipe')" % unselected.replace("'", "''")
    p = subprocess.run([exe, recipes, sql], capture_output=True)
    check('unselected bundle path is rejected by table function',
          p.returncode != 0 and b'not explicitly selected' in p.stderr, p.stderr)

    p = subprocess.run([exe, recipes, 'SELECT 1', '--attach', 'main=' + incense], capture_output=True)
    check('reserved attach alias main rejected',
          p.returncode == 2 and b'reserved' in p.stderr, p.stderr)

    p = subprocess.run([exe, recipes, 'SELECT 1', '--attach', 'inc=' + incense,
                        '--attach', 'INC=' + unselected], capture_output=True)
    check('duplicate attach alias rejected case-insensitively',
          p.returncode == 2 and b'duplicate --attach alias' in p.stderr, p.stderr)

    p = subprocess.run([exe, recipes, "COPY (SELECT 1) TO 'blocked.bin'"], capture_output=True)
    check('COPY statement rejected before DuckDB',
          p.returncode == 2 and b'read-only SELECT' in p.stderr, p.stderr)

    p_cte = subprocess.run(
        [exe, recipes, "WITH x AS (SELECT id, name FROM recipe LIMIT 3) SELECT * FROM x"],
        capture_output=True)
    p_all = subprocess.run([exe, recipes, "SELECT id FROM recipe"], capture_output=True)
    check('streaming JSON supports CTE and full scan output',
          p_cte.returncode == 0 and json.loads(p_cte.stdout) == [
              {'id': 1, 'name': '猪头二法'},
              {'id': 2, 'name': '猪蹄四法'},
              {'id': 3, 'name': '猪爪猪筋'}]
          and p_all.returncode == 0 and len(json.loads(p_all.stdout)) == 4923,
          p_cte.stderr[:120] + p_all.stderr[:120])

    p_abort = subprocess.run(
        [exe, recipes, 'SELECT id FROM recipe', '--abort-after', '5'],
        capture_output=True)
    check('--abort-after returns partial valid JSON and non-zero',
          p_abort.returncode != 0 and json.loads(p_abort.stdout) == [
              {'id': 1}, {'id': 2}, {'id': 3}, {'id': 4}, {'id': 5}]
          and b'cancelled by consumer after 5 row(s)' in p_abort.stderr,
          p_abort.stderr[:160])

    p_zero = subprocess.run(
        [exe, recipes, 'SELECT id FROM recipe', '--abort-after', '0'],
        capture_output=True)
    check('--abort-after 0 emits empty JSON array and non-zero',
          p_zero.returncode != 0 and json.loads(p_zero.stdout) == []
          and b'cancelled by consumer after 0 row(s)' in p_zero.stderr,
          p_zero.stdout[:80] + p_zero.stderr[:160])

    p_text_count = subprocess.run(
        [exe, recipes, 'SELECT COUNT(*) AS n FROM inc.ingredient',
         '--attach', 'inc=' + incense], capture_output=True)
    check('COUNT(*) row-id projection works when first column is TEXT',
          p_text_count.returncode == 0 and
          json.loads(p_text_count.stdout) == [{'n': 822}],
          p_text_count.stderr[:200])

    p_timeout = subprocess.run(
        [exe, recipes, 'SELECT range AS v FROM range(20000000)',
         '--timeout-ms', '100'], capture_output=True, timeout=20)
    timeout_rows = json.loads(p_timeout.stdout) if p_timeout.stdout else []
    check('--timeout-ms interrupts a long row stream and closes JSON',
          p_timeout.returncode != 0 and len(timeout_rows) > 0
          and timeout_rows[0] == {'v': 0}
          and timeout_rows[-1] == {'v': len(timeout_rows) - 1}
          and b'timeout after 100 ms; query interrupted' in p_timeout.stderr,
          p_timeout.stderr[:200])

    if os.name == 'nt':
        flags = getattr(subprocess, 'CREATE_NEW_PROCESS_GROUP', 0)
        p_sig = subprocess.Popen(
            [exe, recipes, 'SELECT range AS v FROM range(5000000)'],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, creationflags=flags)
        time.sleep(0.2)
        os.kill(p_sig.pid, signal.CTRL_C_EVENT)
        out_sig, err_sig = p_sig.communicate(timeout=20)
        sig_rows = json.loads(out_sig) if out_sig else []
        check('CTRL_C_EVENT interrupts stream with valid partial JSON',
              p_sig.returncode != 0 and len(sig_rows) > 0
              and sig_rows[0] == {'v': 0}
              and b'query interrupted by console signal' in err_sig,
              err_sig[:200])

    print('test_duckdb_bridge:', 'PASS' if failed == 0 else f'FAIL ({failed})',
          '-', checks, 'checks')
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
