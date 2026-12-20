import json
import statistics
from collections import Counter
from pathlib import Path

root = Path(__file__).resolve().parent
datasets = {name: [json.loads(line) for line in (root / f'read5-{name}.jsonl').read_text().splitlines()][1:]
            for name in ('ordinary', 'instrumented')}
lines = ['# Five-hertz comparison results', '',
         'This is a local synthetic profile, with raw data and methods in [read5-comparison.md](read5-comparison.md). '
         'The 10 Hz instrumented schedule miss remains unresolved. The five results share two incremental join engines '
         'and keep the same fixed orders control in every arm. The extra eight unrelated pairs also add one output group.', '',
         'Each row is one repetition with three 96-transaction windows. Rate is the median of the three window throughputs. '
         'p99 is the largest window p99 for source commit to the first sampled completed correct snapshot batch, '
         'not a pooled p99 or earliest visibility. CPU and RSS cover the worker lifetime including setup and collection. '
         'Cold is resume-to-ready. Requests and body bytes are totals for the three steady phases, including reads '
         'and background maintenance. Peak storage is the arm lifetime and settled storage is the final sample.', '']
for name, rows in datasets.items():
    lines.extend([f'## {name.capitalize()} runs', '',
                  '| Rep | Extra pairs | Results | Rate tx/s | Read p99 ms | Trace p99 ms | CPU s | Peak RSS MiB | Cold s | Cold requests / request B / response B | GET | LIST | PUT | Multi-delete | Request body B | Response body B | Peak objects / B | Settled objects / B |',
                  '| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |'])
    for d in rows:
        windows = d['windows']
        operations = [window['operations'] for window in windows]
        count = lambda key: sum(op.get(key, {}).get('requests', 0) for op in operations)
        incoming = sum(item['request_bytes'] for op in operations for item in op.values())
        outgoing = sum(item['response_bytes'] for op in operations for item in op.values())
        cold = d['cold_recovery_operations'].values()
        cold_summary = f"{sum(x['requests'] for x in cold)} / {sum(x['request_bytes'] for x in cold)} / {sum(x['response_bytes'] for x in cold)}"
        row = [d['repetition'], d['unrelated_pairs'], d['results'],
               f"{statistics.median(w['transactions_per_second'] for w in windows):.3f}",
               f"{max(w['commit_to_observed_read_summary_ns']['p99'] for w in windows) / 1e6:.1f}",
               f"{max(w['latency_p99'] for w in windows) * 1000:.1f}",
               f"{d['worker_cpu_seconds']:.2f}", f"{d['peak_rss_bytes_darwin'] / 1048576:.2f}",
               f"{d['cold_ready_seconds']:.3f}", cold_summary, count('GET'), count('LIST'), count('PUT'), count('MULTI_DELETE'),
               incoming, outgoing, f"{d['peak_objects']} / {d['peak_bytes']}",
               f"{d['settled_objects']} / {d['settled_bytes']}"]
        lines.append('| ' + ' | '.join(map(str, row)) + ' |')
    lines.append('')
    totals, classes = Counter(), Counter()
    for d in rows:
        for window in d['windows']:
            for method, value in window['operations'].items():
                for status, count in value['statuses'].items():
                    totals[(method, status)] += count
            for category, operations in window['operations_by_class'].items():
                classes[category] += sum(value['requests'] for value in operations.values())
    lines.append('Across the 54 steady windows, HTTP statuses by method were ' +
                 ', '.join(f'{method} {status} = {count:,}' for (method, status), count in sorted(totals.items()) if count) + '.')
    lines.append('Object-path classes over the same windows were ' +
                 ', '.join(f'{category} = {count:,}' for category, count in sorted(classes.items())) + '.')
    lines.append('')
lines.extend(['## Scope and interpretation', '',
              'HTTP body bytes exclude headers, physical TCP retransmission and incomplete transfers. '
              'The non-2xx aggregate includes ordinary 304 and 404 responses, so it is not an operation-failure rate. '
              'Lists and mixed deletions are shared or unclassified. Path categories do not identify the internal task. '
              'Background work can cross phase boundaries. Raw files retain per-arm operation, status and class counts, '
              'administration and recovery phases, clock samples and every source/event/response mapping.', '',
              'Trace p99 is the largest window p99 from transaction start to receipt of the post-durability and feedback event. '
              'It includes transaction execution, event queue and scheduling and is separate from sampled read latency.', '',
              'Across the instrumented final 96-change windows, source-map accesses were 768 and the shared unfiltered '
              'join reported 1,728 probes and 1,152 visits in every arm. Each enabled result map recorded 192 accesses. '
              'Five-result arms additionally reported 1,280 filtered-join probes and 768 visits. For 1/2/5 results, '
              'head-serialization visits were 0/192/768 with no extra pairs and 0/288/1,152 with eight pairs. '
              'The added pairs also create an output group, so this is not a pure unrelated-state locality test.', '',
              'All instrumented compaction spools reported complete. Their decoded whole-arm transitions had no '
              'running-to-scheduled releases, repeated claims or terminal failures. Callback time and captured bytes '
              'are retained per arm in the raw records. This observes those compaction transitions, not every possible '
              'internal request retry or independent maintenance action.', '',
              'Recovery results and the first distinguishing update were independently compared with PostgreSQL. '
              'The runner measured cold time to ready and cold object traffic. It did not separately time the first '
              'update. Resource and latency values reflect this host and workload, including trace and, for the '
              'instrumented matrix, synchronous spool overhead. They do not establish provider cost, beyond-RAM '
              'behavior, cross-host fencing, hundreds of views or production readiness.', ''])
(root / 'read5-results.md').write_text('\n'.join(lines))
