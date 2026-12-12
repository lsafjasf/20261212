# 20261212

Repository initialized for 20261212.

## String Pool

`string_pool.py` implements a string pool supporting duplicates,
cross-references and partial resolution with missing roots.

- Reference syntax: `${id}` expands entry `id`; `$${` is a literal `${`
  (legal text round-trips 100%).
- Duplicates: identical content may live under many ids; re-adding an id
  is recorded in `pool.conflicts` (last write wins).
- Dangling references: `pool.dangling_references()` identifies every
  reference to a missing id; `pool.resolve_partial(eid)` resolves what is
  available and keeps placeholders for missing roots.
- Healthy strings: `pool.is_healthy(eid)` / `pool.healthy_ids()` — entries
  with no missing deps and no cycles resolve standalone via
  `pool.resolve(eid)`.

```python
from string_pool import StringPool

pool = StringPool()
pool.load({"name": "world", "greet": "hello ${name}!"})
pool.resolve("greet")          # "hello world!"
```

### Verification

- `python3 -m unittest discover -s tests` — 19 unit tests.
- `python3 benchmarks/bench_string_pool.py` — 300k entries: load ~0.43 s
  (limit 4 s), peak RSS ~159 MB (limit 512 MB), memory overhead ~0.7% over
  raw text (limit 15%), dangling-reference recall 100%.
