# RecSysBatch Resources

## Knowledge

### Dataset
- [MovieLens — GroupLens](https://grouplens.org/datasets/movielens/)
  Canonical recommender dataset. Use for: the activity data we process.
- [MovieLens 32M README](https://files.grouplens.org/datasets/movielens/ml-32m-README.html)
  32,000,204 ratings; `ratings.csv` ≈ 900 MB; columns `userId,movieId,rating,timestamp`. Use for: schema + scale.
- [MovieLens 25M README](https://files.grouplens.org/datasets/movielens/ml-25m-README.html)
  Smaller alternative (zip 262 MB) if 32M is too big to start.

### Concurrency primitives (primary — Python docs)
- [`concurrent.futures`](https://docs.python.org/3/library/concurrent.futures.html) — Thread/Process pools.
- [David Beazley — *Understanding the Python GIL*](https://www.dabeaz.com/python/UnderstandingGIL.pdf) ([video](https://www.youtube.com/watch?v=Obt-vMVdM8s), [interactive viz](http://www.dabeaz.com/GIL/)) — the canonical explanation of *why* threads help I/O but not CPU. Use for: Lesson 3 (threads-for-disk-I/O) and the Phase 2 race.
- [`multiprocessing`](https://docs.python.org/3/library/multiprocessing.html) — processes, pickling, start methods, `shared_memory`.
- [`asyncio` queues](https://docs.python.org/3/library/asyncio-queue.html) — bounded `Queue` for backpressure.
- [`asyncio` Semaphore / sync primitives](https://docs.python.org/3/library/asyncio-sync.html) — bounded concurrency.
- [`threading`](https://docs.python.org/3/library/threading.html) — `Lock`, shared state, races.

### Large-data batch technique
- [pandas — *Scaling to large datasets*](https://pandas.pydata.org/docs/user_guide/scale.html) — **primary** for Phase 1. Chunking, "use less memory," and the explicit warning that `groupby()` is hard chunkwise (= our boundary carry-over). Use for: Lessons 2–3.
- [pandas `read_csv` chunksize](https://pandas.pydata.org/docs/reference/api/pandas.read_csv.html) — the API: `chunksize` returns a `TextFileReader` iterator of DataFrames.
- [Chunking large CSVs for multiprocessing](https://www.pythontutorials.net/blog/chunking-data-from-a-large-file-for-multiprocessing/) — chunk + pool pattern (how-to).
- [Handling large datasets on normal machines](https://www.geeksforgeeks.org/data-analysis/handling-large-datasets-efficiently-on-non-super-computers/) — memory-bounded strategies (how-to).

## Wisdom (Communities)
- [r/dataengineering](https://www.reddit.com/r/dataengineering/) — batch pipeline design, memory/backpressure critique.
- [r/learnpython](https://www.reddit.com/r/learnpython/) — mental-model checks, code review.
- [Python Discord](https://www.pythondiscord.com/) — real-time help on deadlocks, pickling, cancellation bugs.

## Gaps
- No chosen recommender reference yet — keep it to item-item co-occurrence; add a source only if matrix factorization becomes a stretch goal.
