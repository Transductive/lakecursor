# Streaming Cursors

A **streaming cursor** is a named projection of a reader's progress through
the history of a data source. The reader tells you *who* is consuming the
data. The cursor tells you *which kind of progress* you are following. Its
position tells you *how far* the reader had advanced when it last reported.

## One Reader, Several Cursors

Consider a Flink job called `orders-rollup` reading the `main` branch of
`sales.orders`. It finishes processing Iceberg snapshot **42** while its
last completed checkpoint still covers only **41**.

| Cursor | Question | Last reported position |
| --- | --- | --- |
| Processing | Which snapshot did the reader last finish processing? | 42 |
| Checkpoint | Which snapshot does the last completed checkpoint cover in full? | 41 |

If Flink confirms a checkpoint that includes **42**, the checkpoint cursor
advances even if the reader has processed no new data. The two cursors can
point to the same snapshot and still describe different events.

The [Flink adapter](../apache-flink/apache-iceberg/v2.0.x/README.md) can
report both positions without copying checkpoint state into Lakecursor.
Flink keeps the state needed to restore the job, including any unfinished
work. If a reader sends only [processing reports](protocol.md), Lakecursor
has no checkpoint position to show.

## Compaction with a Backlogged Reader

Before the next checkpoint completes, the table owner compacts small files
and another 8 MB arrives. The [revision graph](readers.md) shows this history
on `main`. The numbers are short labels for snapshot IDs. Follow the parent
links to establish order.

| Snapshot | Change | Reader or table position |
| --- | --- | --- |
| 41 | Starting point | Last completed checkpoint |
| 42 | Append 12 MB | Last fully processed snapshot |
| 43 | Compact existing files | Iceberg `replace` snapshot |
| 44 | Append 8 MB | Observed branch head |

The reader has **8 MB of processing lag** and **20 MB of checkpoint lag**.
Compaction adds a snapshot but no new rows. When the reader crosses **43**,
its processing lag falls from two snapshots to one and stays at 8 MB.

Now suppose the table owner plans to
[expire snapshots](https://iceberg.apache.org/docs/1.10.2/maintenance/#expire-snapshots)
through **42**. To resume from **41**, an incremental reader that follows
parent links must be able to walk from **44** back through **43** and **42**
to **41**. Even keeping **41** would leave a gap if **42** expired.

### Checking the Recovery Path

1. **Identify the readers that may resume.** Include paused jobs and any
   older savepoints you intend to restore. Check their recovery positions
   with the engine, especially when reports are stale or missing.
2. **Trace each recovery path.** In **Datasets**, open the table and use
   **Consumer** to find each reader on its branch. Compare its processed and
   checkpoint positions with the branch head. In this example, even a reader
   that reaches **44** may still need the path back to **41**.
3. **Verify the retention plan in Iceberg.** Check the current branch history
   and keep the snapshots and files each reader needs for replay. If you
   cannot verify a required link, defer expiration until you can confirm
   the recovery path or the reader has a newer usable checkpoint.

Lakecursor does not pin snapshots or run maintenance. Its history can outlive
an Iceberg snapshot. In the [maintenance test](testing.md), the overview can
still calculate lag after a confirmed expiration sets `checkpoint_expired`.
Conversely, a gap in [Lakecursor's own history](storage.md) can make lag
unknown while the snapshot is still available in Iceberg.

## Following the Same Data Across Sources

A Kafka consumer group's committed position is a set of partition offsets.
An Iceberg reader's position is a snapshot in a branch's history.
To compare the two, you need evidence of which records reached the table.

For an [AutoMQ Table Topic](kafka.md), Lakecursor links a verified range of
partition offsets to the Iceberg snapshot that first wrote those records.
You can then check whether a consumer group has committed through that batch
and whether a table reader has processed the corresponding snapshot. A later
compaction does not reassign the offsets to the rewritten snapshot.
