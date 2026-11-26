import statistics
import time
import newton_db as db

c = db.connect(":memory:")
c.executemany("INSERT INTO messages (server, channel, sender, direction, text, ts_utc, ts_quebec) VALUES (?, ?, ?, ?, ?, ?, ?)",
    (("net", f"#{i % 8}", "nick", "outbound" if i % 43 == 0 else "inbound",
      f"message {i}", f"{i:08}", f"{i:08}") for i in range(160000)))
c.commit()

def bench():
    values = []
    for direction in ("", "AND direction='outbound'"):
        q = f"SELECT text FROM messages WHERE server=? AND channel=? {direction} ORDER BY id DESC LIMIT 20"
        args = ("net", "#3")
        expect = c.execute(q, args).fetchall()
        times = []
        for i in range(5):
            start = time.perf_counter()
            for j in range(100):
                assert c.execute(q, args).fetchall() == expect
            times.append((time.perf_counter()-start)*10)
        values.append((statistics.median(times), expect))
    return values

after = bench()
for index in ("idx_messages_channel_latest", "idx_messages_channel_outbound"):
    c.execute(f"DROP INDEX {index}")
before = bench()
for (time_a, rows_a), (time_b, rows_b) in zip(after, before):
    assert rows_a == rows_b
    print(f"{time_b:.6f} -> {time_a:.6f} ms; {time_b / time_a:.1f}x")
