"""What every program here lives through, and how it is checked. The library brings the calls."""
import sys, threading, time

PARTITIONS, FIRST, EACH, MORE = 6, 5000, 500, 100
KINDS = ["gzip", "snappy", "lz4", "zstd"]


def record(n):
    return f"key-{n % 97}".encode(), f"value {n}".encode(), [("number", str(n).encode())]


class Story:
    """The first line names the library, then one line for each step as it begins, and the last one is "passed"."""

    def __init__(self, name, version):
        self.address, self.topic, self.group = sys.argv[1], f"clients.{name}", f"clients.{name}.readers"
        self.written = 0
        print(name, version, "Python", flush=True)

    def step(self, name):
        print(name, flush=True)

    def next(self, count):
        self.written += count
        return range(self.written - count, self.written)

    def read(self, numbers, members, member):
        """Lets so many members read in threads of their own, until everything is there."""
        seen, failed = Seen(numbers), []

        def run(number):
            try:
                member(seen, number, members)
            except BaseException as error:
                failed.append(error)

        threads = [threading.Thread(target=run, args=[number]) for number in range(members)]
        [thread.start() for thread in threads]
        [thread.join() for thread in threads]
        if failed:
            raise failed[0]
        seen.check(members)

    def moment(self):
        """A time in milliseconds that no record has: everything before it is older, everything after it is younger."""
        time.sleep(0.05)
        now = time.time_ns() // 1_000_000
        time.sleep(0.05)
        return now


class Seen:
    """What a group has read. Each member gets the records of a key in their order, and none twice. A partition that is handed out anew begins where the group
    has confirmed, so a second member may get a record again, and so may the same one after `begin`."""

    def __init__(self, numbers):
        self.all, self.left, self.last, self.members, self.lock = set(numbers), set(numbers), {}, set(), threading.Lock()
        self.end = time.monotonic() + 40

    def begin(self, member):
        with self.lock:
            self.last = {place: n for place, n in self.last.items() if place[0] != member}

    def add(self, member, key, value, headers):
        n = int(value.split()[1])
        with self.lock:
            assert (key, value, headers) == record(n), f"record {n} came back as {key} {value} {headers}"
            last = self.last.get((member, key), -1)
            assert n in self.all and last < n, f"record {n} of {key} came to member {member} after {last}"
            self.last[member, key] = n
            self.left.discard(n)
            self.members.add(member)
            if not self.left:
                self.end = time.monotonic() + 1  # A second longer, for what should not come any more.

    def on(self):
        return time.monotonic() < self.end

    def pace(self, members):
        """Slow as long as somebody is missing, so that the first one does not read everything before the second one is there."""
        return 0.01 if len(self.members) < members else 0

    def check(self, members):
        assert not self.left, f"{len(self.left)} records are missing, the first is {min(self.left)}"
        assert len(self.members) == members, f"{len(self.members)} of {members} members have read something"
