#!/usr/bin/env python3
"""Writes the two query traces from fixed seeds. Re-running reproduces identical files."""
import datetime as dt
import json
import pathlib
import random
import sys

SHIP_MIN = dt.date(1992, 1, 2)
SHIP_MAX = dt.date(1998, 12, 1)


def q(klass, ship_from, ship_to, disc_from, disc_to, qty_from, qty_to):
    return dict(klass=klass, ship_from=str(ship_from), ship_to=str(ship_to), disc_from=disc_from,
                disc_to=disc_to, qty_from=qty_from, qty_to=qty_to)


def rand_date(r, lo=SHIP_MIN, hi=SHIP_MAX):
    return lo + dt.timedelta(days=r.randrange((hi - lo).days + 1))


def paper_dec1998(r, n):
    """Distribution of the README commands: quantityToMax=50, discountToMax=1, Dec 1998 dates."""
    out = []
    for _ in range(n):
        ship_to = dt.date(1998, 12, 1) + dt.timedelta(days=r.randrange(30))
        out.append(q("paper_dec1998", dt.date(1998, 12, 1), ship_to, 0.0, r.uniform(0.0, 1.0), 1, r.randrange(1, 50)))
    return out


def narrow(r):
    """A selective predicate: a few days, a few discounts, a few quantities."""
    start = rand_date(r, SHIP_MIN, SHIP_MAX - dt.timedelta(days=60))
    days = r.choice([1, 3, 7, 14, 30])
    dlo = r.randrange(0, 9) / 100
    qlo = r.randrange(1, 40)
    return q("fresh", start, start + dt.timedelta(days=days), dlo, round(dlo + r.choice([0.01, 0.02]), 2),
             qlo, qlo + r.choice([2, 5, 10]))


def shrink(r, base):
    """A strict sub-interval of base in every dimension that has room."""
    lo, hi = dt.date.fromisoformat(base["ship_from"]), dt.date.fromisoformat(base["ship_to"])
    span = (hi - lo).days
    a = r.randrange(0, max(1, span // 3 + 1))
    b = r.randrange(0, max(1, span // 3 + 1))
    new_hi = max(lo + dt.timedelta(days=a), hi - dt.timedelta(days=b))
    disc_hi = base["disc_to"]
    if disc_hi - base["disc_from"] >= 0.01 and r.random() < 0.5:
        disc_hi = round(disc_hi - 0.01, 2)
    return q("contained", lo + dt.timedelta(days=a), new_hi, base["disc_from"], disc_hi,
             base["qty_from"] + (1 if base["qty_to"] > base["qty_from"] else 0), base["qty_to"])


def zipf(r, n, pool_size=30, s=1.1, repeat=0.5):
    """Zipfian popularity over a pool. Each draw is an exact repeat with this share, otherwise a narrowed variant."""
    pool = [narrow(r) for _ in range(pool_size)]
    weights = [1 / (i + 1) ** s for i in range(pool_size)]
    out = []
    for _ in range(n):
        base = r.choices(pool, weights=weights)[0]
        out.append(dict(base, klass="zipf_repeat") if r.random() < repeat else dict(shrink(r, base), klass="zipf_narrowed"))
    return out


def zipf_contained(r, n):
    """Popular regions, each draw a narrowed variant. Two variants can still coincide, so a few queries repeat exactly."""
    return zipf(r, n, repeat=0.0)


# name -> (seed, builder, query count). Seeds are fixed before any result exists.
TRACES = {
    "smoke_zipf_contained": (1006, zipf_contained, 50),
    "paper_table3": (1051, paper_dec1998, 100),
}

if __name__ == "__main__":
    OUT = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else "traces")
    OUT.mkdir(parents=True, exist_ok=True)
    for name, (seed, build, n) in TRACES.items():
        rng = random.Random(seed)
        with open(OUT / f"{name}.jsonl", "w") as f:
            for i, row in enumerate(build(rng, n)):
                f.write(json.dumps(dict(seq=i, **row), sort_keys=True) + "\n")
    print("wrote", len(TRACES), "traces to", OUT)
