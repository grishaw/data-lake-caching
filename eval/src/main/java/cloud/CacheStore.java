package cloud;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.LinkedList;
import java.util.List;

/**
 * Bounded entry store around the original ConditionValues list.
 * Containment lookup is the original Benchmark.getFilesFromCache, unchanged.
 * Sizes are bytes of a defined serialized form, so a budget means the same thing for every method.
 */
final class CacheStore {
    /** Two ISO dates (10 bytes each), two doubles, two ints. */
    static final int PREDICATE_BYTES = 10 + 10 + 8 + 8 + 4 + 4;
    static final int PER_STRING_OVERHEAD = 4;

    final LinkedList<Benchmark.ConditionValues> entries = new LinkedList<>();
    private final long capacityBytes;
    private final double w1;
    private final double w2;
    private long usedBytes = 0;
    long evictions = 0;
    long rejectedTooLarge = 0;

    CacheStore(long capacityBytes, double w1, double w2) {
        this.capacityBytes = capacityBytes;
        this.w1 = w1;
        this.w2 = w2;
    }

    long usedBytes() {
        return usedBytes;
    }

    static long entryBytes(Benchmark.ConditionValues e) {
        long total = PREDICATE_BYTES;
        for (String f : e.files) {
            total += PER_STRING_OVERHEAD + (f == null ? 0 : f.getBytes(StandardCharsets.UTF_8).length);
        }
        return total;
    }

    /** Original containment rule: smallest coverage among entries that contain the query. */
    List<String> lookupContained(Benchmark.ConditionValues query) {
        List<String> files = Benchmark.getFilesFromCache(entries, query);
        // with both weights 0 every score ties and the oldest entry goes, so moving the used entry to the end makes eviction LRU
        if (files != null && w1 == 0 && w2 == 0) {
            int used = 0;
            for (Benchmark.ConditionValues e : entries) {
                if (e.files == files) break;
                used++;
            }
            entries.add(entries.remove(used));
        }
        return files;
    }

    /** Exact-predicate rule, using the original equals. */
    List<String> lookupExact(Benchmark.ConditionValues query) {
        for (Benchmark.ConditionValues e : entries) {
            if (e.equals(query)) return e.files;
        }
        return null;
    }

    boolean hasExact(Benchmark.ConditionValues query) {
        return lookupExact(query) != null;
    }

    /** Whether this exact entry is still stored: a new entry can be its own eviction victim, or be too large to admit. */
    boolean holds(Benchmark.ConditionValues entry) {
        for (Benchmark.ConditionValues e : entries) {
            if (e == entry) return true;
        }
        return false;
    }

    /** Adds the entry, then evicts by Eq. 5 until the budget holds. Returns entries evicted by this put. */
    int put(Benchmark.ConditionValues entry) {
        long size = entryBytes(entry);
        if (capacityBytes >= 0 && size > capacityBytes) {
            rejectedTooLarge++;
            return 0;
        }
        entries.add(entry);
        usedBytes += size;
        int evicted = 0;
        while (capacityBytes >= 0 && usedBytes > capacityBytes) {
            removeLowestScore();
            evicted++;
        }
        evictions += evicted;
        return evicted;
    }

    /** Eq. 1: product of interval widths in raw units. */
    static double volume(Benchmark.ConditionValues e) {
        double days = LocalDate.parse(e.shipDateTo).toEpochDay() - LocalDate.parse(e.shipDateFrom).toEpochDay();
        return days * (e.discountTo - e.discountFrom) * (e.quantityTo - e.quantityFrom);
    }

    /** Eq. 5, with a metric that has no spread contributing 0. */
    static double score(double w1, double w2, double volume, double vMin, double vMax,
                        double coverage, double covMin, double covMax) {
        double v = vMax > vMin ? (volume - vMin) / (vMax - vMin) : 0.0;
        double c = covMax > covMin ? 1.0 - (coverage - covMin) / (covMax - covMin) : 0.0;
        return w1 * v + w2 * c;
    }

    // shortcut: linear scan instead of the paper's heap, overstates eviction cost for large caches; use a heap if a cache exceeds a few thousand entries
    private void removeLowestScore() {
        double vMin = Double.POSITIVE_INFINITY, vMax = Double.NEGATIVE_INFINITY;
        double cMin = Double.POSITIVE_INFINITY, cMax = Double.NEGATIVE_INFINITY;
        for (Benchmark.ConditionValues e : entries) {
            double v = volume(e);
            double c = e.files.size();
            vMin = Math.min(vMin, v);
            vMax = Math.max(vMax, v);
            cMin = Math.min(cMin, c);
            cMax = Math.max(cMax, c);
        }
        int victim = -1, i = 0;
        double lowest = Double.POSITIVE_INFINITY;
        for (Benchmark.ConditionValues e : entries) {
            double g = score(w1, w2, volume(e), vMin, vMax, e.files.size(), cMin, cMax);
            // ties go to the oldest entry
            if (g < lowest) {
                lowest = g;
                victim = i;
            }
            i++;
        }
        usedBytes -= entryBytes(entries.remove(victim));
    }

    /** Self-check, run by build.sh: with room for two of three entries, each policy must drop the entry Eq. 5 names. */
    public static void main(String[] args) {
        for (int coverage = 0; coverage < 2; coverage++) {
            Benchmark.ConditionValues wide = new Benchmark.ConditionValues("1998-01-01", "1998-01-31", 0, 0.1, 1, 50, Arrays.asList("a", "b", "c"));
            Benchmark.ConditionValues narrow = new Benchmark.ConditionValues("1998-01-01", "1998-01-02", 0, 0.01, 1, 2, Arrays.asList("a"));
            Benchmark.ConditionValues middle = new Benchmark.ConditionValues("1998-01-01", "1998-01-11", 0, 0.05, 1, 10, Arrays.asList("a", "b"));
            CacheStore store = new CacheStore(entryBytes(wide) + entryBytes(middle), 1 - coverage, coverage);
            store.put(wide);
            store.put(narrow);
            store.put(middle);
            // volume drops the narrowest predicate, coverage drops the longest file list
            Benchmark.ConditionValues dropped = coverage == 0 ? narrow : wide;
            if (store.entries.size() != 2 || store.holds(dropped)) throw new AssertionError("wrong eviction, coverage weight " + coverage);
            if (coverage == 1) {
                // LRU: the older entry was just used, so the unused one goes
                CacheStore lru = new CacheStore(entryBytes(wide) + entryBytes(middle), 0, 0);
                lru.put(wide);
                lru.put(narrow);
                lru.lookupContained(new Benchmark.ConditionValues("1998-01-10", "1998-01-20", 0, 0.05, 1, 10, null));
                lru.put(middle);
                if (!lru.holds(wide) || lru.holds(narrow)) throw new AssertionError("wrong LRU eviction");
            }
        }
        System.out.println("eviction check passed");
    }
}
