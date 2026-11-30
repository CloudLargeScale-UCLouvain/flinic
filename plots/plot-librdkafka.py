import argparse
import re
from collections import defaultdict
import seaborn as sns
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import pandas as pd
import numpy as np
from tqdm import tqdm

sns.set_palette("colorblind")
sns.set_theme(style="whitegrid", font="serif", rc={"axes.edgecolor": 'black', "text.usetex": True,
              "pgf.rcfonts": False, "pgf.texsystem": "pdflatex",
              "text.latex.preamble": r"\usepackage[T1]{fontenc}\usepackage{libertine}",
              "font.serif": ["Linux Libertine O", "Linux Libertine", "Times"]})
FONT_SIZE = 10
plt.rcParams.update({
    'font.size': FONT_SIZE,
    'axes.titlesize': FONT_SIZE,
    'axes.labelsize': FONT_SIZE,
    'xtick.labelsize': FONT_SIZE,
    'ytick.labelsize': FONT_SIZE,
    'legend.fontsize': FONT_SIZE,
    'legend.title_fontsize': FONT_SIZE,
    'figure.titlesize': FONT_SIZE,
    'hatch.linewidth': 0.5
})
graph_legend_params = {"fancybox": 0, "framealpha": 1.0, "frameon": False}
graph_tick_params = {"direction": "in", "which": "both", "axis": "both", "grid_linestyle": "dotted",
                     "grid_color": "#444444", "bottom": True, "top": True, "left": True, "right": True}

# Per-thread CPU breakdown of two `perf script` captures (task-clock: each sample's period is exact CPU time).
# events: messages processed in the profiled window; n_threads: busiest threads kept per version.
INPUT_FORMAT = "perf_script"
RUNS = [
    {"label": "Original", "profile": "motivation/benchmark_original_test.perf",
     "events": 13_107_517, "n_threads": 2,
     "labels": {"rdk:broker1": "Broker", "benchmark_origi": "App."}},
    {"label": "Optimized", "profile": "motivation/benchmark_test.perf",
     "events": 28_558_315, "n_threads": 1,
     "labels": {"rdk:broker1": "Single"}},
]
PERIOD_MS = 0.1   # only used by INPUT_FORMAT="collapsed"

# per_million: CPU-ms per 10^6 messages (also per_event, per_event_ms, total_ms)
METRIC = "per_million"

# Idle and kernel housekeeping threads are dropped
THREAD_EXCLUDE = re.compile(r"^(swapper|kworker|migration|ksoftirqd|rcu_|perf-exec|"
                            r"kcompactd|kdevtmpfs|cpuhp|idle_inject)")

# Each sample goes to the first category matching its nearest frame (leaf first); order matters
CATEGORY_RULES = [
    # Bare atomics (refcounting, lock fast paths)
    ("Atomic ops",  re.compile(r"__aarch64_(swp|ldadd|ldset|ldclr|cas|ldeor)|cmpxchg|"
                               r"__atomic|atomic_(add|sub|inc|dec|fetch|cmpxchg|or|and|xor)")),
    # Spinlocks, futex, mutexes, rwsem
    ("Locks",       re.compile(r"queued_spin_lock|_raw_spin|spin_lock|spin_unlock|futex|"
                               r"lll_lock|lll_unlock|__lll_|pthread_mutex|osq_lock|rwsem|"
                               r"mutex_lock|mutex_unlock|down_|up_(read|write)")),
    # memcpy/memset, user<->kernel copies and page zeroing
    ("Memory copies", re.compile(r"__arch_copy_(to|from)_user|copyout|copyin|copy_user|"
                                 r"memcpy|memmove|memset|__memcpy|__memmove|__memset|"
                                 r"__check_object_size|__pi_clear|clear_page|"
                                 r"kernel_init_free_pages")),
    # glibc allocator
    ("Userspace heap", re.compile(r"_int_malloc|_int_free|_int_realloc|"
                                  r"__(GI___)?libc_(malloc|free|calloc|realloc|memalign)|"
                                  r"sysmalloc|malloc_consolidate|arena_for_chunk|unlink_chunk|"
                                  r"tcache|cfree|__malloc_|alloc_perturb")),
    # Page alloc/free, page faults, LRU, slab, skb release
    ("Kernel mem mgmt", re.compile(r"pagevec|rmqueue|release_pages|"
                                   r"page_|alloc_pages|get_free_pages|free_unref|"
                                   r"kmem|kmalloc|kfree|slab|vmalloc|"
                                   r"vfree|mmap|munmap|brk\b|do_anonymous|handle_mm|__do_fault|"
                                   r"do_page_fault|zap_pte|mod_lruvec|rmap|skb_release|"
                                   # page-fault trap entry
                                   r"el0_da|el0_ia|do_mem_abort|do_translation_fault|do_alignment")),
    # librdkafka wire parsing and message dispatch, plus the benchmark's own callback
    ("Kafka Protocol",    re.compile(r"rd_slice|uvarint|varint|rd_kafkap_|rd_kafka|rd_buf|rkbuf|"
                               r"rdkafka|rd_msg|crc32|crc_|benchmark_|\bmain\b|app_")),
]
OTHER = "Other"
# 'Other' (~0.1%, dynamic-linker start-up) is not plotted
CATEGORY_ORDER = [c for c, _ in CATEGORY_RULES]

# Hatches keep categories readable in grayscale; USE_COLOR=False gives white fills
USE_COLOR = True
HATCHES = ["///", "\\\\\\", "OOO","ooo", "...", ""]

# Strip the trailing -<pid>/<tid> from thread names
TID_SUFFIX_RE = re.compile(r"-?\d+/\d+$")

# perf-script sample header: comm, pid, optional tid, period (ns for task-clock)
PERF_HEADER_RE = re.compile(
    r"^(\S.*?)\s+(\d+)(?:/(\d+))?\s+(?:\[\d+\]\s+)?[\d.]+:\s+(\d+)\s+\S")


def classify(frames):
    # Nearest-frame-wins, from the leaf up
    for f in frames:
        for name, rx in CATEGORY_RULES:
            if rx.search(f):
                return name
    return OTHER


def thread_name(frame0):
    return TID_SUFFIX_RE.sub("", frame0).strip() or frame0


def load_collapsed(path):
    """thread -> category -> CPU ms, from a FlameGraph folded-stack file (PERIOD_MS per sample)."""
    per_thread = defaultdict(lambda: defaultdict(float))
    with open(path) as fh:
        for line in fh:
            line = line.rstrip("\n")
            if not line:
                continue
            try:
                stack, count = line.rsplit(" ", 1)
                count = float(count)
            except ValueError:
                continue
            frames = stack.split(";")
            per_thread[thread_name(frames[0])][classify(frames[1:] or frames)] += count * PERIOD_MS
    return per_thread


def load_perf_script(path):
    """thread -> category -> CPU ms, from raw `perf script` output (task-clock periods)."""
    per_thread = defaultdict(lambda: defaultdict(float))
    thread = None
    period_ms = 0.0
    frames = []

    def flush():
        if thread is not None and frames:
            per_thread[thread][classify(frames)] += period_ms

    with open(path) as fh:
        for line in fh:
            if not line.strip():            # blank line ends a sample
                flush()
                thread, frames = None, []
                continue
            m = PERF_HEADER_RE.match(line)
            if m and not line[0].isspace():  # header line (not indented)
                flush()
                comm, pid, tid, period = m.group(1), m.group(2), m.group(3), m.group(4)
                thread = f"{comm}-{pid}/{tid}" if tid else f"{comm}-{pid}/{pid}"
                period_ms = float(period) / 1e6
                frames = []
            elif thread is not None:         # indented stack frame line
                # "    7fa.. rd_kafka_broker_thread_main+0x.. (/usr/lib/librdkafka.so)"
                parts = line.split()
                if len(parts) >= 2:
                    frames.append(parts[1])
        flush()
    # collapse keys to display names (comm), merging same-name threads if any
    out = defaultdict(lambda: defaultdict(float))
    for raw, cats in per_thread.items():
        for c, v in cats.items():
            out[thread_name(raw)][c] += v
    return out


def load_profile(path):
    return (load_perf_script if INPUT_FORMAT == "perf_script" else load_collapsed)(path)


def plot_librdkafka():
    # Build one record per (version, kept thread, category).
    recs = []
    for run in RUNS:
        per_thread = load_profile(run["profile"])
        # drop idle/kernel housekeeping threads, then keep the n busiest by CPU time
        per_thread = {t: c for t, c in per_thread.items() if not THREAD_EXCLUDE.match(t)}
        ranked = sorted(per_thread.items(),
                        key=lambda kv: sum(kv[1].values()), reverse=True)
        kept = ranked[:run["n_threads"]]
        dropped = ranked[run["n_threads"]:]
        if dropped:
            lost = sum(sum(c.values()) for _, c in dropped)
            tot = sum(sum(c.values()) for _, c in ranked) or 1
            print(f"[{run['label']}] kept {[t for t, _ in kept]}; "
                  f"dropped {len(dropped)} thread(s) = {100*lost/tot:.1f}% of CPU time")
        for thr, cats in kept:
            for c in CATEGORY_ORDER:
                recs.append({"version": run["label"], "thread": thr, "category": c,
                             "ms": cats.get(c, 0.0), "events": run["events"]})
    df = pd.DataFrame(recs)
    if df.empty or df["ms"].sum() == 0:
        raise SystemExit("No CPU time parsed — check the profile paths/INPUT_FORMAT in RUNS.")

    # One column position per (version, thread) bar, grouped by version on the x-axis.
    bars = []   # (version, thread)
    for run in RUNS:
        for thr in df[df.version == run["label"]]["thread"].unique():
            bars.append((run["label"], thr))

    # Loaders already return CPU time in milliseconds; convert per chosen metric.
    if METRIC == "per_million":
        scale, ylabel = 1e6, r"CPU time / $10^6$ msg (ms)"        # ms per 1M events
    elif METRIC == "per_event":
        scale, ylabel = 1000.0, r"CPU time / event (\textmu s)"   # ms -> us, then /event
    elif METRIC == "per_event_ms":
        scale, ylabel = 1.0, "CPU time / event (ms)"
    elif METRIC == "total_ms":
        scale, ylabel = 1.0, "CPU time (ms)"
    else:
        raise SystemExit(f"Unknown METRIC={METRIC!r}")

    def value(version, thread, cat):
        row = df[(df.version == version) & (df.thread == thread) & (df.category == cat)]
        if row.empty:
            return 0.0
        v = row["ms"].iloc[0] * scale
        return v if METRIC == "total_ms" else v / row["events"].iloc[0]

    f, ax = plt.subplots(ncols=1, nrows=1, figsize=(4, 1))
    # One colour per version (same shades as plot_kafka_benchmark), categories told apart by hatch only.
    shades = sns.light_palette(sns.color_palette("colorblind")[2], n_colors=len(RUNS) + 1)[1:]
    version_color = {r["label"]: shades[i] for i, r in enumerate(RUNS)}
    bar_colors = [version_color[v] if USE_COLOR else "white" for v, _ in bars]

    # Position bars along y: small gap between bars, larger gap between version groups.
    y, group_centers, group_spans = [], [], []
    pos = 0.0
    prev_version = None
    for version, _ in bars:
        if prev_version is not None and version != prev_version:
            pos += 0.6
        y.append(pos)
        pos += 1.0
        prev_version = version
    y = np.array(y)

    left = np.zeros(len(bars))
    for i, cat in enumerate(CATEGORY_ORDER):
        vals = np.array([value(v, t, cat) for v, t in bars])
        ax.barh(y, vals, left=left,
                color=bar_colors,
                hatch=(HATCHES[i % len(HATCHES)] or None),
                edgecolor="black", linewidth=0.4, height=0.8, label=cat)
        left += vals

    # Thread labels per bar; version labels per group
    label_map = {r["label"]: r.get("labels", {}) for r in RUNS}
    ax.set_yticks(y)
    ax.set_yticklabels([label_map.get(v, {}).get(t, t) for v, t in bars])
    ax.invert_yaxis()   # first run (Original) on top
    ax.set_xticks(ax.get_xticks(), [f"{int(v)}" for v in ax.get_xticks()])
    for version in [r["label"] for r in RUNS]:
        idx = [i for i, (v, _) in enumerate(bars) if v == version]
        if idx:
            group_centers.append(y[idx].mean())
            group_spans.append(version)

    ax.set_ylabel(None)
    ax.set_xlabel(ylabel)
    ax.grid(True, axis="x")
    plt.subplots_adjust(wspace=0, hspace=0)

    # Legend shows hatches on white, since fill colour encodes the version, not the category.
    handles = [mpatches.Patch(facecolor="white", edgecolor="black", linewidth=0.4,
                              hatch=(HATCHES[i % len(HATCHES)] or None), label=cat)
               for i, cat in enumerate(CATEGORY_ORDER)]
    labels = CATEGORY_ORDER
    f.legend(handles, labels, title=None, loc='upper center', ncols=3,
             bbox_to_anchor=(0.5, 1.4), **graph_legend_params)
    ax.tick_params(**graph_tick_params)

    plt.savefig("plots/librdkafka.pdf", bbox_inches='tight')


if __name__ == "__main__":
    parser = argparse.ArgumentParser("librdkafka plotting script")
    parser.add_argument("--all", action="store_true",
                        help="if set, will generate all graphs regardless of the keywords")
    parser.add_argument('keywords', nargs="*",
                        help="every keyword specified will generate a plot")
    args = parser.parse_args()

    functions = {
        'librdkafka': plot_librdkafka
    }

    if args.all:
        to_generate = functions.keys()
        if len(args.keywords) > 0:
            print("Warning: --all is specified, keywords will be ignored")
    else:
        to_generate = args.keywords

    if len(to_generate) == 0:
        print("Nothing asked! Did you forgot an argument?")
        parser.print_help()
        exit()

    for keyword in tqdm(to_generate):
        if keyword in functions:
            functions[keyword]()
        else:
            print(f"!!! Unknown {keyword}")
