import argparse
import os
import seaborn as sns
import matplotlib.pyplot as plt
import pandas as pd
import numpy as np
from tqdm import tqdm

sns.set_palette("colorblind")
sns.set_theme(style="whitegrid", font="serif", rc={"axes.edgecolor": 'black', "text.usetex": True,
              "pgf.rcfonts": False, "pgf.texsystem": "pdflatex",
              "text.latex.preamble": r"\usepackage[T1]{fontenc}\usepackage{libertine}\usepackage[varqu]{zi4}",
              "font.serif": ["Linux Libertine O", "Linux Libertine", "Times"]})
FONT_SIZE=10
plt.rcParams.update({
    'font.size': FONT_SIZE,
    'axes.titlesize': FONT_SIZE,
    'axes.labelsize': FONT_SIZE,
    'xtick.labelsize': FONT_SIZE,
    'ytick.labelsize': FONT_SIZE,
    'legend.fontsize': FONT_SIZE,
    'legend.title_fontsize': FONT_SIZE,
    'figure.titlesize': FONT_SIZE
})

graph_legend_params = {"fancybox": 0, "framealpha": 1.0, "frameon": False}
graph_tick_params = {"direction": "in", "which": "both", "axis": "both", "grid_linestyle": "dotted",
                     "grid_color": "#444444", "bottom": True, "top": True, "left": True, "right": True}

RESULTS_DIR = "results-csv/latency"

# Variant names as written by scripts/latency.npf (rdma_* match the bin_latency binaries)
VARIANT_NAMES = {
    "vanilla": "Vanilla",
    "rdma_noshuffle": "Sel + proj",
    "rdma": "All + shuffle",
    "rdma_dkg": "All + shuffle + DKG",
}


def _csv_path(variant, rate, fmb, fmw, linger, batch=16):
    # Written by scripts/latency.npf
    return os.path.join(RESULTS_DIR,
                        f"latency-{variant}-rate{rate}-fmb{fmb}-fmw{fmw}-linger{linger}"
                        f"-batch{batch}.csv")


def _load_series(path, skip=0, percentile=99):
    """One raw latency value (ms) per line; trim the warmup and the tail above `percentile`."""
    if not os.path.exists(path):
        print(f"!!! missing {path}")
        return None
    values = np.atleast_1d(np.loadtxt(path, dtype=float))
    values = values[skip:]
    if values.size == 0:
        print(f"!!! empty {path}")
        return None
    cutoff = np.percentile(values, percentile)
    return values[values < cutoff]


def _load_raw(path, skip=0):
    """One raw latency value (ms) per line; trim the warmup only (no tail cutoff)."""
    if not os.path.exists(path):
        print(f"!!! missing {path}")
        return None
    values = np.atleast_1d(np.loadtxt(path, dtype=float))
    values = values[skip:]
    if values.size == 0:
        print(f"!!! empty {path}")
        return None
    return values


def print_latency_summary(rate=1000, fmb=1, fmw=500, linger=5, batch=16, skip=0):
    """Print mean/median/p95/p99/max latency per pipeline variant at a fixed operating point."""
    rows = []
    for variant, label in VARIANT_NAMES.items():
        s = _load_raw(_csv_path(variant, rate, fmb, fmw, linger, batch), skip)
        if s is None:
            continue
        rows.append({
            "Variant": label,
            "N": s.size,
            "Mean [ms]": np.mean(s),
            "Median [ms]": np.median(s),
            "p90 [ms]": np.percentile(s, 90),
            "p95 [ms]": np.percentile(s, 95),
            "p99 [ms]": np.percentile(s, 99),
            "Max [ms]": np.max(s),
        })
    if not rows:
        print("Nothing to summarize")
        return
    df = pd.DataFrame(rows)
    print(df.to_string(index=False, float_format=lambda x: f"{x:.3f}"))


def _ecdf(df, series_col, series_order, xlabel, outfile, xlim=None, xticks=None, legend_loc="lower right"):
    f, ax = plt.subplots(ncols=1, nrows=1, figsize=(1.75, 1.5))
    sns.ecdfplot(ax=ax, data=df, x="Latency", hue=series_col, hue_order=series_order,
                 palette="colorblind")
    ax.set_xlabel(xlabel)
    ax.set_ylabel("Cumulative distribution")
    ax.grid(True)
    if xlim:
        ax.set_xlim(xlim)
    if xticks is not None:
        ax.set_xticks(xticks)
    ax.tick_params(**graph_tick_params)
    if legend_loc == "top":
        # ecdfplot's legend handles are only reachable through the Legend object
        legend = ax.get_legend()
        handles = legend.legend_handles
        labels = [t.get_text() for t in legend.get_texts()]
        legend.remove()
        f.legend(handles, labels, title=None, loc='upper center', ncols=len(labels),
                 bbox_to_anchor=(0.5, 1.15), **graph_legend_params)
    else:
        sns.move_legend(ax, legend_loc, title=None, **graph_legend_params)
    plt.savefig(outfile, bbox_inches='tight')
    plt.close(f)


def plot_latency_variants(rate=1000, fmb=1, fmw=500, linger=5, batch=16,
                          percentile=99, skip=0, xlim=None):
    """ECDF of latency per pipeline variant, at a fixed operating point."""
    frames = []
    for variant, label in VARIANT_NAMES.items():
        s = _load_series(_csv_path(variant, rate, fmb, fmw, linger, batch), skip, percentile)
        if s is not None:
            frames.append(pd.DataFrame({"Latency": s, "Variant": label}))
    if not frames:
        print("Nothing to plot for variants")
        return
    df = pd.concat(frames, ignore_index=True)
    order = [VARIANT_NAMES[v] for v in VARIANT_NAMES if VARIANT_NAMES[v] in df["Variant"].unique()]
    _ecdf(df, "Variant", order, "Latency [ms]",
          f"plots/latency-variants-rate{rate}-fmb{fmb}-fmw{fmw}-linger{linger}-batch{batch}.pdf", xlim)


def plot_latency_fetch_min_bytes(rate=1000, fmw=500, linger=5, batch=16, variant="vanilla",
                                 fmb_values=(1, ), percentile=99, skip=0, xlim=None):
    """ECDF of latency for several fetch.min.bytes values (fixed variant)."""
    frames = []
    order = []
    for fmb in fmb_values:
        s = _load_series(_csv_path(variant, rate, fmb, fmw, linger, batch), skip, percentile)
        if s is not None:
            label = f"{fmb} B"
            frames.append(pd.DataFrame({"Latency": s, "fetch.min.bytes": label}))
            order.append(label)
    if not frames:
        print("Nothing to plot for fetch.min.bytes sweep")
        return
    df = pd.concat(frames, ignore_index=True)
    _ecdf(df, "fetch.min.bytes", order, "Latency [ms]",
          f"plots/latency-fmb-{variant}-rate{rate}-fmw{fmw}-linger{linger}.pdf", xlim)


def plot_latency_linger(rate=1000, fmb=1, fmw=500, batch=16, variant="vanilla",
                        linger_values=(0, 100, 500), percentile=100, skip=0, xlim=None):
    """ECDF of latency for several linger.ms values (fixed variant)."""
    frames = []
    order = []
    for linger in linger_values:
        s = _load_series(_csv_path(variant, rate, fmb, fmw, linger, batch), skip, percentile)
        if s is not None:
            label = f"{linger} ms"
            frames.append(pd.DataFrame({"Latency": s, "linger.ms": label}))
            order.append(label)
    if not frames:
        print("Nothing to plot for linger sweep")
        return
    df = pd.concat(frames, ignore_index=True)
    _ecdf(df, "linger.ms", order, "Latency [ms]",
          f"plots/latency-linger-{variant}-rate{rate}-fmb{fmb}-fmw{fmw}.pdf", xlim)


def plot_latency_batch(rate=200000, fmb=1, fmw=4096, linger=5, variant="rdma",
                       batch_values=(16, 64, 256, 1024), percentile=100, skip=0, xlim=None,
                       include_vanilla=True):
    """ECDF of latency for several ingestion BATCH_SIZE values (RDMA path), with the vanilla baseline."""
    frames = []
    order = []
    if include_vanilla:
        s = _load_series(_csv_path("vanilla", rate, fmb, fmw, linger), skip, percentile)
        if s is not None:
            frames.append(pd.DataFrame({"Latency": s, "batch size": "Vanilla"}))
            order.append("Vanilla")
    for batch in batch_values:
        s = _load_series(_csv_path(variant, rate, fmb, fmw, linger, batch), skip, percentile)
        if s is not None:
            label = f"{batch}"
            frames.append(pd.DataFrame({"Latency": s, "batch size": label}))
            order.append(label)
    if not frames:
        print("Nothing to plot for batch sweep")
        return
    df = pd.concat(frames, ignore_index=True)
    _ecdf(df, "batch size", order, "Latency [ms]",
          f"plots/latency-batch-{variant}-rate{rate}.pdf", xlim)


OPERATING_POINTS = [
    ("Low latency", 1, 1),
    ("Throughput", 1000000, 1000),
]


def plot_latency_operating_points(rate=50000, linger=5, batch=8096,
                                  rdma_variant="rdma_noselection_noprojection_noshuffle",
                                  percentile=99, skip=0, xlim=None):
    """One ECDF per (fetch.min.bytes, fetch.max.wait.ms) operating point: Vanilla vs FliNIC."""
    for label, fmb, fmw in OPERATING_POINTS:
        frames = []
        order = []
        s = _load_series(_csv_path("vanilla", rate, fmb, fmw, linger, batch), skip, percentile)
        if s is not None:
            frames.append(pd.DataFrame({"Latency": s, "Variant": "Vanilla"}))
            order.append("Vanilla")
        s = _load_series(_csv_path(rdma_variant, rate, fmb, fmw, linger, batch), skip, percentile)
        if s is not None:
            frames.append(pd.DataFrame({"Latency": s, "Variant": "FliNIC"}))
            order.append("FliNIC")
        if len(frames) < 2:
            print(f"!!! skipping {label} (fmb={fmb}, fmw={fmw}): missing data for at least one side")
            continue
        df = pd.concat(frames, ignore_index=True)
        safe_label = label.lower().replace(" ", "-")
        _ecdf(df, "Variant", order, "Latency [ms]",
            f"plots/latency-point-{safe_label}-rate{rate}.pdf", xlim=(0, 5),
            xticks=range(0, 6, 1), legend_loc="top")


def plot_latency_fmb_diff(rate=50000, fmw=1000, linger=5, batch=8096,
                          rdma_variant="rdma_noselection_noprojection_noshuffle",
                          skip=0, fmb_values=tuple(2**k for k in range(0, 21))):
    """Mean latency gap (FliNIC - Vanilla) and relative overhead vs fetch.min.bytes, untrimmed means."""
    rows = []
    for fmb in fmb_values:
        v = _load_raw(_csv_path("vanilla", rate, fmb, fmw, linger, batch), skip)
        r = _load_raw(_csv_path(rdma_variant, rate, fmb, fmw, linger, batch), skip)
        if v is None or r is None:
            print(f"!!! skipping fmb={fmb}: missing data for at least one side")
            continue
        rows.append({"fmb": fmb, "Vanilla": np.mean(v), "FliNIC": np.mean(r),
                     "diff": np.mean(r) - np.mean(v)})
    if not rows:
        print("Nothing to plot for fmb diff")
        return
    df = pd.DataFrame(rows).sort_values("fmb")
    # Relative overhead: ratio of means (the two runs are not paired per sample)
    df["pct"] = 100 * df["diff"] / df["Vanilla"]
    print(df)

    f, ax = plt.subplots(ncols=1, nrows=1, figsize=(1.75, 1.5))
    ax2 = ax.twinx()
    ax.plot(df["fmb"], df["diff"], marker="o", markersize=3, color='#333333', label="Gap")
    ax2.plot(df["fmb"], df["pct"], marker="s", markersize=3, linestyle="--",
             color='#888888', label="Overhead")
    ax.set_xscale("log", base=2)
    # Matching tick counts on both axes so they share one grid
    ax.set_ylim(0, 12)
    ax.set_yticks(range(0, 13, 2))
    ax2.set_ylim(0, 60)
    ax2.set_yticks(range(0, 61, 10))
    ax.set_xlim(fmb_values[0], fmb_values[-1])
    ax.set_xticks([2**k for k in range(0, 21, 5)])
    ax.set_xlabel(r"\texttt{fetch.min.bytes} [B]")
    ax.set_ylabel("Mean latency gap [ms]")
    ax2.set_ylabel(r"FliNIC overhead [\%]")
    ax.grid(True)
    ax2.grid(False)
    ax.tick_params(**{**graph_tick_params, "right": False})
    ax2.tick_params(**{**graph_tick_params, "left": False, "bottom": False, "top": False})
    h1, l1 = ax.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    f.legend(h1 + h2, l1 + l2, loc='upper center', ncols=2,
             bbox_to_anchor=(0.5, 1.15), **graph_legend_params)
    plt.savefig(f"plots/latency-fmb-diff-rate{rate}-fmw{fmw}.pdf", bbox_inches='tight')
    plt.close(f)


if __name__ == "__main__":
    parser = argparse.ArgumentParser("latency plotting script")
    parser.add_argument("--all", action="store_true",
                        help="if set, will generate all graphs regardless of the keywords")
    parser.add_argument('keywords', nargs="*",
                        help="every keyword specified will generate a plot")
    args = parser.parse_args()

    functions = {
        'variants': plot_latency_variants,
        'fmb': plot_latency_fetch_min_bytes,
        'linger': plot_latency_linger,
        'batch': plot_latency_batch,
        'points': plot_latency_operating_points,
        'fmb-diff': plot_latency_fmb_diff,
        'summary': print_latency_summary,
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
