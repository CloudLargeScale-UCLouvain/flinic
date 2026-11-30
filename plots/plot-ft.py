"""Fault-tolerance figures (./run_ft.sh): input, output and CPU over time, with a TaskManager killed mid-run.
Paper figure: python3 plots/plot-ft.py --paper q3:long1:1:0 q11:long3:2:1 --kill-at 100"""
import argparse
import seaborn as sns
import matplotlib.pyplot as plt
import pandas as pd
import numpy as np

sns.set_palette("colorblind")
sns.set_theme(style="whitegrid", font="serif", rc={"axes.edgecolor": 'black', "text.usetex": True,
              "pgf.rcfonts": False, "pgf.texsystem": "pdflatex",
              "text.latex.preamble": r"\usepackage[T1]{fontenc}\usepackage{libertine}",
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
    'figure.titlesize': FONT_SIZE,
    'hatch.linewidth': 0.5
})
graph_legend_params = {"fancybox": 0, "framealpha": 1.0, "frameon": True, "edgecolor": "none"}
graph_tick_params = {"direction": "in", "which": "both", "axis": "both", "grid_linestyle": "dotted",
                     "grid_color": "#444444", "bottom": True, "top": True, "left": True, "right": True}

SYSTEMS = {"flinic": ("ft", "FliNIC"), "vanilla": ("ft-vanilla", "Vanilla")}
# The vanilla Kafka source is chained before the filter, so it counts raw events.
IN_LABEL = {"flinic": "Input\n[k e/s]", "vanilla": "Input, raw\n[k e/s]"}
STEADY = (20, 120)  # warm-up done .. generator stopped (GEN_DURATION)


def series(df, kill_at, t_max=120, run_index=None):
    run = df[df["KILL_AT"] == kill_at] if "KILL_AT" in df.columns else df
    if "run_index" in run.columns:
        run = run[run["run_index"] == (run["run_index"].max() if run_index is None else run_index)]
    run = run.groupby("TLOAD").mean(numeric_only=True).reset_index().sort_values("TLOAD")
    # Stop where verification cancels the job (checkpoint count resets), before the batch reference runs.
    ckpts = run["y_FT-CKPTS"].values
    end = next((i for i in range(1, len(ckpts)) if ckpts[i] == 0 and ckpts[:i].max() > 0), len(ckpts))
    run = run.iloc[:end]
    # Plotted window only: the cancel at verification can reset counters into one huge delta
    return run[run["TLOAD"] <= t_max]


def plot_ft(system, prefix, kill_at, baseline, query="q3"):
    colors = sns.color_palette("colorblind")
    # q3 emits ~80k rows/s; q11 only a few hundred
    out_div, out_label = (1e3, "Output\n[k rows/s]") if query == "q3" else (1, "Output\n[rows/s]")
    df = pd.read_csv(f"results-csv/{prefix}-TLOAD.csv")
    s = series(df, kill_at)
    t = s["TLOAD"].values

    f, axes = plt.subplots(3, 1, figsize=(5, 3.4), sharex=True)
    ax_in, ax_out, ax_cpu = axes
    if baseline and "KILL_AT" in df.columns and (df["KILL_AT"] == 0).any():
        b = series(df, 0)
        ax_in.plot(b["TLOAD"], b["y_FT-SRC-RATE"] / 1e3, color="#bbbbbb", lw=0.8, label="No failure")
        ax_out.plot(b["TLOAD"], b["y_FT-SINK-RATE"] / out_div, color="#bbbbbb", lw=0.8)
    ax_in.plot(t, s["y_FT-SRC-RATE"] / 1e3, color=colors[1], lw=1, label="TM killed")
    ax_out.plot(t, s["y_FT-SINK-RATE"] / out_div, color=colors[1], lw=1)
    ax_cpu.plot(t, s["y_host-CPUSUM"] / 100, color=colors[0], lw=1, label="Host (Flink)")
    ax_cpu.plot(t, s["y_bf-CPUSUM"] / 100, color=colors[2], lw=1, label="SmartNIC")

    # Job not running: from the kill until every task runs again.
    down = s["y_FT-RUNNING"].values < 0.5
    for ax in axes:
        ax.fill_between(t, 0, 1, where=down, transform=ax.get_xaxis_transform(), color="#dddddd", lw=0, step="mid")
        if kill_at > 0:
            ax.axvline(kill_at, color="black", ls="--", lw=0.8)
    # Completed checkpoints, as ticks on the input panel.
    ckpts = s["y_FT-CKPTS"].values
    done = t[1:][np.diff(ckpts) > 0]
    ax_in.plot(done, np.full(len(done), 0.97), "|", color="black", ms=4, transform=ax_in.get_xaxis_transform())
    if kill_at > 0:
        ax_in.text(kill_at - 1, 0.88, "TM killed", transform=ax_in.get_xaxis_transform(), va="top", ha="right")

    ax_in.set_ylabel(IN_LABEL[system])
    ax_out.set_ylabel(out_label)
    ax_cpu.set_ylabel("CPU\n[cores]")
    ax_cpu.set_xlabel("Time [s]")
    if query == "q3":
        ax_in.set_yticks([0,25,50])
        ax_in.set_ylim((0,50))
        ax_out.set_ylim((0,500))
        ax_out.set_yticks((0,200,400))
        ax_cpu.set_ylim((0,7))
        ax_cpu.set_yticks((0,2,4,6))
    else:
        for ax in axes:
            ax.set_ylim(0, ax.get_ylim()[1] * 1.3)  # headroom for the annotations
    for ax in axes:
        ax.set_xlim(0, 120)
        ax.tick_params(**graph_tick_params)
    if baseline:
        ax_in.legend(loc="upper right", ncols=1, **graph_legend_params)
    ax_cpu.legend(loc="upper right", ncols=1, **graph_legend_params)

    try:
        sc = pd.read_csv(f"results-csv/{prefix}.csv")
        sc = sc[sc["KILL_AT"] == kill_at] if "KILL_AT" in sc.columns else sc
        r = sc.iloc[-1]
        verdict = "output = reference" if r["y_FT-EQUAL"] == 1 else "output $\\neq$ reference"
        print(r.filter(like="y_").to_string())
    except (FileNotFoundError, KeyError, IndexError) as e:
        print(f"no output check found ({e})")

    f.align_ylabels(axes)
    plt.subplots_adjust(hspace=0.12)
    out = "plots/ft-recovery.pdf" if prefix == "ft" else f"plots/{prefix}-recovery.pdf"
    f.savefig(out, bbox_inches='tight')
    print(f"wrote {out}")


def ft_prefix(system, query, suffix):
    # results-csv/ft[-vanilla]-<query><suffix>[-TLOAD].csv
    return f"{SYSTEMS[system][0]}-{query}{suffix}"


def run_table(query, kill_at, suffix, warmup):
    # Per-run consistency check, to pick a representative run for plot_paper.
    for system in ("vanilla", "flinic"):
        prefix, name = ft_prefix(system, query, suffix), SYSTEMS[system][1]
        df = pd.read_csv(f"results-csv/{prefix}-TLOAD.csv")
        try:
            sc = pd.read_csv(f"results-csv/{prefix}.csv")
            sc = sc[sc["KILL_AT"] == kill_at]
        except FileNotFoundError:
            sc = pd.DataFrame()
        print(f"{query} {name}: run | equal rows | TM back | input back | peak in [k e/s] @ t | steady out [rows/s] | "
              f"ckpt avg/max [ms] | pre-kill CV in")
        for r in sorted(df["run_index"].unique()):
            s = series(df, kill_at, warmup + 120, r)
            t, src, out = s["TLOAD"].values, s["y_FT-SRC-RATE"].values, s["y_FT-SINK-RATE"].values
            after = t > kill_at
            back = t[after & (src > 0)].min() if (after & (src > 0)).any() else float("nan")
            peak = np.argmax(np.where(after, src, 0))
            pre = (t >= warmup) & (t < kill_at)
            cv = src[pre].std() / src[pre].mean()
            row = sc[sc["run_index"] == r].iloc[-1] if "run_index" in sc and (sc["run_index"] == r).any() else {}
            g = lambda k: row.get(k, float("nan")) if len(row) else float("nan")
            print(f"  {r} | {g('y_FT-EQUAL'):.0f} {g('y_FT-OUT-ROWS'):,.0f} | {g('y_TM-RESTART-T'):.0f} s | {back:.0f} s | "
                  f"{src[peak] / 1e3:.0f} @ {t[peak]:.0f} | {out[pre].mean():.0f} | "
                  f"{g('y_FT-CKPT-DURATION-AVG'):.0f}/{g('y_FT-CKPT-DURATION-MAX'):.0f} | {cv:.2f}")


QUERY_TITLE = {"q3": "Q3 (join)", "q11": "Q11 (window)"}
OUT_YTICKS = {"q3": range(0, 501, 100), "q11": range(0, 17, 5)}  # k rows/s, the last tick is the limit


def plot_paper(panels, kill_at=100, window=(-20, 40)):
    # Paper figure: one column per (query, suffix, run, run_vanilla), vanilla and FliNIC overlaid, time relative to the kill
    colors = sns.color_palette("colorblind")
    f, axes = plt.subplots(2, len(panels), figsize=(5, 2.3), sharex=True, squeeze=False)
    for col, (query, suffix, run, run_vanilla) in enumerate(panels):
        ax_out, ax_cpu = axes[:, col]
        for system, color in [("vanilla", colors[0]), ("flinic", colors[1])]:
            prefix, name = ft_prefix(system, query, suffix), SYSTEMS[system][1]
            r_idx = run_vanilla if system == "vanilla" and run_vanilla is not None else run
            s = series(pd.read_csv(f"results-csv/{prefix}-TLOAD.csv"), kill_at, kill_at + window[1], r_idx)
            s = s[s["TLOAD"] >= kill_at + window[0]]
            t = s["TLOAD"].values - kill_at
            ax_out.plot(t, s["y_FT-SINK-RATE"] / 1e3, color=color, lw=1, label=name)
            ax_cpu.plot(t, s["y_host-CPUSUM"] / 100, color=color, lw=1, label=f"{name} host")
            if system == "flinic":
                ax_cpu.plot(t, s["y_bf-CPUSUM"] / 100, color=color, lw=1, ls="--", label=f"{name} SmartNIC")
            try:
                sc = pd.read_csv(f"results-csv/{prefix}.csv")
                sc = sc[sc["KILL_AT"] == kill_at]
                r = sc[sc["run_index"] == r_idx].iloc[-1] if r_idx is not None else sc.iloc[-1]
                print(f"{query} {name}: equal {int(r['y_FT-EQUAL'])}, {int(r['y_FT-REF-ROWS']):,} rows, "
                      f"{int(r['y_FT-MISSING'])} missing, {int(r['y_FT-EXTRA'])} extra, "
                      f"TM back at {r.get('y_TM-RESTART-T', float('nan'))} s")
            except (FileNotFoundError, KeyError, IndexError) as e:
                print(f"{query} {name}: no output check found ({e})")
        ax_out.set_title(QUERY_TITLE.get(query, query))
        if query in OUT_YTICKS:
            ax_out.set_yticks(OUT_YTICKS[query])
            ax_out.set_ylim(0, OUT_YTICKS[query][-1])
        ax_cpu.set_xlabel("Time since kill [s]")
        # Output rates differ ~50x between queries, so only the CPU row shares its y-axis
        if col > 0:
            ax_cpu.sharey(axes[1, 0])
            ax_cpu.tick_params(labelleft=False)

    # No outage band: the systems are down for different times, the output drop shows each one.
    for ax in axes.flat:
        ax.axvline(0, color="red", ls="--", lw=0.8)
        ax.set_xlim(*window)
        ax.set_xticks(range(window[0], window[1] + 1, 10))
        ax.tick_params(**graph_tick_params)
    # The kill is at 0 on the x-axis, so no "TM killed" label
    axes[1, 0].set_ylim(0, 11)
    axes[1, 0].set_yticks(range(0, 11, 2))
    axes[0, 0].set_ylabel("Output\n[k rows/s]")
    axes[1, 0].set_ylabel("CPU\n[cores]")
    # One legend above the figure, so it hides none of the recovery spikes; solid CPU lines are host.
    legend_names = {"Vanilla": "Vanilla", "FliNIC": "FliNIC x86", "FliNIC SmartNIC": "FliNIC ARM"}
    handles = [h for h in axes[0, 0].get_lines() + axes[1, -1].get_lines() if h.get_label() in legend_names]
    f.legend(handles, [legend_names[h.get_label()] for h in handles], loc="lower center", bbox_to_anchor=(0.5, 0.95),
             ncols=3, **graph_legend_params)

    f.align_ylabels(axes[:, 0])
    plt.subplots_adjust(hspace=0.12, wspace=0.2)
    out = "plots/ft-paper.pdf"
    f.savefig(out, bbox_inches='tight')
    print(f"wrote {out}")


def burstiness(t, rate):
    # Steady-state sink rate: mean, coefficient of variation, autocorrelation peak (lag >= 2 s).
    x = rate[(t >= STEADY[0]) & (t <= STEADY[1])].astype(float)
    mean = x.mean()
    x = x - mean
    ac = np.array([np.dot(x[:-k], x[k:]) / np.dot(x, x) for k in range(1, 31)])
    lag = int(np.argmax(ac[1:])) + 2
    return mean, x.std() / mean, lag, ac[lag - 1]


def plot_compare(query="q3"):
    colors = sns.color_palette("colorblind")
    out_div, out_label = (1e3, "Output\n[k rows/s]") if query == "q3" else (1, "Output\n[rows/s]")
    f, axes = plt.subplots(2, 1, figsize=(5, 2.4), sharex=True, sharey=True)
    for ax, (system, color) in zip(axes, [("flinic", colors[1]), ("vanilla", colors[0])]):
        prefix, name = SYSTEMS[system]
        prefix = prefix if query == "q3" else f"{prefix}-{query}"
        s = series(pd.read_csv(f"results-csv/{prefix}-TLOAD.csv"), 0)
        t, rate = s["TLOAD"].values, s["y_FT-SINK-RATE"].values
        ax.plot(t, rate / out_div, color=color, lw=1)
        # Completed checkpoints, as ticks.
        done = t[1:][np.diff(s["y_FT-CKPTS"].values) > 0]
        ax.plot(done, np.full(len(done), 0.9), "v", color="black", ms=3, transform=ax.get_xaxis_transform(),
                label="Checkpoint")
        mean, cv, lag, peak = burstiness(t, rate)
        steady = done[(done >= STEADY[0]) & (done <= STEADY[1])]
        period = np.median(np.diff(steady)) if len(steady) > 2 else float("nan")
        print(f"{name}: steady sink rate {mean:.0f} rows/s, CV {cv:.2f}, autocorrelation peak at {lag} s "
              f"({peak:.2f}), checkpoint every {period:.0f} s")
        ax.text(0.01, 0.88, f"{name}: CV {cv:.2f}, period {lag} s", transform=ax.transAxes, va="top")
        ax.set_ylabel(out_label)
        ax.set_xlim(0, 120)
        ax.tick_params(**graph_tick_params)
    axes[0].set_ylim(0, axes[0].get_ylim()[1] * 1.3)  # headroom for the annotations
    axes[0].legend(loc="upper right", **graph_legend_params)
    axes[-1].set_xlabel("Time [s]")
    f.align_ylabels(axes)
    plt.subplots_adjust(hspace=0.12)
    out = "plots/ft-burst-compare.pdf" if query == "q3" else f"plots/ft-{query}-burst-compare.pdf"
    f.savefig(out, bbox_inches='tight')
    print(f"wrote {out}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--system", choices=SYSTEMS, default="flinic")
    parser.add_argument("--prefix", help="results-csv file prefix, default from --system (e.g. ft-5s)")
    parser.add_argument("--query", default="q3", help="q11: results-csv/ft[-vanilla]-q11*.csv")
    parser.add_argument("--compare", action="store_true", help="sink rate of FliNIC vs vanilla, no failure")
    parser.add_argument("--paper", nargs="+", metavar="QUERY:SUFFIX[:RUN[:RUN_VANILLA]]",
                        help="paper figure, one column per spec, e.g. q3:long1 q11:long3:2:0 (default run: last)")
    parser.add_argument("--window", type=int, nargs=2, default=(-20, 40), help="--paper: seconds around the kill")
    parser.add_argument("--warmup", type=int, default=40, help="--paper: start of the pre-kill window in the run table")
    parser.add_argument("--kill-at", type=int, default=60)
    parser.add_argument("--baseline", action="store_true", help="overlay the KILL_AT=0 run")
    parser.add_argument("--no-tex", action="store_true", help="matplotlib text instead of LaTeX (hosts without TeX)")
    args = parser.parse_args()
    if args.no_tex:
        plt.rcParams["text.usetex"] = False
    if args.paper:
        panels = []
        for spec in args.paper:
            query, suffix, *runs = spec.split(":") + [None, None]
            run, run_vanilla = (int(x) if x else None for x in runs[:2])
            # argparse rejects a value starting with "-", so the dash is optional
            panels.append((query, f"-{suffix.lstrip('-')}" if suffix else "", run, run_vanilla))
            run_table(query, args.kill_at, panels[-1][1], args.warmup)
        plot_paper(panels, args.kill_at, tuple(args.window))
    elif args.compare:
        plot_compare(args.query)
    else:
        prefix = SYSTEMS[args.system][0] if args.query == "q3" else f"{SYSTEMS[args.system][0]}-{args.query}"
        plot_ft(args.system, args.prefix or prefix, args.kill_at, args.baseline, args.query)
