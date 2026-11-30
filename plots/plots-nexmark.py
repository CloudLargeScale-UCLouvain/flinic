import argparse
import os
import seaborn as sns
import matplotlib.pyplot as plt
import pandas as pd
import matplotlib.ticker as ticker
import matplotlib.image as mpimg
import matplotlib.patches as mpatches
import numpy as np
from tqdm import tqdm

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
graph_legend_params = {"fancybox": 0, "framealpha": 1.0, "frameon": False}
graph_tick_params = {"direction": "in", "which": "both", "axis": "both", "grid_linestyle": "dotted",
                     "grid_color": "#444444", "bottom": True, "top": True, "left": True, "right": True}

HOST_CSV = "results-csv/nexmark-host-TLOAD.csv"
HOST_BUILD = "FliNIC (host)"
HOST_HATCH = "///"

def plot_queries():
    def real_throughput(t, q):
        if q == "q3" or q == "q8":
            return t * 20 / 100 + t * 60 / 100
        else:
            return t * 92 / 100

    queries = ["q1", "q2", "q3", "q5", "q8", "q11"]
    parallelism = [1,2,4,8]

    df = pd.read_csv("results-csv/nexmark-TLOAD.csv", dtype={"SIZE": str})
    # Host-ingestion runs (./run_nexmark.sh flinic_host) live in their own file, merged as a third build.
    if os.path.exists(HOST_CSV):
        print("reading host values")
        df = pd.concat([df, pd.read_csv(HOST_CSV, dtype={"SIZE": str})], ignore_index=True)
    df = df[df["TLOAD"] >= 5.0]
    if "PARALLELISM" not in df.columns:
        print("Warning: PARALLELISM was missing, added for 1 as default")
        df["PARALLELISM"] = 1
    if "RATE" not in df.columns:
        print("Warning: RATE was missing, added 0 as default")
        df["RATE"] = "0"
    group_cols = ['build', 'PARALLELISM', 'QUERY', 'RATE', 'run_index']
    cpu_cols = [col for col in df.columns if col.startswith('y_')]

    duration_series = df.groupby(group_cols)['TLOAD'].apply(lambda t: t.max() - t.min() + 1)
    cpu_sums = df.groupby(group_cols)[cpu_cols].sum()
    processed_df = cpu_sums.div(duration_series, axis=0).reset_index()
    # flinic_host: ingestion on cores 26-31, Flink on 16-25; drawn as a hatched segment of the x86 bar
    is_host = processed_df["build"] == HOST_BUILD
    ingest_cols = [f"y_host-CPU-{c}" for c in range(26, 32) if f"y_host-CPU-{c}" in processed_df.columns]
    processed_df["y_host-ingest-CPUSUM"] = processed_df[ingest_cols].sum(axis=1, min_count=1).where(is_host)
    processed_df.loc[is_host, "y_bf-CPUSUM"] = np.nan  # SmartNIC is idle on that path, no ARM bar

    builds = [b for b in ["Kafka Consumer", HOST_BUILD, "FliNIC"] if b in processed_df["build"].unique()]
    build_names = {"Kafka Consumer": "vanilla", "FliNIC": "FliNIC", HOST_BUILD: "FliNIC (host)"}
    colors = sns.color_palette("colorblind")
    palette = {"Kafka Consumer": colors[0], "FliNIC": colors[1], HOST_BUILD: colors[2]}  # one colour per build, both rows

    for q in tqdm(queries):
        data = processed_df[processed_df["QUERY"] == q].copy()

        # Bar heights as plotted (mean over runs, in cores), and FliNIC's x86 CPU reduction vs vanilla.
        cores = data.assign(x86=data["y_host-CPUSUM"] / 100, ARM=data["y_bf-CPUSUM"] / 100,
                            ingest=data["y_host-ingest-CPUSUM"] / 100)
        summary = (cores.groupby(["PARALLELISM", "RATE", "build"])[["x86", "ARM"]].mean().unstack("build")
                        .reindex(columns=pd.MultiIndex.from_product([["x86", "ARM"], builds])))
        summary.columns = [f"{cpu} {build_names[b]}" for cpu, b in summary.columns]
        summary["x86 reduction"] = summary["x86 vanilla"] / summary["x86 FliNIC"]
        if HOST_BUILD in builds:
            summary = summary.drop(columns=["ARM FliNIC (host)"])
            summary["x86 host-ingest"] = cores[cores["build"] == HOST_BUILD].groupby(["PARALLELISM", "RATE"])["ingest"].mean()
            summary["x86 reduction (host)"] = summary["x86 vanilla"] / summary["x86 FliNIC (host)"]
        print(f"====== Query {q} (CPU cores) =====")
        print(summary.round(2).to_string())

        f, axs = plt.subplots(ncols=4, nrows=2, sharey=False,
                            sharex=False, figsize=(5,2))
        for row in range(2):
            for col in range(1, 4):
                axs[row, col].sharey(axs[row, 0])
                axs[row, col].tick_params(left=False, labelleft=False)

        for i, p in enumerate(parallelism):
            plot_df = data[data["PARALLELISM"] == p].copy()
            plot_df["y_host-CPUSUM"] = plot_df["y_host-CPUSUM"] / 100
            plot_df["y_bf-CPUSUM"] = plot_df["y_bf-CPUSUM"] / 100
            rate_values = sorted(plot_df["RATE"].unique())

            g = sns.barplot(
                ax=axs[0][i],
                x="RATE",
                hue="build",
                y="y_host-CPUSUM",
                data=plot_df,
                hue_order=builds,
                legend=True,
                palette=palette,
                alpha=1.0,
                edgecolor="black",
                linewidth=0,
            )
            # Hatched top segment = host ingestion; one seaborn container per hue_order entry
            host_bars = g.containers[builds.index(HOST_BUILD)] if HOST_BUILD in builds else []
            if len(host_bars):
                ingest = plot_df[plot_df["build"] == HOST_BUILD].groupby("RATE")["y_host-ingest-CPUSUM"].mean() / 100
                for bar in host_bars:
                    r = rate_values[round(bar.get_x() + bar.get_width() / 2)]
                    if r in ingest.index and not np.isnan(bar.get_height()):
                        g.bar(bar.get_x() + bar.get_width() / 2, ingest[r], bottom=bar.get_height() - ingest[r],
                              width=bar.get_width(), color=bar.get_facecolor(), hatch=HOST_HATCH,
                              edgecolor="black", linewidth=0)
            g.set_ylim(0, 10)
            g.set_yticks(range(2, 12, 2))
            g.set_xlabel("")  # seaborn defaults it to "RATE"
            g.set_xticks(range(len(rate_values)), ["" for _ in rate_values])
            if (i == 0): g.set_ylabel("x86 CPU")
            else: g.set_ylabel("")
            g.grid(True)

            g = sns.barplot(
                ax=axs[1][i],
                x="RATE",
                hue="build",
                y="y_bf-CPUSUM",
                data=plot_df,
                hue_order=builds,
                legend=True,
                palette=palette,
                alpha=1.0,
                edgecolor="black",
                linewidth=0,
                hatch='\\\\\\'
            )
            g.set_ylim(0, 4.5)
            g.set_yticks(range(0, 5, 1))
            # One rate per query, so the x label carries P and the total offered rate, e.g. "P = 1 (368k e/s)".
            fmt = lambda v: f"{v / 1e6:.1f}M" if v >= 1e6 else f"{v / 1e3:.0f}k"
            rates = ", ".join(fmt(real_throughput(int(r), q) * p) for r in rate_values)
            g.set_xlabel(f"\\textbf{{P\\,=\\,{p}}} ({rates} e/s)", labelpad=5)
            g.set_xticks(range(len(rate_values)), ["" for _ in rate_values])
            if (i == 0): g.set_ylabel("ARM CPU")
            g.grid(True)


        plt.subplots_adjust(wspace=0.1, hspace=0.15)
        handles_0, _ = axs[0,0].get_legend_handles_labels()
        handles_1, _ = axs[1,0].get_legend_handles_labels()

        for i, (ax,p) in enumerate(zip(axs.flatten(), parallelism*2)):
            ax.tick_params(**graph_tick_params)
            ax.tick_params(axis="x", bottom=False, top=False)  # no x tick marks, labels kept
            ax.grid(False, axis="x")  # horizontal grid only
            try:
                ax.get_legend().remove()
            except:
                print("Warning: no legend, maybe data is missing")


        f.suptitle("\\textbf{Query " + q.upper() + "}")
        f.align_ylabels(axs[:, 0])
        plt.savefig(f"plots/nexmark-cpu-{q}.pdf", bbox_inches='tight')

    fig_leg, ax_leg = plt.subplots()
    ax_leg.axis("off")
    # Handles are looked up by build (same order as the bars), not by position.
    x86_handle = dict(zip(builds, handles_0))
    arm_handle = dict(zip(builds, handles_1))
    leg_handles, leg_labels = [x86_handle["Kafka Consumer"]], ["Vanilla"]
    if HOST_BUILD in builds:
        leg_handles += [x86_handle[HOST_BUILD],
                        mpatches.Patch(facecolor=x86_handle[HOST_BUILD].get_facecolor(), hatch=HOST_HATCH,
                                       edgecolor="black", linewidth=0)]
        leg_labels += ["FliNIC-x86 - Processing", "FliNIC-x86 - Ingestion"]
    leg_handles += [x86_handle["FliNIC"], arm_handle["FliNIC"]]
    leg_labels += ["FliNIC - Processing", "FliNIC - Ingestion"]
    leg = ax_leg.legend(
        leg_handles,
        leg_labels,
        ncols=5,
        title=None,
        loc="center",  # Center the legend box perfectly inside the canvas
        **graph_legend_params
    )
    bbox = leg.get_window_extent().transformed(fig_leg.dpi_scale_trans.inverted())
    fig_leg.savefig("plots/nexmark-cpu-legend.pdf", bbox_inches=bbox.expanded(1.05, 1.05))


if __name__ == "__main__":
    parser = argparse.ArgumentParser("plotting script")
    parser.add_argument("--all", action="store_true",
                        help="if set, will generate all graphs regardless of the keywords")
    parser.add_argument('keywords', nargs="*",
                        help="every keyword specified will generate a plot")
    args = parser.parse_args()

    functions = {
        'queries': plot_queries,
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

    for keyword in (to_generate):
        if keyword in functions:
            functions[keyword]()
        else:
            print(f"!!! Unknown {keyword}")
