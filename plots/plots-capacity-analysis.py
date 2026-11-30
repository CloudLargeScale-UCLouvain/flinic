import argparse
import seaborn as sns
import matplotlib.pyplot as plt
import pandas as pd
import matplotlib.ticker as ticker
import matplotlib.image as mpimg
import matplotlib.patches as mpatches
from matplotlib.lines import Line2D
from matplotlib.legend_handler import HandlerTuple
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
    'figure.titlesize': FONT_SIZE
})

graph_legend_params = {"fancybox": 0, "framealpha": 1.0, "frameon": False}
graph_tick_params = {"direction": "in", "which": "both", "axis": "both", "grid_linestyle": "dotted",
                     "grid_color": "#444444", "bottom": True, "top": True, "left": True, "right": True}


def _marker_stripplot(ax, data, x_col, y_col, hue_col, hue_order, markers, colors=None,
                      jitter=0.15, dodge_width=0.6, size=20, linewidth=1, seed=0):
    """Strip plot with one color and one marker per hue level; returns one legend proxy per level."""
    if colors is None:
        colors = sns.color_palette("colorblind", n_colors=len(hue_order))
    rng = np.random.default_rng(seed)
    categories = sorted(data[x_col].unique())
    cat_pos = {c: i for i, c in enumerate(categories)}
    n = len(hue_order)
    offsets = np.linspace(-dodge_width / 2, dodge_width / 2, n) if n > 1 else [0.0]

    handles = []
    for level, color, offset in zip(hue_order, colors, offsets):
        marker = markers[level]
        sub = data[data[hue_col] == level]
        if not sub.empty:
            xs = sub[x_col].map(cat_pos).to_numpy(dtype=float) + offset
            xs = xs + rng.uniform(-jitter, jitter, size=xs.shape)
            ax.scatter(xs, sub[y_col], marker=marker, color=color, edgecolor='black',
                      linewidth=linewidth, s=size, zorder=3)
        handles.append(Line2D([0], [0], marker=marker, color='none', markerfacecolor=color,
                              markeredgecolor='black', markeredgewidth=linewidth, linestyle='',
                              label=level))

    ax.set_xticks(range(len(categories)))
    ax.set_xticklabels([str(c) for c in categories])
    ax.set_xlim(-0.5, len(categories) - 0.5)
    return handles

def plot_kafka_benchmark():
    targets = ["processing", "smartnic"]
    targets_names = {
    "storage": "Storage Node (x86)",
    "processing": "Host (x86)",
    "smartnic": "SmartNIC\n(ARM)"
    }
    build_names = {
        0: "Original (2 threads)",
        1: "Optimized (1 thread)"
    }

    base = sns.color_palette("colorblind")[2]
    shades = sns.light_palette(base, n_colors=len(build_names)+1)[1:]

    f, axs = plt.subplots(ncols=2, nrows=1, sharey=True,
                          sharex=True, figsize=(2, 1.25))
    axs = axs.flatten()
    for i, t in enumerate(targets):
        df = pd.read_csv(
            f"results-csv/kafka-benchmark-{t}.csv", dtype={"SIZE": str})
        df = df.rename(columns={"y_THROUGHPUT": "Throughput"})
        df = df[df["FETCH_MIN_BYTES"] == 1000000]
        build_label = df["build"].str.extract(r"(original|optimized)", expand=False)
        if build_label.isna().any():
            unexpected = df.loc[build_label.isna(), "build"].unique()
            raise ValueError(f"Unexpected build labels: {unexpected}")
        df["build"] = build_label.map({"original": 0, "optimized": 1}).astype(int)

        g = sns.barplot(
            ax=axs[i],
            x="build",
            hue="build",
            y="Throughput",
            data=df,
            legend=True,
            palette=shades,
            alpha=1.0,
            edgecolor="none",
            linewidth=0
        )
        print(g.get_xticks())
        g.tick_params(axis="x", which="both", labelbottom=False)
        g.set_ylim([0, 1000])
        g.set_yticks([0,250,500,750,1000])
        g.set_yticks(g.get_yticks(), [f"{int(v)}" for v in g.get_yticks()])
        g.set_xlabel(f"{targets_names[t]}", labelpad=5)
        g.set_ylabel("Throughput (MB/s)")
        g.grid(True)
    plt.subplots_adjust(wspace=0, hspace=0)

    handles, labels = axs[-2].get_legend_handles_labels()
    f.legend(handles, [build_names[int(l)] for l in labels], title=None, loc='upper center',
             ncols=1, bbox_to_anchor=(0.5, 1.3), **graph_legend_params)
    for i, ax in enumerate(axs):
        ax.tick_params(**graph_tick_params)
        ax.get_legend().remove()

    plt.savefig("plots/kafka-benchmark.pdf", bbox_inches='tight')


def plot_selection_projection():
    f, ax = plt.subplots(ncols=1, nrows=1, sharey=True,
                          sharex=True, figsize=(2, 1.5))
    df = pd.read_csv("results-csv/capacity-analysis.csv")
    df = df.rename(columns={"y_THROUGHPUT": "Throughput"})
    df["SELECTION"] = df["SELECTION"].astype(int)
    df["PROJECTION"] = df["PROJECTION"].astype(int)
    df["SELECTION_PROJECTION"] = df.apply(
        lambda row: f"S{row['SELECTION']}-P{row['PROJECTION']}", axis=1
    )
    combo_order = ["S0-P0", "S1-P0", "S0-P1", "S1-P1"]
    combo_names = ["Full\nParsing", "$\\sigma$", "$\\pi$", "$\\sigma + \\pi$"]

    # Per-bar values as plotted (barplot height = mean over runs).
    summary = (df.groupby("SELECTION_PROJECTION")["Throughput"]
                 .agg(["mean", "std", "min", "max", "count"]).reindex(combo_order))
    summary.index = combo_names
    summary["x_full"] = summary["mean"] / summary["mean"].iloc[0]
    print("Selection/projection throughput (MB/s):")
    print(summary.round(2).to_string())

    # Light to dark shades of colorblind[1], one per selection/projection combination
    base = sns.color_palette("colorblind")[4]
    shades = sns.light_palette(base, n_colors=len(combo_order) + 1)[1:]

    g = sns.barplot(
        ax=ax,
        x="SELECTION_PROJECTION",
        y="Throughput",
        order=combo_order,
        hue="SELECTION_PROJECTION",
        hue_order=combo_order,
        palette=shades,
        legend=False,
        data=df,
        alpha=1.0,
        edgecolor="none",
        linewidth=0
    )
    g.set_xlabel(None)
    g.set_xticks(g.get_xticks(), [combo_names[i] for i, _ in enumerate(g.get_xticks())])
    g.set_ylim([0, 150])
    g.set_yticks(g.get_yticks(), [f"{int(v)}" for v in g.get_yticks()])
    g.set_ylabel("Ingestion throughput\n(MB/s)")
    g.grid(True)
    plt.subplots_adjust(wspace=0, hspace=0)

    ax.tick_params(**graph_tick_params)

    plt.savefig("plots/capacity-analysis-selection-projection.pdf", bbox_inches='tight')

def plot_lb():
    LB_SCHEME_ORDER = ["NONE", "KG", "DKG"]
    LB_SCHEME_MARKERS = {"NONE": "D", "KG": "s", "DKG": "o"}

    base = sns.color_palette("colorblind")[3]
    shades = sns.light_palette(base, n_colors=len(LB_SCHEME_ORDER)+1)[1:]

    LB_SCHEME_COLORS = shades
    DOT_SIZE = 15
    RUN_INDEX_FOR_PCT = 0



    f, axs = plt.subplots(ncols=1, nrows=2, sharey=False,
                          sharex=True, figsize=(4.5, 3))
    df = pd.read_csv("results-csv/capacity-analysis-lb.csv")
    df = df.rename(columns={"y_THROUGHPUT": "Throughput"})

    g = sns.barplot(
        ax=axs[0],
        x="PARALLELISM",
        y="Throughput",
        hue="LB_SCHEME",
        hue_order=LB_SCHEME_ORDER,
        data=df,
        palette =shades,
        alpha=1.0,
        edgecolor="none",
        linewidth=0
    )
    g.set_xlabel("Parallelism")
    g.set_ylim([0, 200])
    g.set_yticks(range(0, 201, 50))
    g.set_ylabel("Throughput (MB/s)", labelpad=2)
    g.grid(True)
    plt.subplots_adjust(wspace=0, hspace=0)

    df = pd.read_csv("results-csv/capacity-analysis-lb-TLOAD.csv")
    if RUN_INDEX_FOR_PCT is not None: df = df[df['run_index'] == RUN_INDEX_FOR_PCT]
    print(df)
    core_cols = [col for col in df.columns if col.startswith('y_host-CPU-') and col != 'y_host-CPUSUM']
    grouped_means = df.groupby(['LB_SCHEME', 'PARALLELISM'])[core_cols].mean().reset_index()
    print(grouped_means)
    melted_df = grouped_means.melt(
        id_vars=['LB_SCHEME', 'PARALLELISM'],
        value_vars=core_cols,
        var_name='Core',
        value_name='Mean_CPU_Utilization'
    )

    # Sort by test case, then by mean CPU utilisation (descending)
    sorted_df = melted_df.sort_values(
        by=['LB_SCHEME', 'PARALLELISM', 'Mean_CPU_Utilization'],
        ascending=[True, True, False]
    ).reset_index(drop=True)

    # Print the sorted values
    pd.set_option('display.max_rows', None)  # Ensures all rows print out nicely
    print("Cores sorted by their mean CPU consumption within each test case:")
    print(sorted_df)

    # Rank each core within its test case (0 = busiest)
    sorted_df['Rank'] = sorted_df.groupby(['LB_SCHEME', 'PARALLELISM']).cumcount()

    # Keep the PARALLELISM busiest cores
    filtered_df = sorted_df[sorted_df['Rank'] < sorted_df['PARALLELISM']].copy()

    # Drop the helper Rank column
    filtered_df = filtered_df.drop(columns=['Rank']).reset_index(drop=True)

    # Print the filtered dataframe
    print(filtered_df)

    ax2 = axs[0].twinx()
    legend_handles = _marker_stripplot(
        ax2, filtered_df, 'PARALLELISM', 'Mean_CPU_Utilization', 'LB_SCHEME', LB_SCHEME_ORDER,
        LB_SCHEME_MARKERS, colors=LB_SCHEME_COLORS, jitter=0.05, size=DOT_SIZE,
    )
    ax2.set_xlabel("Parallelism")
    ax2.set_ylim([0, 100])
    ax2.set_yticks(ax2.get_yticks(), [f"{int(v)/100}" for v in ax2.get_yticks()])
    ax2.set_ylabel("Avg. Flink CPU")
    ax2.grid(False)  # twin axis is drawn over the bars, its grid would cover them
    g.set_axisbelow(True)

    df = pd.read_csv("results-csv/capacity-analysis-lb.csv")
    if RUN_INDEX_FOR_PCT is not None: df = df[df['run_index'] == RUN_INDEX_FOR_PCT]
    queue_cols = [f'y_SENT-T0-Q{i}' for i in range(16)]

    # Per-queue counts, normalized to each run's fair share (total / P): 1 = perfectly balanced.
    fair_share = df[queue_cols].sum(axis=1, skipna=True) / df['PARALLELISM']
    for col in queue_cols:
        df[col + '_norm'] = df[col] / fair_share
    norm_cols = [col + '_norm' for col in queue_cols]
    melted_norm = df.melt(id_vars=['PARALLELISM', 'LB_SCHEME'], value_vars=norm_cols,
                          var_name='QUEUE', value_name='NORM_LOAD').dropna()

    _marker_stripplot(
        axs[1], melted_norm, 'PARALLELISM', 'NORM_LOAD', 'LB_SCHEME', LB_SCHEME_ORDER,
        LB_SCHEME_MARKERS, colors=LB_SCHEME_COLORS, jitter=0.05, size=DOT_SIZE,
    )
    axs[1].set_xlabel("Parallelism")
    axs[1].axhline(1, color='black', linestyle='--', linewidth=0.8, zorder=2)  # fair share
    axs[1].set_ylim(0, 6)
    axs[1].set_yticks(range(0, 7, 1))
    print(f"lb: max normalized load = {melted_norm['NORM_LOAD'].max():.2f}")
    axs[1].set_ylabel("Events Per Task\n(Normalized)", labelpad=2)
    axs[1].grid(True)

    plt.subplots_adjust(wspace=0, hspace=0.2)

    lb_scheme_names = {"NONE": "Static Hash", "DKG": "Keys (DKG)", "KG": "Key Groups (KGR)"}
    for h, color in zip(legend_handles, LB_SCHEME_COLORS):
        h.set_label(lb_scheme_names[h.get_label()])
        h.set_markersize(np.sqrt(DOT_SIZE))
    patches = [mpatches.Patch(facecolor=color, edgecolor='none') for color in LB_SCHEME_COLORS]
    combo_handles = list(zip(patches, legend_handles))
    f.legend(combo_handles, [h.get_label() for h in legend_handles], title=None, loc='upper center',
             ncols=len(legend_handles), bbox_to_anchor=(0.48, 1.01),
             handler_map={tuple: HandlerTuple(ndivide=None)}, **graph_legend_params)

    for i, ax in enumerate([ax2, *axs]):
        ax.tick_params(**graph_tick_params)
        if ax.get_legend() is not None:
            ax.get_legend().remove()

    plt.savefig("plots/capacity-analysis-lb.pdf", bbox_inches='tight')


if __name__ == "__main__":
    parser = argparse.ArgumentParser("plotting script")
    parser.add_argument("--all", action="store_true",
                        help="if set, will generate all graphs regardless of the keywords")
    parser.add_argument('keywords', nargs="*",
                        help="every keyword specified will generate a plot")
    args = parser.parse_args()

    functions = {
        'kafka-benchmark': plot_kafka_benchmark,
        's_p': plot_selection_projection,
        'lb': plot_lb,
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
