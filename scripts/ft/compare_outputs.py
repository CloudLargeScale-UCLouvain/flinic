"""Diff the FT run's committed sink files against the batch reference, as multisets of CSV rows.

Hidden/in-progress part files (uncommitted, e.g. from the attempt that was killed) are skipped:
they are exactly what Flink's exactly-once file sink discards on restore. Both sides are external-
sorted (q3's join output is large) and merged in one streaming pass, so the diff stays exact.
Usage: python3 compare_outputs.py <ft_out_dir> <ref_dir> <tmp_dir>
"""
import os
import subprocess
import sys


def committed_files(root):
    files = []
    for dirpath, _, names in os.walk(root):
        if os.path.basename(dirpath).startswith("."):
            continue
        files += [os.path.join(dirpath, n) for n in names if not n.startswith(".") and "inprogress" not in n]
    return sorted(files)


def sorted_rows(files, out_path, tmp_dir):
    with open(out_path, "w") as out:
        cat = subprocess.Popen(["cat", *files], stdout=subprocess.PIPE)
        subprocess.run(["sort", "-S", "2G", "-T", tmp_dir], stdin=cat.stdout, stdout=out,
                       env={**os.environ, "LC_ALL": "C"}, check=True)
        cat.wait()


def lines(path):
    with open(path) as f:
        for line in f:
            if line.strip():
                yield line


out_files = committed_files(sys.argv[1])
ref_files = committed_files(sys.argv[2])
tmp = sys.argv[3]
out_sorted, ref_sorted = os.path.join(tmp, "out.sorted"), os.path.join(tmp, "ref.sorted")
sorted_rows(out_files, out_sorted, tmp)
sorted_rows(ref_files, ref_sorted, tmp)

# Streaming merge of two sorted multisets.
n_out = n_ref = missing = extra = 0
examples = []
a, b = lines(out_sorted), lines(ref_sorted)
x, y = next(a, None), next(b, None)
while x is not None or y is not None:
    if y is None or (x is not None and x < y):
        extra += 1; n_out += 1
        if len(examples) < 5: examples.append(("extra", x))
        x = next(a, None)
    elif x is None or y < x:
        missing += 1; n_ref += 1
        if len(examples) < 5: examples.append(("missing", y))
        y = next(b, None)
    else:
        n_out += 1; n_ref += 1
        x, y = next(a, None), next(b, None)
os.remove(out_sorted)
os.remove(ref_sorted)

print(f"FT output: {n_out} rows in {len(out_files)} committed files; reference: {n_ref} rows in {len(ref_files)} files")
print(f"RESULT-FT-OUT-ROWS {n_out}")
print(f"RESULT-FT-REF-ROWS {n_ref}")
print(f"RESULT-FT-MISSING {missing}")
print(f"RESULT-FT-EXTRA {extra}")
print(f"RESULT-FT-EQUAL {1 if missing == 0 and extra == 0 and n_ref > 0 else 0}")
for kind, row in examples:
    print(f"  {kind}: {row.rstrip()}")
