"""CSCI 570 sequence alignment: memory-efficient divide-and-conquer DP.

Run: python3 efficient.py input.txt output.txt
Normal execution writes exactly five output lines and prints nothing.
Only Python's standard library is used.
"""

import sys
import time
from pathlib import Path


GAP_COST = 30
MISMATCH_COST = {
    "A": {"A": 0, "C": 110, "G": 48, "T": 94},
    "C": {"A": 110, "C": 0, "G": 118, "T": 48},
    "G": {"A": 48, "C": 118, "G": 0, "T": 110},
    "T": {"A": 94, "C": 48, "G": 110, "T": 0},
}

# Switch to full-table DP when subproblem cell count m * n is within this limit.
BASE_CASE_CELL_THRESHOLD = 10000


def read_input(input_path):
    """Read two base strings and expand each using its following indices."""
    lines = [line.strip() for line in
             Path(input_path).read_text(encoding="utf-8-sig").splitlines()
             if line.strip()]
    strings = []
    position = 0

    while position < len(lines):
        current = lines[position]
        if not current or any(letter not in "ACGT" for letter in current):
            raise ValueError("Expected a nonempty base string containing A, C, G, T.")
        position += 1

        while position < len(lines) and lines[position].isdigit():
            index = int(lines[position])
            if not 0 <= index < len(current):
                raise ValueError("Insertion index is outside the current string.")
            # Copy the CURRENT string, after the specified zero-based index.
            current = current[:index + 1] + current + current[index + 1:]
            position += 1

        strings.append(current)

    if len(strings) != 2:
        raise ValueError("The input must describe exactly two strings.")
    return strings[0], strings[1]


def basic_alignment(x, y):
    """Return (minimum_cost, aligned_x, aligned_y) using full-table DP."""
    m, n = len(x), len(y)

    if m == 0:
        return n * GAP_COST, "_" * n, y
    if n == 0:
        return m * GAP_COST, x, "_" * m

    dp = [[0] * (n + 1) for _ in range(m + 1)]

    for i in range(m + 1):
        dp[i][0] = i * GAP_COST
    for j in range(n + 1):
        dp[0][j] = j * GAP_COST

    for i in range(1, m + 1):
        previous = dp[i - 1]
        current = dp[i]
        costs = MISMATCH_COST[x[i - 1]]
        for j in range(1, n + 1):
            diagonal = previous[j - 1] + costs[y[j - 1]]
            above = previous[j] + GAP_COST
            left = current[j - 1] + GAP_COST
            current[j] = min(diagonal, above, left)

    aligned_x = []
    aligned_y = []
    i, j = m, n

    while i > 0 or j > 0:
        if (i > 0 and j > 0 and
                dp[i][j] == dp[i - 1][j - 1] + MISMATCH_COST[x[i - 1]][y[j - 1]]):
            aligned_x.append(x[i - 1])
            aligned_y.append(y[j - 1])
            i -= 1
            j -= 1
        elif i > 0 and dp[i][j] == dp[i - 1][j] + GAP_COST:
            aligned_x.append(x[i - 1])
            aligned_y.append("_")
            i -= 1
        else:
            aligned_x.append("_")
            aligned_y.append(y[j - 1])
            j -= 1

    aligned_x.reverse()
    aligned_y.reverse()
    return dp[m][n], "".join(aligned_x), "".join(aligned_y)


def _forward_last_row(x, y):
    """Compute the final DP row for aligning x with y using O(len(y)) space."""
    gap = GAP_COST
    row_costs = {c: [MISMATCH_COST[c][ch] for ch in y] for c in "ACGT"}
    previous = [j * gap for j in range(len(y) + 1)]

    for xi in x:
        costs = row_costs[xi]
        left = previous[0] + gap
        current = [left]
        add = current.append
        for diagonal, above, cost in zip(previous, previous[1:], costs):
            best = diagonal + cost
            above += gap
            if above < best:
                best = above
            left += gap
            if left < best:
                best = left
            add(best)
            left = best
        previous = current

    return previous


def _backward_first_row(x, y):
    """Compute suffix alignment costs from each position j in y to end of y."""
    row = _forward_last_row(x[::-1], y[::-1])
    row.reverse()
    return row


def efficient_alignment(x, y, threshold=BASE_CASE_CELL_THRESHOLD):
    """Return (minimum_cost, aligned_x, aligned_y) in O(m*n) time.

    Split the longer dimension at EVERY recursive call. Along an active
    recursion path, the combined input length then shrinks by at least 1/4
    per split, bounding retained string slices and results by O(m+n).
    Release cost rows before descending so they do not accumulate either.
    The mismatch table is symmetric, allowing the two inputs to be swapped.
    """
    m, n = len(x), len(y)

    if m < n:
        cost, aligned_y, aligned_x = efficient_alignment(y, x, threshold)
        return cost, aligned_x, aligned_y

    if m == 0:
        return n * GAP_COST, "_" * n, y
    if n == 0:
        return m * GAP_COST, x, "_" * m
    if m == 1 or n == 1 or m * n <= threshold:
        return basic_alignment(x, y)

    mid = m // 2
    x_left, x_right = x[:mid], x[mid:]

    # Both left_costs and right_costs have length n + 1.
    left_costs = _forward_last_row(x_left, y)
    right_costs = _backward_first_row(x_right, y)

    best_split = 0
    best_cost = left_costs[0] + right_costs[0]
    for j in range(1, n + 1):
        total = left_costs[j] + right_costs[j]
        if total < best_cost:
            best_cost = total
            best_split = j

    del left_costs, right_costs
    _, ax_left, ay_left = efficient_alignment(x_left, y[:best_split], threshold)
    _, ax_right, ay_right = efficient_alignment(x_right, y[best_split:], threshold)
    return best_cost, ax_left + ax_right, ay_left + ay_right



def peak_memory_kb():
    """Peak resident memory of this process, in KiB (the project's KB convention).

    Linux is the grading target. The Windows branch enables local practice;
    Windows measurements must not be mixed with Linux measurements in the plots.
    """
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        class ProcessMemoryCounters(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        psapi = ctypes.WinDLL("psapi", use_last_error=True)
        kernel32.GetCurrentProcess.argtypes = []
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        psapi.GetProcessMemoryInfo.argtypes = [
            wintypes.HANDLE, ctypes.POINTER(ProcessMemoryCounters), wintypes.DWORD
        ]
        psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
        counters = ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        success = psapi.GetProcessMemoryInfo(
            kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb
        )
        if not success:
            raise ctypes.WinError(ctypes.get_last_error())
        return counters.PeakWorkingSetSize / 1024.0

    import resource
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes; Linux reports KiB.
    return float(peak / 1024.0 if sys.platform == "darwin" else peak)


def main():
    if len(sys.argv) != 3:
        raise SystemExit("Usage: python3 efficient.py input.txt output.txt")

    x, y = read_input(sys.argv[1])
    start = time.perf_counter()
    cost, aligned_x, aligned_y = efficient_alignment(x, y)
    elapsed_ms = (time.perf_counter() - start) * 1000.0
    memory_kb = peak_memory_kb()

    output = (f"{cost}\n{aligned_x}\n{aligned_y}\n"
              f"{elapsed_ms:.6f}\n{memory_kb:.6f}\n")
    Path(sys.argv[2]).write_text(output, encoding="utf-8")


if __name__ == "__main__":
    main()
