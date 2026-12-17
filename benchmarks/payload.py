"""Shared synthetic benchmark fixtures, independent of the SSH dependencies."""


def make_text(n, seed, simple=False):
    """Exact UTF-8 byte counts and a mix of multi-byte and ASCII text."""
    header = f"Benchmark report {seed:04d}\n"
    if simple:
        row = "Daily update | Zuerich | Cafe | build ready | verified\n"
    else:
        row = "Résumé — café | 東京 | Zürich | ready ✅ | verified\n"
    remaining = n - len(header.encode()) - 1
    full, tail = divmod(remaining, len(row.encode()))
    text = header + row * full + "x" * tail + "\n"
    if len(text.encode("utf-8")) != n:
        raise ValueError("wrong size")
    return text
