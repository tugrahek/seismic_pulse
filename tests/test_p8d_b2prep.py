"""Phase 8d, B2 prep: the experiment_runs row check of the block driver counts the listing section only (B1, 07-10: a full listing names every path twice)."""
import os
import sys

from conftest import ROOT

sys.path.insert(0, os.path.join(ROOT, "scripts"))
import p8_plan as pl  # noqa: E402

ROW = "/seismic/bounded/experiment_runs/part-p8-0710-bounded.parquet"
NEEDLE = "bounded/experiment_runs/part-p8-0710-bounded.parquet"
FULL = [
    "== listing",
    "drwxr-xr-x 0 2026-12-17 20:24 /seismic/bounded",
    f"-rw-r--r-- 6397 2026-12-18 19:54 {ROW}",
    "== checksums",
    f"{ROW}\tMD5-of-0MD5-of-512CRC32C\t000002000000000000000000848ed19ff7c94faf14581d2388c8b687",
    "== totals (dirs, files, bytes)",
    "          30       15105   1234567",
]
LIGHT = FULL[:3] + FULL[5:]


def naive(lines):
    return sum(1 for ln in lines if NEEDLE in ln)


def test_a_full_listing_names_the_row_twice_and_the_old_check_would_have_stopped_the_block():
    assert naive(FULL) == 2                                   # the double count of B1, 07-10
    assert naive(LIGHT) == 1


def test_the_row_is_counted_once_in_a_full_and_in_a_light_listing():
    assert pl.listing_entries(FULL, NEEDLE) == 1
    assert pl.listing_entries(LIGHT, NEEDLE) == 1
    assert pl.listing_entries([ln + "\r\n" for ln in FULL], NEEDLE) == 1


def test_a_missing_row_and_a_row_twice_in_the_listing_section_are_still_found():
    assert pl.listing_entries(FULL[:2] + FULL[3:], NEEDLE) == 0
    assert pl.listing_entries(FULL[:3] + [FULL[2]] + FULL[3:], NEEDLE) == 2
    assert pl.listing_entries([], NEEDLE) == 0


def test_the_command_line_counts_a_saved_listing(tmp_path, capsys):
    f = tmp_path / "l.txt"
    f.write_text("\n".join(FULL) + "\n")
    assert pl.main(["x", "row-count", "--listing", str(f), "--needle", NEEDLE]) == 0
    assert capsys.readouterr().out.strip() == "1"


def test_the_driver_uses_the_listing_section_count_not_a_plain_match():
    with open(os.path.join(ROOT, "scripts", "p8d.ps1"), encoding="utf-8") as f:
        t = f.read()
    assert "p8_plan.py row-count" in t and "$rowCount -ne 1" in t
    assert "Where-Object { $_ -like \"*bounded/experiment_runs" not in t
