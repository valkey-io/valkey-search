#!/usr/bin/env python3
"""Generates code coverage reports using gcov JSON data."""

import argparse
from concurrent import futures
import glob
import gzip
import html
import json
import os
import re
import shutil
import stat
import struct
import subprocess
import sys
import tempfile


def _read_cmake_cache_var(build_dir, var_name):
    cache_path = os.path.join(build_dir, "CMakeCache.txt")
    if not os.path.isfile(cache_path):
        return None
    prefix = f"{var_name}:"
    try:
        with open(cache_path, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                if line.startswith(prefix) and "=" in line:
                    return line.split("=", 1)[1].strip()
    except OSError:
        return None
    return None


def _is_cmake_false(value):
    if value is None:
        return False
    upper = value.strip().upper()
    return (
        upper in ("", "OFF", "0", "FALSE", "NO", "N", "IGNORE", "NOTFOUND")
        or upper.endswith("-NOTFOUND")
    )


def _get_gcc_major_version(compiler_path):
    if not compiler_path:
        return None
    try:
        proc = subprocess.run(
            [compiler_path, "-dumpversion"],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "LC_ALL": "C"},
        )
    except OSError:
        return None
    if proc.returncode != 0:
        return None
    match = re.match(r"^\s*(\d+)", proc.stdout)
    return match.group(1) if match else None


def _get_gcov_major_version(gcov_path):
    try:
        proc = subprocess.run(
            [gcov_path, "--version"],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "LC_ALL": "C"},
        )
    except OSError:
        return None
    if proc.returncode != 0:
        return None
    first_line = proc.stdout.splitlines()[0] if proc.stdout else ""
    match = re.search(r"\)\s+(\d+)", first_line) or re.search(r"(\d+)\.\d+", first_line)
    return match.group(1) if match else None


def _source_basename_for_gcno(gcno):
    base_name = os.path.basename(gcno)
    if base_name.endswith(".cc.gcno"):
        return base_name[:-8] + ".cc"
    if base_name.endswith(".c.gcno"):
        return base_name[:-7] + ".c"
    return None


def _collect_gcov_stderr_errors(stderr_text, gcno):
    gcda_path = gcno[:-5] + ".gcda"
    err_lines = []
    for raw_line in stderr_text.splitlines():
        line = raw_line.strip()
        if not line or "no functions found" in line:
            continue
        if "cannot open data file, assuming not executed" in line:
            try:
                os.lstat(gcda_path)
            except FileNotFoundError:
                continue
            except OSError as exc:
                err_lines.append(f"{line} (cannot stat {gcda_path}: {exc})")
                continue
            err_lines.append(f"{line} ({gcda_path} exists but could not be opened)")
            continue
        err_lines.append(line)
    return err_lines


def _probe_gcov_format(gcov_path, sample_gcno):
    src_base = _source_basename_for_gcno(sample_gcno)
    if src_base is None:
        return True, ""
    with tempfile.TemporaryDirectory(prefix="cov_probe_") as temp_dir:
        try:
            proc = subprocess.run(
                [gcov_path, "-j", "-o", sample_gcno, src_base],
                cwd=temp_dir,
                capture_output=True,
                text=True,
                check=False,
                env={**os.environ, "LC_ALL": "C"},
            )
        except OSError as exc:
            return False, str(exc)
        if proc.returncode != 0:
            detail = proc.stderr.strip() or f"exit {proc.returncode}"
            return False, detail
        err_lines = _collect_gcov_stderr_errors(proc.stderr, sample_gcno)
        if err_lines:
            return False, "; ".join(err_lines)
        json_files = glob.glob(os.path.join(glob.escape(temp_dir), "*.gcov.json.gz"))
        if not json_files:
            return False, "gcov produced no JSON output"
    return True, ""


def resolve_gcov_binary(build_dir, explicit_gcov=None, sample_gcno=None):
    cached_major = _read_cmake_cache_var(build_dir, "_VMSDK_COVERAGE_GCC_MAJOR")
    cached_major_valid = cached_major if (cached_major and re.fullmatch(r"\d+", cached_major)) else None

    if explicit_gcov:
        is_path_like = os.path.sep in explicit_gcov or (
            os.path.altsep is not None and os.path.altsep in explicit_gcov
        )
        resolved = os.path.abspath(explicit_gcov) if is_path_like else shutil.which(explicit_gcov)
        if resolved:
            resolved = os.path.abspath(resolved)
        if not resolved or not os.path.isfile(resolved) or not os.access(resolved, os.X_OK):
            raise RuntimeError(
                f"Error: specified gcov binary '{explicit_gcov}' not found or not executable."
            )
        gcov_major = _get_gcov_major_version(resolved)
        if gcov_major is None:
            raise RuntimeError(f"Error: failed to determine version of gcov binary '{resolved}'.")
        if cached_major_valid is not None and gcov_major != cached_major_valid:
            raise RuntimeError(
                f"Error: gcov binary '{resolved}' has major version {gcov_major}, "
                f"which does not match GCC major version {cached_major_valid} (CMakeCache in {build_dir})."
            )
        if sample_gcno is not None:
            ok, probe_err = _probe_gcov_format(resolved, sample_gcno)
            if not ok:
                raise RuntimeError(
                    f"Error: specified gcov binary '{resolved}' is incompatible with "
                    f"coverage data '{sample_gcno}': {probe_err}"
                )
            return resolved
        cxx_compiler = _read_cmake_cache_var(build_dir, "CMAKE_CXX_COMPILER")
        expected_major = cached_major_valid or (
            _get_gcc_major_version(cxx_compiler) if cxx_compiler else None
        )
        if expected_major is None:
            raise RuntimeError(
                f"Error: could not determine GCC major version for coverage build in '{build_dir}' "
                f"(missing _VMSDK_COVERAGE_GCC_MAJOR and runnable CMAKE_CXX_COMPILER in CMakeCache.txt)."
            )
        if gcov_major != expected_major:
            compiler_desc = cxx_compiler or f"CMakeCache in {build_dir}"
            raise RuntimeError(
                f"Error: gcov binary '{resolved}' has major version {gcov_major}, "
                f"which does not match GCC major version {expected_major} ({compiler_desc})."
            )
        return resolved

    cxx_compiler = _read_cmake_cache_var(build_dir, "CMAKE_CXX_COMPILER")
    expected_major = cached_major_valid or (
        _get_gcc_major_version(cxx_compiler) if cxx_compiler else None
    )
    if expected_major is None:
        raise RuntimeError(
            f"Error: could not determine GCC major version for coverage build in '{build_dir}' "
            f"(missing _VMSDK_COVERAGE_GCC_MAJOR and runnable CMAKE_CXX_COMPILER in CMakeCache.txt)."
        )

    compiler_desc = cxx_compiler or f"CMakeCache in {build_dir}"

    candidates = []
    cached_gcov = _read_cmake_cache_var(build_dir, "_VMSDK_COVERAGE_GCOV")
    if cached_gcov and os.path.isfile(cached_gcov) and os.access(cached_gcov, os.X_OK):
        candidates.append(os.path.abspath(cached_gcov))
    cxx_dir = os.path.dirname(cxx_compiler) if cxx_compiler else ""
    if cxx_dir:
        for name in (f"gcov-{expected_major}", "gcov"):
            cand = os.path.join(cxx_dir, name)
            if os.path.isfile(cand) and os.access(cand, os.X_OK):
                candidates.append(os.path.abspath(cand))
    for name in (f"gcov-{expected_major}", "gcov"):
        which_cand = shutil.which(name)
        if which_cand:
            candidates.append(os.path.abspath(which_cand))

    seen = set()
    unique_candidates = []
    for cand in candidates:
        if cand not in seen:
            seen.add(cand)
            unique_candidates.append(cand)

    if not unique_candidates:
        raise RuntimeError("Error: no gcov executable found in PATH.")

    probe_errors = []
    for cand in unique_candidates:
        gcov_major = _get_gcov_major_version(cand)
        if gcov_major != expected_major:
            continue
        if sample_gcno is not None:
            ok, probe_err = _probe_gcov_format(cand, sample_gcno)
            if not ok:
                probe_errors.append(f"{cand}: {probe_err}")
                continue
        return cand

    detail = f"; format errors: {'; '.join(probe_errors)}" if probe_errors else ""
    raise RuntimeError(
        f"Error: no compatible gcov binary matching GCC major version {expected_major} "
        f"({compiler_desc}) found (checked: {', '.join(unique_candidates)}{detail})."
    )


def find_gcno_files(build_dir, subdirs):
    gcno_files = []
    for subdir in subdirs:
        target_dir = os.path.join(build_dir, subdir)
        if os.path.exists(target_dir):
            gcno_files.extend(
                glob.glob(os.path.join(glob.escape(target_dir), "**", "*.gcno"), recursive=True)
            )
    return sorted(gcno_files)


def _relpath_if_within(candidate_path, base_dir):
    try:
        if os.path.commonpath([candidate_path, base_dir]) == base_dir:
            return os.path.relpath(candidate_path, base_dir)
    except ValueError:
        pass
    return None


def normalize_rel_path(path, root_dir, container_prefixes):
    norm_root = os.path.normpath(os.path.abspath(root_dir))
    norm_path = os.path.normpath(path)
    if not os.path.isabs(norm_path):
        norm_path = os.path.normpath(os.path.join(norm_root, norm_path))

    real_root = os.path.realpath(norm_root)
    real_path = os.path.realpath(norm_path)
    rel = _relpath_if_within(real_path, real_root)
    if rel is not None:
        return rel

    rel = _relpath_if_within(norm_path, norm_root)
    if rel is not None:
        return rel

    for prefix in container_prefixes:
        norm_prefix = os.path.normpath(prefix)
        rel = _relpath_if_within(norm_path, norm_prefix)
        if rel is not None:
            return rel
        real_prefix = os.path.realpath(norm_prefix)
        rel = _relpath_if_within(real_path, real_prefix)
        if rel is not None:
            return rel

    return norm_path.lstrip("/")


def _matches_prefix(rel_path, prefixes):
    for prefix in prefixes:
        stripped = prefix.rstrip("/")
        if rel_path == stripped or rel_path.startswith(stripped + "/"):
            return True
    return False


def _validate_gcda_file(gcda_path):
    try:
        os.lstat(gcda_path)
    except FileNotFoundError:
        return False
    except OSError as exc:
        raise RuntimeError(f"Error: cannot stat gcov counter file {gcda_path}: {exc}") from exc

    try:
        st = os.stat(gcda_path)
    except OSError as exc:
        raise RuntimeError(f"Error: cannot access gcov counter file {gcda_path}: {exc}") from exc

    if not stat.S_ISREG(st.st_mode):
        raise RuntimeError(f"Error: gcov counter path {gcda_path} is not a regular file.")

    try:
        with open(gcda_path, "rb") as f:
            data = f.read()
    except OSError as exc:
        raise RuntimeError(f"Error: cannot read gcov counter file {gcda_path}: {exc}") from exc

    if len(data) < 12:
        raise RuntimeError(
            f"Error: truncated gcov counter file {gcda_path} ({len(data)} bytes)."
        )

    magic = data[:4]
    if magic == b"adcg":
        endian = "<"
    elif magic == b"gcda":
        endian = ">"
    else:
        raise RuntimeError(f"Error: invalid gcov counter header in {gcda_path}.")

    version = struct.unpack(endian + "I", data[4:8])[0]
    if version >= 0x42323000:
        header_size = 16
        length_in_bytes = True
    else:
        header_size = 12
        length_in_bytes = False

    if len(data) <= header_size:
        raise RuntimeError(
            f"Error: truncated gcov counter file {gcda_path} (header only, {len(data)} bytes)."
        )

    offset = header_size
    record_count = 0
    saw_eof = False
    saw_function = False
    pending_func = False
    while offset < len(data):
        if offset + 4 > len(data):
            raise RuntimeError(
                f"Error: truncated gcov record tag in {gcda_path} at offset {offset}."
            )
        tag = struct.unpack(endian + "I", data[offset : offset + 4])[0]
        offset += 4
        if tag == 0:
            saw_eof = True
            rem = len(data) - offset
            if rem == 0:
                break
            if rem == 4 and struct.unpack(endian + "I", data[offset : offset + 4])[0] == 0:
                break
            raise RuntimeError(
                f"Error: trailing data after EOF marker in {gcda_path} ({rem} bytes)."
            )
        if offset + 4 > len(data):
            raise RuntimeError(
                f"Error: truncated gcov record length in {gcda_path} at offset {offset}."
            )
        length_signed = struct.unpack(endian + "i", data[offset : offset + 4])[0]
        offset += 4
        is_counter_tag = (tag & 0xFF01FFFF) == 0x01010000 and 0x01A10000 <= tag < 0x01FF0000
        if length_signed < 0:
            if not is_counter_tag:
                raise RuntimeError(
                    f"Error: invalid negative record length {length_signed} for tag "
                    f"0x{tag:08x} in {gcda_path}."
                )
            payload_bytes = 0
        else:
            payload_bytes = length_signed if length_in_bytes else length_signed * 4
        if offset + payload_bytes > len(data):
            raise RuntimeError(
                f"Error: truncated gcov record payload in {gcda_path} at offset {offset} "
                f"(need {payload_bytes} bytes, have {len(data) - offset})."
            )
        if tag == 0x01000000:
            if pending_func:
                raise RuntimeError(
                    f"Error: missing counter record after previous function header in "
                    f"{gcda_path} at offset {offset - 8}."
                )
            saw_function = True
            if length_signed != 0:
                if payload_bytes != 12:
                    raise RuntimeError(
                        f"Error: unexpected GCOV_TAG_FUNCTION payload length "
                        f"({payload_bytes} bytes) in {gcda_path} at offset {offset}."
                    )
                pending_func = True
        elif is_counter_tag:
            pending_func = False
        offset += payload_bytes
        record_count += 1

    if record_count == 0 or not saw_eof or not saw_function or pending_func:
        raise RuntimeError(
            f"Error: incomplete gcov counter file {gcda_path} "
            f"(records={record_count}, saw_eof={saw_eof}, "
            f"saw_function={saw_function}, pending_func={pending_func})."
        )
    return True


def _validate_output_paths(build_dir, gcno_files, output_paths):
    if not output_paths:
        return

    protected_paths = [os.path.join(build_dir, "CMakeCache.txt")]
    for gcno in gcno_files:
        protected_paths.append(gcno)
        protected_paths.append(gcno[:-5] + ".gcda")

    protected_reals = set()
    protected_inodes = set()
    for path in protected_paths:
        protected_reals.add(os.path.realpath(os.path.abspath(path)))
        try:
            st = os.stat(path)
            protected_inodes.add((st.st_dev, st.st_ino))
        except OSError:
            pass

    for flag_name, raw_out in output_paths:
        out_abs = os.path.abspath(raw_out)
        out_real = os.path.realpath(out_abs)
        conflicts = out_real in protected_reals
        if not conflicts and os.path.exists(out_abs):
            try:
                out_st = os.stat(out_abs)
                conflicts = (out_st.st_dev, out_st.st_ino) in protected_inodes
            except OSError:
                conflicts = False
        if conflicts:
            raise RuntimeError(
                f"Error: {flag_name} output path '{raw_out}' cannot overwrite coverage "
                f"input or build metadata in '{build_dir}'."
            )


def _process_single_gcno(gcno, root_dir, include_prefixes, exclude_prefixes, container_prefixes, gcov_bin="gcov"):
    src_base = _source_basename_for_gcno(gcno)
    if src_base is None:
        return {}, False

    gcda_present = _validate_gcda_file(gcno[:-5] + ".gcda")

    partial_counts = {}
    with tempfile.TemporaryDirectory(prefix="cov_") as temp_dir:
        proc = subprocess.run(
            [gcov_bin, "-j", "-o", gcno, src_base],
            cwd=temp_dir,
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "LC_ALL": "C"},
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"Error: gcov failed (exit {proc.returncode}) for {gcno}: {proc.stderr.strip()}"
            )
        err_lines = _collect_gcov_stderr_errors(proc.stderr, gcno)
        if err_lines:
            raise RuntimeError(
                f"Error: gcov reported profile error for {gcno}: {'; '.join(err_lines)}"
            )

        json_files = glob.glob(os.path.join(glob.escape(temp_dir), "*.gcov.json.gz"))
        if not json_files:
            raise RuntimeError(f"Error: gcov produced no JSON output for {gcno}")

        for json_file in json_files:
            try:
                with gzip.open(json_file, "rt", encoding="utf-8") as f:
                    data = json.load(f)
            except (OSError, EOFError, json.JSONDecodeError) as exc:
                raise RuntimeError(
                    f"Error: failed to parse gcov JSON {json_file} for {gcno}: {exc}"
                ) from exc

            gcov_cwd = data.get("current_working_directory", "")
            for file_info in data.get("files", []):
                path = file_info.get("file", "")
                if not path:
                    continue
                if not os.path.isabs(path) and gcov_cwd:
                    path = os.path.normpath(os.path.join(gcov_cwd, path))
                rel_path = normalize_rel_path(path, root_dir, container_prefixes)

                if not _matches_prefix(rel_path, include_prefixes):
                    continue
                if _matches_prefix(rel_path, exclude_prefixes):
                    continue

                file_lines = partial_counts.setdefault(rel_path, {})
                for line in file_info.get("lines", []):
                    line_num = line.get("line_number")
                    if line_num is None:
                        continue
                    count = line.get("count", 0)
                    file_lines[line_num] = file_lines.get(line_num, 0) + count

    return partial_counts, gcda_present


def generate_gcov_json(
    build_dir,
    root_dir,
    subdirs,
    include_prefixes,
    exclude_prefixes,
    container_prefixes,
    gcov_bin=None,
    output_paths=(),
):
    gcno_files = [
        g for g in find_gcno_files(build_dir, subdirs)
        if _source_basename_for_gcno(g) is not None
    ]
    try:
        _validate_output_paths(build_dir, gcno_files, output_paths)
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)

    if not gcno_files:
        return {}

    sample_gcno = gcno_files[0]
    try:
        resolved_gcov = resolve_gcov_binary(build_dir, gcov_bin, sample_gcno=sample_gcno)
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)

    line_counts_by_file = {}
    gcda_present_count = 0
    max_workers = os.cpu_count() or 4
    try:
        with futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_list = [
                executor.submit(
                    _process_single_gcno,
                    gcno,
                    root_dir,
                    include_prefixes,
                    exclude_prefixes,
                    container_prefixes,
                    resolved_gcov,
                )
                for gcno in gcno_files
            ]
            for fut in future_list:
                partial, gcda_present = fut.result()
                if gcda_present:
                    gcda_present_count += 1
                for rel_path, lines in partial.items():
                    file_lines = line_counts_by_file.setdefault(rel_path, {})
                    for line_num, count in lines.items():
                        file_lines[line_num] = file_lines.get(line_num, 0) + count
        if gcda_present_count == 0:
            raise RuntimeError(
                f"Error: no .gcda runtime counter files found in {build_dir}; "
                "run tests before generating a coverage report."
            )
    except (RuntimeError, OSError, EOFError) as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)

    file_coverage = {}
    for rel_path, lines_map in line_counts_by_file.items():
        total_lines = len(lines_map)
        covered_lines = sum(1 for count in lines_map.values() if count > 0)
        file_coverage[rel_path] = {
            "total": total_lines,
            "covered": covered_lines,
        }

    return file_coverage


def print_summary_table(file_coverage, title_scope, changed_files=None):
    print("=" * 80)
    print(f" Code Coverage Report ({title_scope})")
    print("=" * 80)
    print(f"{'Source File':<52} {'Covered':<10} {'Total':<10} {'Coverage':<8}")
    print("-" * 80)

    total_covered = 0
    total_lines = 0

    sorted_files = sorted(file_coverage.keys())
    if changed_files is not None:
        sorted_files = [f for f in sorted_files if f in changed_files]

    if not sorted_files:
        print("No source files to report.")
        print("=" * 80)
        return 100.0

    for file_path in sorted_files:
        stats = file_coverage[file_path]
        cov = stats["covered"]
        tot = stats["total"]
        pct = (cov / tot * 100.0) if tot > 0 else 100.0
        total_covered += cov
        total_lines += tot
        print(f"{file_path:<52} {cov:<10} {tot:<10} {pct:>6.1f}%")

    print("-" * 80)
    total_pct = (total_covered / total_lines * 100.0) if total_lines > 0 else 100.0
    print(f"{'TOTAL':<52} {total_covered:<10} {total_lines:<10} {total_pct:>6.1f}%")
    print("=" * 80)
    return total_pct


def generate_markdown_report(file_coverage, output_md, total_pct, include_html_note=False):
    header = "### Code Coverage Summary"

    md_lines = [
        header,
        "",
        f"**Overall Coverage:** **`{total_pct:.1f}%`**",
        "",
        "| Source File | Line Coverage | Executed / Total |",
        "| :--- | :---: | :---: |",
    ]

    for file_path, stats in sorted(file_coverage.items()):
        cov = stats["covered"]
        tot = stats["total"]
        pct = (cov / tot * 100.0) if tot > 0 else 100.0
        md_lines.append(f"| `{file_path}` | {pct:.1f}% | {cov} / {tot} |")

    total_covered = sum(s["covered"] for s in file_coverage.values())
    total_lines = sum(s["total"] for s in file_coverage.values())
    md_lines.append(f"| **TOTAL** | **{total_pct:.1f}%** | **{total_covered} / {total_lines}** |")
    if include_html_note:
        md_lines.append("")
        md_lines.append("*Detailed HTML coverage report is generated alongside this summary.*")

    os.makedirs(os.path.dirname(os.path.abspath(output_md)), exist_ok=True)
    with open(output_md, "w", encoding="utf-8") as f:
        f.write("\n".join(md_lines) + "\n")


def generate_html_report(file_coverage, output_html, total_pct):
    html_lines = [
        "<!DOCTYPE html>",
        "<html><head><meta charset='utf-8'><title>Code Coverage</title>",
        "<style>",
        "body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; margin: 2rem; background: #f8f9fa; color: #212529; }",
        "h1 { color: #1a73e8; }",
        "table { border-collapse: collapse; width: 100%; max-width: 900px; background: #fff; box-shadow: 0 1px 3px rgba(0,0,0,0.1); border-radius: 6px; overflow: hidden; }",
        "th, td { text-align: left; padding: 10px 16px; border-bottom: 1px solid #dee2e6; }",
        "th { background: #e9ecef; font-weight: 600; }",
        "tr:last-child { font-weight: bold; background: #f1f3f5; }",
        ".good { color: #2e7d32; font-weight: bold; }",
        ".medium { color: #f57c00; font-weight: bold; }",
        ".low { color: #c62828; font-weight: bold; }",
        "</style></head><body>",
        f"<h1>Code Coverage: {total_pct:.1f}%</h1>",
        "<table><thead><tr><th>File</th><th>Covered</th><th>Total</th><th>Coverage</th></tr></thead><tbody>",
    ]

    for file_path, stats in sorted(file_coverage.items()):
        cov = stats["covered"]
        tot = stats["total"]
        pct = (cov / tot * 100.0) if tot > 0 else 100.0
        cls = "good" if pct >= 80 else ("medium" if pct >= 60 else "low")
        html_lines.append(f"<tr><td>{html.escape(file_path)}</td><td>{cov}</td><td>{tot}</td><td class='{cls}'>{pct:.1f}%</td></tr>")

    total_covered = sum(s["covered"] for s in file_coverage.values())
    total_lines = sum(s["total"] for s in file_coverage.values())
    html_lines.append(f"<tr><td>TOTAL</td><td>{total_covered}</td><td>{total_lines}</td><td>{total_pct:.1f}%</td></tr>")
    html_lines.append("</tbody></table></body></html>")

    os.makedirs(os.path.dirname(os.path.abspath(output_html)), exist_ok=True)
    with open(output_html, "w", encoding="utf-8") as f:
        f.write("\n".join(html_lines) + "\n")


def _resolve_source_root(root_dir, build_dir):
    cmake_home = _read_cmake_cache_var(build_dir, "CMAKE_HOME_DIRECTORY")
    cmake_project = _read_cmake_cache_var(build_dir, "CMAKE_PROJECT_NAME")
    extra_prefixes = []
    if cmake_home:
        if os.path.isdir(cmake_home):
            src_root = os.path.abspath(cmake_home)
        else:
            src_root = root_dir
            norm_home = os.path.normpath(cmake_home)
            if cmake_project == "vmsdk" or os.path.basename(norm_home) == "vmsdk":
                extra_prefixes.append(norm_home)
            else:
                extra_prefixes.append(os.path.join(norm_home, "vmsdk"))
                if not cmake_project and not (
                    os.path.isdir(os.path.join(root_dir, "vmsdk", "src"))
                    and os.path.isfile(os.path.join(root_dir, "vmsdk", "ci", "standalone.cmake"))
                ):
                    extra_prefixes.append(norm_home)
    else:
        src_root = root_dir

    if (
        os.path.isdir(os.path.join(src_root, "vmsdk", "src"))
        and os.path.isfile(os.path.join(src_root, "vmsdk", "ci", "standalone.cmake"))
    ):
        src_root = os.path.join(src_root, "vmsdk")

    return src_root, tuple(extra_prefixes)


def main():
    parser = argparse.ArgumentParser(description="Generate code coverage report")
    parser.add_argument("--build-dir", default=".build-release-coverage", help="Path to coverage build directory")
    parser.add_argument("--root-dir", default=".", help="Root of repository")
    parser.add_argument("--html", help="Path to write HTML report")
    parser.add_argument("--markdown", help="Path to write Markdown report")
    parser.add_argument("--gcov", default=None, help="Path or name of gcov binary to use")
    args = parser.parse_args()

    if args.markdown and args.html:
        md_abs = os.path.abspath(args.markdown)
        html_abs = os.path.abspath(args.html)
        same_dest = os.path.realpath(md_abs) == os.path.realpath(html_abs)
        if not same_dest and os.path.exists(md_abs) and os.path.exists(html_abs):
            try:
                same_dest = os.path.samefile(md_abs, html_abs)
            except OSError:
                same_dest = False
        if same_dest:
            print("Error: --markdown and --html must specify distinct output files.", file=sys.stderr)
            sys.exit(1)

    root_dir = os.path.abspath(args.root_dir)
    build_dir = os.path.abspath(os.path.join(root_dir, args.build_dir))
    source_root, extra_container_prefixes = _resolve_source_root(root_dir, build_dir)

    effective_coverage = _read_cmake_cache_var(build_dir, "_VMSDK_EFFECTIVE_ENABLE_COVERAGE")
    if _is_cmake_false(effective_coverage):
        print(
            f"Error: coverage is disabled in '{build_dir}' "
            f"(_VMSDK_EFFECTIVE_ENABLE_COVERAGE={effective_coverage}).",
            file=sys.stderr,
        )
        sys.exit(1)

    effective_build_tests = _read_cmake_cache_var(build_dir, "_VMSDK_EFFECTIVE_BUILD_TESTS")
    if _is_cmake_false(effective_build_tests):
        subdirs = ("src",)
    else:
        subdirs = ("src", "testing")

    container_prefixes = tuple(
        dict.fromkeys(
            ("/workspaces/valkey-search/vmsdk", "/workspaces/vmsdk") + extra_container_prefixes
        )
    )
    output_paths = []
    if args.html:
        output_paths.append(("--html", args.html))
    if args.markdown:
        output_paths.append(("--markdown", args.markdown))

    coverage = generate_gcov_json(
        build_dir=build_dir,
        root_dir=source_root,
        subdirs=subdirs,
        include_prefixes=("src/",),
        exclude_prefixes=("src/valkey_module_api", "src/testing_infra"),
        container_prefixes=container_prefixes,
        gcov_bin=args.gcov,
        output_paths=output_paths,
    )
    if not coverage:
        print("No coverage data found in", build_dir, file=sys.stderr)
        sys.exit(1)

    total_pct = print_summary_table(coverage, "Source Files in src/")

    if args.html:
        generate_html_report(coverage, os.path.abspath(args.html), total_pct)
        print(f"HTML coverage report written to: {args.html}")

    if args.markdown:
        generate_markdown_report(
            coverage,
            os.path.abspath(args.markdown),
            total_pct,
            include_html_note=bool(args.html),
        )
        print(f"Markdown coverage report written to: {args.markdown}")


if __name__ == "__main__":
    main()
