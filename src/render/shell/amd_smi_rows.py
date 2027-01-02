"""Normalize AMD ROCm (`amd-smi` / `rocm-smi`) JSON into hpc-compose rows.

Executed inside rendered job scripts via `python3 - 3<<<"$raw" <<'PY'`,
selecting the parser via `HPC_AMDSMI_MODE`:
  - `amd_metric`:   `amd-smi metric --json` -> `gpu.jsonl` rows
  - `amd_process`:  `amd-smi process --json` -> `\\x1f`-delimited process rows
  - `rocm_metric`:  `rocm-smi ... --json` -> `gpu.jsonl` rows
  - `rocm_process`: `rocm-smi --showpids --json` -> `\\x1f`-delimited process rows
  - `host_amd`:     `amd-smi static --json` -> `\\x1f`-delimited host GPU facts
  - `host_rocm`:    `rocm-smi ... --json` -> `\\x1f`-delimited host GPU facts
"""

import json
import math
import os
import re
import sys

NA_SENTINELS = frozenset({"n/a", "[n/a]", "not supported", "[not supported]"})


def is_na(value):
    if value is None:
        return True
    text = str(value).strip()
    return not text or text.lower() in NA_SENTINELS


def clean_field(value):
    if value is None:
        return ""
    return str(value).replace("\x1f", " ").replace("\r", " ").replace("\n", " ").strip()


def first_valid(fn, *candidates):
    for candidate in candidates:
        result = fn(candidate)
        if result is not None:
            return result
    return None


def read_payload():
    fd_raw = os.environ.get("HPC_AMDSMI_FD", "")
    if fd_raw.isascii() and fd_raw.isdigit():
        with os.fdopen(int(fd_raw), "r", encoding="utf-8", errors="replace") as handle:
            return handle.read()
    return sys.stdin.read()


def read_static_payload():
    fd_raw = os.environ.get("HPC_AMDSMI_STATIC_FD", "")
    if fd_raw.isascii() and fd_raw.isdigit():
        try:
            with os.fdopen(int(fd_raw), "r", encoding="utf-8", errors="replace") as handle:
                return handle.read()
        except OSError:
            return ""
    return os.environ.get("HPC_AMDSMI_STATIC", "")


def load_static_by_idx():
    static_by_idx = {}
    for item in extract_list(read_static_payload()):
        if isinstance(item, dict) and item.get("gpu") is not None:
            static_by_idx[str(item.get("gpu"))] = item
    return static_by_idx


def num_val(value):
    if isinstance(value, bool):
        return None, ""
    if isinstance(value, dict):
        raw = value.get("value")
        unit = str(value.get("unit", "")).strip().upper()
        if isinstance(raw, bool) or raw is None:
            return None, unit
        if isinstance(raw, int):
            return raw, unit
        if isinstance(raw, float):
            return (raw, unit) if math.isfinite(raw) else (None, unit)
        if isinstance(raw, str):
            text = raw.strip()
            if not text or text.lower() in NA_SENTINELS:
                return None, unit
            try:
                parsed = float(text)
            except ValueError:
                return None, unit
            return (parsed, unit) if math.isfinite(parsed) else (None, unit)
        return None, unit
    if isinstance(value, int):
        return value, ""
    if isinstance(value, float):
        return (value, "") if math.isfinite(value) else (None, "")
    if isinstance(value, str):
        text = value.strip()
        if not text or text.lower() in NA_SENTINELS:
            return None, ""
        try:
            parsed = float(text)
        except ValueError:
            return None, ""
        return (parsed, "") if math.isfinite(parsed) else (None, "")
    return None, ""


def to_mib(value, default_unit="MIB"):
    number, unit = num_val(value)
    if number is None:
        return None
    effective_unit = unit or default_unit
    if effective_unit == "B":
        return str(int(number // (1024 * 1024)))
    if effective_unit in ("KB", "KIB"):
        return str(int(number // 1024))
    if effective_unit in ("MB", "MIB"):
        return str(round(number))
    if effective_unit in ("GB", "GIB"):
        return str(round(number * 1024))
    if effective_unit in ("TB", "TIB"):
        return str(round(number * 1024 * 1024))
    return str(round(number))


def fmt_num(value):
    number, _ = num_val(value)
    if number is None:
        return None
    return str(int(number)) if float(number).is_integer() else f"{number:.2f}"


def valid_num_str(value):
    number, _ = num_val(value)
    if number is None:
        return None
    return str(value).strip()


def opt_str(value):
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in NA_SENTINELS:
        return None
    return text


def extract_list(raw):
    if not raw or not raw.strip():
        return []
    try:
        parsed = json.loads(raw)
    except (ValueError, TypeError, RecursionError):
        return []
    if isinstance(parsed, list):
        return parsed
    if isinstance(parsed, dict):
        for key in ("gpu_data", "gpus"):
            if isinstance(parsed.get(key), list):
                return parsed[key]
    return []


def ci_get_valid(mapping, fn, *candidates):
    lowered = {k.lower(): v for k, v in mapping.items()}
    for candidate in candidates:
        key = candidate.lower()
        if key in lowered:
            val = fn(lowered[key])
            if val is not None:
                return val
    return None


def ci_get(mapping, *candidates):
    return ci_get_valid(mapping, opt_str, *candidates)


def first_matching_valid(mapping, substr, fn):
    for key, value in mapping.items():
        if substr in key.lower():
            val = fn(value)
            if val is not None:
                return val
    return None


def bytes_to_mib(raw):
    number, _ = num_val(raw)
    if number is None:
        return None
    return str(int(number) // (1024 * 1024))


def parse_amd_metric(raw):
    sampled_at = os.environ.get("HPC_SAMPLED_AT", "")
    node = opt_str(os.environ.get("HPC_NODE", ""))
    static_by_idx = load_static_by_idx()
    for item in extract_list(raw):
        if not isinstance(item, dict):
            continue
        idx = opt_str(item.get("gpu", ""))
        st = static_by_idx.get(idx or "", {})
        asic = st.get("asic") if isinstance(st.get("asic"), dict) else {}
        uuid = first_valid(
            opt_str,
            item.get("uuid"),
            st.get("uuid"),
            f"amd-gpu-{idx}" if idx else None,
        )
        if not idx and not uuid:
            continue
        name = first_valid(
            opt_str,
            asic.get("market_name"),
            asic.get("name"),
            item.get("market_name"),
            "AMD GPU",
        )
        usage = item.get("usage") if isinstance(item.get("usage"), dict) else {}
        mem = item.get("mem_usage") if isinstance(item.get("mem_usage"), dict) else {}
        vram_st = st.get("vram") if isinstance(st.get("vram"), dict) else {}
        temp = item.get("temperature") if isinstance(item.get("temperature"), dict) else {}
        pwr = item.get("power") if isinstance(item.get("power"), dict) else {}
        row = {
            "sampled_at": sampled_at,
            "node": node,
            "rank": None,
            "local_rank": None,
            "service": None,
            "collector": "amd-smi",
            "vendor": "amd",
            "device_kind": "physical",
            "index": idx,
            "uuid": uuid,
            "name": name,
            "utilization_gpu": fmt_num(usage.get("gfx_activity")),
            "utilization_memory": fmt_num(usage.get("umc_activity")),
            "memory_used_mib": to_mib(mem.get("used_vram")),
            "memory_total_mib": first_valid(to_mib, mem.get("total_vram"), vram_st.get("size")),
            "temperature_c": first_valid(
                fmt_num,
                temp.get("edge"),
                temp.get("hotspot"),
                temp.get("junction"),
            ),
            "power_draw_w": first_valid(
                fmt_num,
                pwr.get("average_socket_power"),
                pwr.get("socket_power"),
            ),
            "power_limit_w": first_valid(
                fmt_num,
                pwr.get("power_limit"),
                pwr.get("max_socket_power"),
            ),
        }
        print(json.dumps(row, separators=(",", ":")))


def parse_amd_process(raw):
    try:
        parsed = json.loads(raw)
    except (ValueError, TypeError, RecursionError):
        return
    if isinstance(parsed, list):
        items = parsed
    elif isinstance(parsed, dict):
        items = parsed.get("gpu_data") or parsed.get("process_list") or []
    else:
        items = []
    static_by_idx = load_static_by_idx()
    for gpu in items:
        if not isinstance(gpu, dict):
            continue
        idx = opt_str(gpu.get("gpu", ""))
        st = static_by_idx.get(idx or "", {})
        gpu_uuid = (
            first_valid(
                opt_str,
                gpu.get("uuid"),
                st.get("uuid"),
                f"amd-gpu-{idx}" if idx else None,
            )
            or ""
        )
        plist = (
            gpu.get("process_list")
            if isinstance(gpu.get("process_list"), list)
            else ([gpu] if gpu.get("pid") is not None else [])
        )
        for proc in plist:
            if not isinstance(proc, dict):
                continue
            info = (
                proc.get("process_info")
                if isinstance(proc.get("process_info"), dict)
                else proc
            )
            raw_pid = info.get("pid")
            if isinstance(raw_pid, bool) or raw_pid is None:
                continue
            pid = str(raw_pid).strip()
            if not (pid.isascii() and pid.isdigit()):
                continue
            pname = first_valid(opt_str, info.get("name"), info.get("process_name")) or ""
            mem = info.get("memory_usage") if isinstance(info.get("memory_usage"), dict) else {}
            vram = mem.get("vram_mem")
            used_mib = to_mib(vram, default_unit="B") or ""
            print(
                "\x1f".join(
                    [clean_field(gpu_uuid), pid, clean_field(pname), clean_field(used_mib)]
                )
            )


def parse_rocm_metric(raw):
    try:
        data = json.loads(raw)
    except (ValueError, TypeError, RecursionError):
        return
    if not isinstance(data, dict):
        return
    sampled_at = os.environ.get("HPC_SAMPLED_AT", "")
    node = opt_str(os.environ.get("HPC_NODE", ""))
    for key in sorted(data.keys()):
        if not key.lower().startswith("card"):
            continue
        card = data.get(key)
        if not isinstance(card, dict):
            continue
        match = re.search(r"(\d+)$", key)
        idx = match.group(1) if match else key
        uuid = ci_get(card, "Unique ID") or key
        if not idx and not uuid:
            continue
        name = (
            ci_get(card, "Card Series", "Card Model", "Product Name", "Device Name") or "AMD GPU"
        )
        row = {
            "sampled_at": sampled_at,
            "node": node,
            "rank": None,
            "local_rank": None,
            "service": None,
            "collector": "rocm-smi",
            "vendor": "amd",
            "device_kind": "physical",
            "index": idx,
            "uuid": uuid,
            "name": name,
            "utilization_gpu": ci_get_valid(card, valid_num_str, "GPU use (%)"),
            "utilization_memory": ci_get_valid(
                card, valid_num_str, "GPU Memory Allocated (VRAM%)", "GPU memory use (%)"
            ),
            "memory_used_mib": ci_get_valid(card, bytes_to_mib, "VRAM Total Used Memory (B)"),
            "memory_total_mib": ci_get_valid(card, bytes_to_mib, "VRAM Total Memory (B)"),
            "temperature_c": ci_get_valid(
                card,
                valid_num_str,
                "Temperature (Sensor edge) (C)",
                "Temperature (Sensor junction) (C)",
            )
            or first_matching_valid(card, "temperature", valid_num_str),
            "power_draw_w": ci_get_valid(
                card,
                valid_num_str,
                "Current Socket Graphics Package Power (W)",
                "Average Graphics Package Power (W)",
            )
            or first_matching_valid(card, "package power (w)", valid_num_str),
            "power_limit_w": ci_get_valid(card, valid_num_str, "Max Graphics Package Power (W)"),
        }
        print(json.dumps(row, separators=(",", ":")))


def parse_rocm_process(raw):
    try:
        data = json.loads(raw)
    except (ValueError, TypeError, RecursionError):
        return
    if not isinstance(data, dict):
        return
    for card_key, block in sorted(data.items()):
        if not isinstance(block, dict):
            continue
        gpu_id = card_key if card_key.lower().startswith("card") else ""
        for key, value in block.items():
            match = re.match(r"^PID(\d+)$", str(key))
            if not match:
                continue
            pid = match.group(1)
            raw_parts = str(value).split(",")
            tail_count = 0
            while tail_count < 4 and len(raw_parts) - tail_count > 1:
                candidate = raw_parts[len(raw_parts) - 1 - tail_count].strip()
                if num_val(candidate)[0] is not None or is_na(candidate):
                    tail_count += 1
                else:
                    break
            pname = ",".join(raw_parts[: len(raw_parts) - tail_count]).strip()
            trailing = (
                [part.strip() for part in raw_parts[len(raw_parts) - tail_count :]]
                if tail_count
                else []
            )
            used_mib = bytes_to_mib(trailing[1]) or "" if len(trailing) >= 2 else ""
            print(
                "\x1f".join(
                    [clean_field(gpu_id), pid, clean_field(pname), clean_field(used_mib)]
                )
            )


def parse_host_amd(raw):
    for item in extract_list(raw):
        if not isinstance(item, dict):
            continue
        asic = item.get("asic") if isinstance(item.get("asic"), dict) else {}
        board = item.get("board") if isinstance(item.get("board"), dict) else {}
        drv = item.get("driver") if isinstance(item.get("driver"), dict) else {}
        vram = item.get("vram") if isinstance(item.get("vram"), dict) else {}
        name = (
            first_valid(
                opt_str,
                asic.get("market_name"),
                asic.get("name"),
                board.get("product_name"),
                item.get("market_name"),
            )
            or ""
        )
        driver = first_valid(opt_str, drv.get("version"), item.get("driver_version")) or ""
        mem = to_mib(vram.get("size")) or ""
        if name:
            print("\x1f".join([clean_field(name), clean_field(driver), clean_field(mem)]))


def parse_host_rocm(raw):
    try:
        data = json.loads(raw)
    except (ValueError, TypeError, RecursionError):
        return
    if not isinstance(data, dict):
        return
    sys_block = data.get("system") if isinstance(data.get("system"), dict) else {}
    sys_driver = ci_get(sys_block, "Driver version") or ""
    for key in sorted(data.keys()):
        if not key.lower().startswith("card"):
            continue
        card = data.get(key)
        if not isinstance(card, dict):
            continue
        name = ci_get(card, "Card Series", "Card Model", "Product Name", "Device Name") or ""
        driver = ci_get(card, "Driver version") or sys_driver
        mem = bytes_to_mib(ci_get(card, "VRAM Total Memory (B)")) or ""
        if name:
            print("\x1f".join([clean_field(name), clean_field(driver), clean_field(mem)]))


def main():
    mode = os.environ.get("HPC_AMDSMI_MODE", "amd_metric")
    raw = read_payload()
    handlers = {
        "amd_metric": parse_amd_metric,
        "amd_process": parse_amd_process,
        "rocm_metric": parse_rocm_metric,
        "rocm_process": parse_rocm_process,
        "host_amd": parse_host_amd,
        "host_rocm": parse_host_rocm,
    }
    handler = handlers.get(mode)
    if handler is not None:
        handler(raw)


if __name__ == "__main__":
    main()
