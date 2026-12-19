#!/usr/bin/env python3
"""Standardized frame extraction for animated QQ media.

Usage: qq-relay-frames.py <media_path> [--frames N] [--key KEY]

Static images pass through untouched (worker reads the original).
Animated images (GIF / animated WebP) get up to N evenly spaced
frames extracted as PNGs plus a labeled contact sheet, so the
worker views one sheet instead of improvising its own extraction
each time (variable frame counts made viewing time unpredictable:
31s / 37s / 69s across three similar GIFs, 2026-12-20).

Output: one JSON object on stdout:
  {"kind": "static"|"animated"|"unsupported",
   "sheet": <path or null>, "frames": [<paths>],
   "total_frames": int, "duration_secs": float,
   "frame_times": [secs...], "cached": bool, "error": str?}

Timing: appends frames_start / frames_done lines to the relay
timing log (keyed by --key when given) so viewing time can be
attributed: frames_done -> send_call is vision + generation.
"""
import argparse
import json
import math
import os
import sys
import time

TIMING_LOG = os.path.expanduser("~/messaging-relay/timing.log")
FRAMES_ROOT = os.path.expanduser("~/.qq-relay-data/media/frames")
DEFAULT_FRAMES = 8
SHEET_COLS = 4
CELL_WIDTH = 320


def log_timing(event, key=None, **fields):
    try:
        os.makedirs(os.path.dirname(TIMING_LOG), exist_ok=True)
        parts = [f"{time.time():.9f}", event]
        if key:
            parts.append(f"key={key}")
        for name, value in fields.items():
            parts.append(f"{name}={value}")
        with open(TIMING_LOG, "a", encoding="utf-8") as f:
            f.write(" ".join(parts) + "\n")
    except Exception:
        pass


def pick_indices(total, want):
    if total <= want:
        return list(range(total))
    return sorted({round(i * (total - 1) / (want - 1))
                   for i in range(want)})


def build_sheet(frame_imgs, labels, out_path):
    from PIL import Image, ImageDraw, ImageFont
    cells = []
    for img, label in zip(frame_imgs, labels):
        w, h = img.size
        scale = CELL_WIDTH / max(1, w)
        cell = img.resize((CELL_WIDTH, max(1, round(h * scale))))
        label_h = 22
        canvas = Image.new("RGB", (CELL_WIDTH, cell.height + label_h),
                           (24, 24, 24))
        canvas.paste(cell.convert("RGB"), (0, label_h))
        draw = ImageDraw.Draw(canvas)
        try:
            font = ImageFont.load_default()
        except Exception:
            font = None
        draw.text((6, 4), label, fill=(255, 255, 255), font=font)
        cells.append(canvas)
    rows = math.ceil(len(cells) / SHEET_COLS)
    cell_h = max(c.height for c in cells)
    sheet = Image.new("RGB", (SHEET_COLS * CELL_WIDTH, rows * cell_h),
                      (24, 24, 24))
    for i, cell in enumerate(cells):
        sheet.paste(cell, ((i % SHEET_COLS) * CELL_WIDTH,
                           (i // SHEET_COLS) * cell_h))
    sheet.save(out_path, "PNG")


def extract(media_path, want=DEFAULT_FRAMES):
    from PIL import Image
    im = Image.open(media_path)
    try:
        return _extract_open(im, media_path, want)
    finally:
        im.close()


def _extract_open(im, media_path, want):
    total = getattr(im, "n_frames", 1) or 1
    if total <= 1:
        return {"kind": "static", "sheet": None,
                "frames": [media_path], "total_frames": 1,
                "duration_secs": 0.0, "frame_times": [0.0],
                "cached": False}
    stem = os.path.splitext(os.path.basename(media_path))[0]
    out_dir = os.path.join(FRAMES_ROOT, stem)
    meta_path = os.path.join(out_dir, "meta.json")
    stat = os.stat(media_path)
    if os.path.exists(meta_path):
        try:
            with open(meta_path, encoding="utf-8") as f:
                meta = json.load(f)
            if (meta.get("src_size") == stat.st_size
                    and meta.get("src_mtime") == stat.st_mtime
                    and meta.get("want") == want
                    and os.path.exists(meta.get("sheet") or "")):
                meta["cached"] = True
                return meta
        except Exception:
            pass
    os.makedirs(out_dir, exist_ok=True)
    indices = pick_indices(total, want)
    # Per-frame durations for timestamps (ms).
    durations = []
    for i in range(total):
        im.seek(i)
        durations.append(im.info.get("duration", 100) or 100)
    starts = []
    acc = 0
    for d in durations:
        starts.append(acc / 1000.0)
        acc += d
    frame_paths = []
    frame_imgs = []
    labels = []
    for n, idx in enumerate(indices):
        im.seek(idx)
        frame = im.convert("RGB")
        fp = os.path.join(out_dir, f"f{n:02d}.png")
        frame.save(fp, "PNG")
        frame_paths.append(fp)
        frame_imgs.append(frame)
        labels.append(f"{n + 1} · {starts[idx]:.1f}s")
    sheet_path = os.path.join(out_dir, "sheet.png")
    build_sheet(frame_imgs, labels, sheet_path)
    result = {"kind": "animated", "sheet": sheet_path,
              "frames": frame_paths, "total_frames": total,
              "duration_secs": round(acc / 1000.0, 2),
              "frame_times": [round(starts[i], 2) for i in indices],
              "cached": False,
              "src_size": stat.st_size, "src_mtime": stat.st_mtime,
              "want": want}
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("media_path")
    parser.add_argument("--frames", type=int, default=DEFAULT_FRAMES)
    parser.add_argument("--key", default=None)
    args = parser.parse_args()
    log_timing("frames_start", key=args.key)
    t0 = time.time()
    try:
        result = extract(args.media_path, want=max(2, args.frames))
    except Exception as e:  # noqa: BLE001 - reported to worker
        result = {"kind": "unsupported", "sheet": None,
                  "frames": [args.media_path], "total_frames": 0,
                  "duration_secs": 0.0, "frame_times": [],
                  "cached": False,
                  "error": f"{type(e).__name__}: {e}"}
    log_timing("frames_done", key=args.key,
               secs=f"{time.time() - t0:.2f}",
               n=len(result.get("frames") or []),
               kind=result.get("kind"))
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
