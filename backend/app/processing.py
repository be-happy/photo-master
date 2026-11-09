import json
import logging
import subprocess
from datetime import datetime
from functools import lru_cache
from io import BytesIO
from math import sqrt
from pathlib import Path
from typing import Any

import exifread
import rawpy
from PIL import ExifTags, Image, ImageOps, ImageStat
from pillow_heif import register_heif_opener

register_heif_opener()

VIDEO_EXTENSIONS = {".mov", ".mp4", ".avi", ".mpg", ".wmv", ".m4v"}
IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".heic", ".cr2"}
SUPPORTED_EXTENSIONS = IMAGE_EXTENSIONS | VIDEO_EXTENSIONS
VIDEO_MATCH_SAMPLE_FRACTIONS = (
    0.1,
    0.233333,
    0.366667,
    0.5,
    0.633333,
    0.766667,
    0.9,
)
VIDEO_MATCH_SAMPLE_COUNT = len(VIDEO_MATCH_SAMPLE_FRACTIONS)
VIDEO_MATCH_PREVIEW_SAMPLE_INDICES = (0, 3, 6)
_logger = logging.getLogger(__name__)
_HASH_SIZE = 64
_HASH_BANDS = 4
_HASH_BAND_BITS = _HASH_SIZE // _HASH_BANDS
_REGION_HASH_BANDS = 5
_REGION_HASH_BAND_BITS = 13
_REGION_BUCKET_BAND_OFFSET = _HASH_BANDS
_FULL_REGION_BUCKET_BAND_OFFSET = (
    _REGION_BUCKET_BAND_OFFSET + _REGION_HASH_BANDS
)
_VISUAL_ORIENTATIONS = (
    None,
    Image.Transpose.ROTATE_90,
    Image.Transpose.ROTATE_180,
    Image.Transpose.ROTATE_270,
    Image.Transpose.FLIP_LEFT_RIGHT,
    Image.Transpose.FLIP_TOP_BOTTOM,
    Image.Transpose.TRANSPOSE,
    Image.Transpose.TRANSVERSE,
)


def _gps_coordinate(value: Any, reference: str) -> float | None:
    if not value or not reference:
        return None
    try:
        degrees, minutes, seconds = (float(part) for part in value)
    except (TypeError, ValueError, ZeroDivisionError):
        return None
    coordinate = degrees + minutes / 60 + seconds / 3600
    return -coordinate if reference in {"S", "W"} else coordinate


def _metadata_text(value: Any) -> str | None:
    if not value:
        return None
    cleaned = str(value).replace("\x00", "").strip()
    return cleaned or None


def _metadata_from_image(image: Image.Image) -> dict[str, Any]:
    exif = image.getexif()
    exif_ifd = exif.get_ifd(ExifTags.IFD.Exif) if exif else {}
    gps_ifd = exif.get_ifd(ExifTags.IFD.GPSInfo) if exif else {}
    gps = {ExifTags.GPSTAGS.get(key, key): value for key, value in gps_ifd.items()}

    captured = exif_ifd.get(36867) or exif_ifd.get(36868)
    try:
        captured_at = datetime.strptime(captured, "%Y:%m:%d %H:%M:%S") if captured else None
    except (TypeError, ValueError):
        captured_at = None

    return {
        "captured_at": captured_at,
        "camera_make": _metadata_text(exif.get(271)),
        "camera_model": _metadata_text(exif.get(272)),
        "lens_model": _metadata_text(exif_ifd.get(42036)),
        "width": image.width,
        "height": image.height,
        "latitude": _gps_coordinate(gps.get("GPSLatitude"), gps.get("GPSLatitudeRef")),
        "longitude": _gps_coordinate(gps.get("GPSLongitude"), gps.get("GPSLongitudeRef")),
    }


def _exif_value(tags: dict[str, Any], name: str) -> Any:
    tag = tags.get(name)
    return tag.values if tag is not None else None


def _exif_datetime(tags: dict[str, Any]) -> datetime | None:
    captured = _exif_value(tags, "EXIF DateTimeOriginal") or _exif_value(
        tags, "EXIF DateTimeDigitized"
    )
    if captured is None:
        captured = _exif_value(tags, "Image DateTime")
    if not captured:
        return None
    try:
        return datetime.strptime(str(captured), "%Y:%m:%d %H:%M:%S")
    except (TypeError, ValueError):
        return None


def _exif_rational(value: Any) -> float:
    numerator = getattr(value, "num", None)
    denominator = getattr(value, "den", None)
    if numerator is not None and denominator is not None:
        return float(numerator) / float(denominator)
    return float(value)


def _extract_raw_metadata(path: Path, raw: rawpy.RawPy) -> dict[str, Any]:
    with path.open("rb") as file:
        tags = exifread.process_file(file, details=False)
    lens = _exif_value(tags, "EXIF LensModel")
    gps_latitude = _exif_value(tags, "GPS GPSLatitude")
    gps_longitude = _exif_value(tags, "GPS GPSLongitude")
    try:
        latitude = _gps_coordinate(
            [_exif_rational(part) for part in gps_latitude] if gps_latitude else None,
            str(_exif_value(tags, "GPS GPSLatitudeRef") or ""),
        )
    except (TypeError, ValueError, ZeroDivisionError):
        latitude = None
    try:
        longitude = _gps_coordinate(
            [_exif_rational(part) for part in gps_longitude] if gps_longitude else None,
            str(_exif_value(tags, "GPS GPSLongitudeRef") or ""),
        )
    except (TypeError, ValueError, ZeroDivisionError):
        longitude = None
    captured_at = _exif_datetime(tags)
    sizes = raw.sizes
    return {
        "captured_at": captured_at,
        "camera_make": _metadata_text(_exif_value(tags, "Image Make")),
        "camera_model": _metadata_text(_exif_value(tags, "Image Model")),
        "lens_model": _metadata_text(lens),
        "width": sizes.width,
        "height": sizes.height,
        "latitude": latitude,
        "longitude": longitude,
    }


def _raw_image_and_metadata(path: Path) -> tuple[Image.Image, dict[str, Any]]:
    with rawpy.imread(str(path)) as raw:
        metadata = _extract_raw_metadata(path, raw)
        image: Image.Image | None = None
        try:
            thumbnail = raw.extract_thumb()
        except (rawpy.LibRawNoThumbnailError, rawpy.LibRawUnsupportedThumbnailError):
            thumbnail = None
        if thumbnail is not None:
            try:
                if thumbnail.format == rawpy.ThumbFormat.JPEG:
                    with Image.open(BytesIO(thumbnail.data)) as embedded:
                        embedded.load()
                        image = embedded.copy()
            except (OSError, ValueError):
                image = None
        if image is None:
            rendered = raw.postprocess(
                half_size=True,
                use_camera_wb=True,
                output_bps=8,
            )
            image = Image.fromarray(rendered)
        return image, metadata


def _source_image_and_metadata(path: Path) -> tuple[Image.Image, dict[str, Any]]:
    if path.suffix.lower() == ".cr2":
        return _raw_image_and_metadata(path)
    image = Image.open(path)
    try:
        return image, _metadata_from_image(image)
    except Exception:
        image.close()
        raise


def extract_metadata(path: Path) -> dict[str, Any]:
    image, metadata = _source_image_and_metadata(path)
    image.close()
    return metadata


def _save_thumbnail(
    image: Image.Image,
    destination: Path,
    size: tuple[int, int] = (640, 640),
) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    image = ImageOps.exif_transpose(image).copy()
    image.thumbnail(size)
    if image.mode not in {"RGB", "L"}:
        background = Image.new("RGB", image.size, "white")
        if "A" in image.getbands() or "transparency" in image.info:
            rgba = image.convert("RGBA")
            background.paste(rgba, mask=rgba.getchannel("A"))
        else:
            background.paste(image.convert("RGB"))
        image = background
    elif image.mode == "L":
        image = image.convert("RGB")
    image.save(destination, format="JPEG", quality=85, optimize=True)


def _visual_fingerprint(image: Image.Image) -> str:
    image = ImageOps.exif_transpose(image).convert("L")
    hashes = []
    for orientation in _VISUAL_ORIENTATIONS:
        transformed = image if orientation is None else image.transpose(orientation)
        oriented = transformed.resize((9, 8), Image.Resampling.LANCZOS)
        pixels = list(oriented.getdata())
        value = 0
        for row in range(8):
            for column in range(8):
                value = (value << 1) | (
                    pixels[row * 9 + column] > pixels[row * 9 + column + 1]
                )
        hashes.append(value)
    return ":".join(f"{value:016x}" for value in hashes)


def _visual_region_fingerprints(image: Image.Image) -> list[str]:
    image = ImageOps.exif_transpose(image).convert("L")
    image.thumbnail((512, 512), Image.Resampling.LANCZOS)
    width, height = image.size
    image_aspect = width / height
    aspect_ratios = {
        round(ratio, 4)
        for ratio in (image_aspect, 1, 4 / 3, 3 / 2, 16 / 9, 3 / 4, 2 / 3, 9 / 16)
    }
    fingerprints: set[str] = set()
    for aspect in aspect_ratios:
        for area_fraction in (0.30, 0.35, 0.55, 0.75):
            width_fraction = sqrt(area_fraction * aspect / image_aspect)
            height_fraction = sqrt(area_fraction * image_aspect / aspect)
            if width_fraction > 1 or height_fraction > 1:
                continue
            region_width = round(width * width_fraction)
            region_height = round(height * height_fraction)
            if region_width < 32 or region_height < 32:
                continue
            max_x = width - region_width
            max_y = height - region_height
            for x_fraction in (0, 0.5, 1):
                for y_fraction in (0, 0.5, 1):
                    left = round(max_x * x_fraction)
                    top = round(max_y * y_fraction)
                    region = image.crop(
                        (left, top, left + region_width, top + region_height)
                    )
                    fingerprints.add(min(_visual_fingerprint(region).split(":")))
    return sorted(fingerprints)


def _visual_color_fingerprint(image: Image.Image) -> str:
    if "A" in image.getbands() or "transparency" in image.info:
        rgba = image.convert("RGBA")
        visible = Image.new("RGB", image.size, "white")
        visible.paste(rgba, mask=rgba.getchannel("A"))
        image = visible
    else:
        image = image.convert("RGB")
    image.thumbnail((64, 64), Image.Resampling.LANCZOS)
    values = bytearray()
    for channel in ("R", "G", "B"):
        histogram = image.getchannel(channel).histogram()
        total = sum(histogram)
        values.extend(
            round(sum(histogram[index * 32 : (index + 1) * 32]) * 255 / total)
            for index in range(8)
        )
    return values.hex()


def analyze_photo(
    source: Path, destination: Path
) -> tuple[dict[str, Any], str, str, list[str]]:
    image, metadata = _source_image_and_metadata(source)
    try:
        visual_hash, color_hash = _visual_fingerprints(image)
        region_hashes = _visual_region_fingerprints(image)
        _save_thumbnail(image, destination)
        return metadata, visual_hash, color_hash, region_hashes
    finally:
        image.close()


def create_thumbnail(source: Path, destination: Path, size: tuple[int, int] = (640, 640)) -> None:
    image, _ = _source_image_and_metadata(source)
    try:
        _save_thumbnail(image, destination, size)
    finally:
        image.close()


def is_video_path(path: Path) -> bool:
    return path.suffix.lower() in VIDEO_EXTENSIONS


def analyze_video(
    source: Path,
    thumbnail_destination: Path,
    storyboard_destinations: list[Path],
    fingerprint_destinations: list[Path] | None = None,
) -> dict[str, Any]:
    probe = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "format=duration:format_tags=creation_time,make,model:stream=codec_name,codec_type,width,height:stream_tags=creation_time,make,model",
            "-of",
            "json",
            str(source),
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )
    probe_data = json.loads(probe.stdout)
    streams = probe_data.get("streams", [])
    video_stream = next(
        (stream for stream in streams if stream.get("codec_type") == "video"), None
    )
    if video_stream is None:
        raise ValueError("Video file has no video stream")
    format_data = probe_data.get("format", {})
    tags = {**format_data.get("tags", {}), **video_stream.get("tags", {})}
    duration = _optional_float(format_data.get("duration"))
    capture_time = _video_capture_time(tags.get("creation_time"))
    metadata = {
        "width": video_stream.get("width"),
        "height": video_stream.get("height"),
        "captured_at": capture_time,
        "camera_make": _metadata_text(tags.get("make")),
        "camera_model": _metadata_text(tags.get("model")),
        "lens_model": None,
        "latitude": None,
        "longitude": None,
        "video_duration_seconds": duration,
        "video_codec": _metadata_text(video_stream.get("codec_name")),
        "video_frame_count": len(storyboard_destinations),
    }

    thumbnail_destination.parent.mkdir(parents=True, exist_ok=True)
    sample_destinations = fingerprint_destinations or storyboard_destinations
    frame_times = _storyboard_times(duration, len(sample_destinations))
    if len(sample_destinations) == VIDEO_MATCH_SAMPLE_COUNT:
        for sample_index, preview_index in zip(
            VIDEO_MATCH_PREVIEW_SAMPLE_INDICES,
            range(len(storyboard_destinations)),
            strict=True,
        ):
            if sample_destinations[sample_index] != storyboard_destinations[preview_index]:
                raise ValueError("Fingerprint samples must reuse the visible storyboard frames")
    generated: list[Path] = []
    try:
        preview_sample_indices = (
            set(VIDEO_MATCH_PREVIEW_SAMPLE_INDICES)
            if len(sample_destinations) == VIDEO_MATCH_SAMPLE_COUNT
            else set(range(len(sample_destinations)))
        )
        for sample_index, (frame_time, destination) in enumerate(
            zip(frame_times, sample_destinations, strict=True)
        ):
            destination.parent.mkdir(parents=True, exist_ok=True)
            try:
                subprocess.run(
                    [
                        "ffmpeg",
                        "-nostdin",
                        "-v",
                        "error",
                        "-threads",
                        "1",
                        "-ss",
                        f"{frame_time:.3f}",
                        "-i",
                        str(source),
                        "-map",
                        "0:v:0",
                        "-frames:v",
                        "1",
                        "-vf",
                        "scale=640:640:force_original_aspect_ratio=decrease",
                        "-q:v",
                        "3",
                        "-y",
                        str(destination),
                    ],
                    check=True,
                    capture_output=True,
                    timeout=120,
                )
            except (OSError, subprocess.SubprocessError) as error:
                if sample_index in preview_sample_indices:
                    raise
                _logger.warning(
                    "Could not extract optional video match frame at %.3fs from %s: %s",
                    frame_time,
                    source,
                    error,
                )
                destination.unlink(missing_ok=True)
                continue
            if not destination.is_file() or destination.stat().st_size == 0:
                if sample_index in preview_sample_indices:
                    raise ValueError(
                        f"Could not extract video preview frame at {frame_time:.3f}s"
                    )
                _logger.warning(
                    "Video match frame at %.3fs from %s was empty",
                    frame_time,
                    source,
                )
                destination.unlink(missing_ok=True)
                continue
            generated.append(destination)
        if not generated:
            raise ValueError("No video preview frames could be extracted")
        first_preview = sample_destinations[
            VIDEO_MATCH_PREVIEW_SAMPLE_INDICES[0]
            if len(sample_destinations) == VIDEO_MATCH_SAMPLE_COUNT
            else 0
        ]
        if first_preview != thumbnail_destination:
            first_preview.replace(thumbnail_destination)
        metadata["video_frame_count"] = len(storyboard_destinations)
        return metadata
    except Exception:
        for destination in (*generated, *storyboard_destinations):
            destination.unlink(missing_ok=True)
        thumbnail_destination.unlink(missing_ok=True)
        raise


def _optional_float(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


def _video_capture_time(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).replace(
            tzinfo=None
        )
    except ValueError:
        return None


def _storyboard_times(duration: float | None, count: int) -> list[float]:
    if count <= 0:
        return []
    if duration is None or duration <= 0:
        return [0.0] * count
    if count == VIDEO_MATCH_SAMPLE_COUNT:
        return [duration * fraction for fraction in VIDEO_MATCH_SAMPLE_FRACTIONS]
    return [duration * fraction for fraction in (0.1, 0.5, 0.9)[:count]]


def visual_fingerprint(path: Path) -> str:
    image, _ = _source_image_and_metadata(path)
    try:
        return _visual_fingerprint(image)
    finally:
        image.close()


def _visual_fingerprints(image: Image.Image) -> tuple[str, str]:
    return _visual_fingerprint(image), _visual_color_fingerprint(image)


def visual_fingerprints(path: Path) -> tuple[str, str]:
    image, _ = _source_image_and_metadata(path)
    try:
        return _visual_fingerprints(image)
    finally:
        image.close()


def storyboard_visual_fingerprints(
    frame_paths: list[Path],
) -> list[dict[str, str | bool]]:
    fingerprints = []
    for frame_path in frame_paths:
        if not frame_path.is_file():
            fingerprints.append(
                {"hash": "0000000000000000", "color": "00" * 24, "informative": False}
            )
            continue
        visual_hash, color_hash = visual_fingerprints(frame_path)
        fingerprints.append(
            {
                "hash": visual_hash,
                "color": color_hash,
                "informative": is_informative_video_frame(frame_path),
            }
        )
    return fingerprints


def is_informative_video_frame(path: Path) -> bool:
    with Image.open(path) as image:
        luminance = image.convert("L").resize(
            (64, 64), Image.Resampling.BILINEAR
        )
        return ImageStat.Stat(luminance).stddev[0] >= 10


def visual_analysis_fingerprints(path: Path) -> tuple[str, str, list[str]]:
    image, _ = _source_image_and_metadata(path)
    try:
        visual_hash, color_hash = _visual_fingerprints(image)
        return visual_hash, color_hash, _visual_region_fingerprints(image)
    finally:
        image.close()


def visual_color_fingerprint(path: Path) -> str:
    image, _ = _source_image_and_metadata(path)
    try:
        return _visual_color_fingerprint(image)
    finally:
        image.close()


def visual_color_similarity(first: str, second: str) -> float:
    first_values = bytes.fromhex(first)
    second_values = bytes.fromhex(second)
    if len(first_values) != 24 or len(second_values) != 24:
        raise ValueError("Color fingerprints must contain 24 histogram bins")
    intersection = sum(min(left, right) for left, right in zip(first_values, second_values))
    total = max(sum(first_values), sum(second_values))
    return intersection / total if total else 1.0


def visual_hash_values(value: str) -> tuple[int, ...]:
    return tuple(int(fingerprint, 16) for fingerprint in value.split(":"))


@lru_cache(maxsize=8192)
def _visual_hash_values(value: str) -> tuple[int, ...]:
    return visual_hash_values(value)


def visual_hash_distance_values(
    first_hashes: tuple[int, ...], second_hashes: tuple[int, ...]
) -> int:
    return min(
        (left ^ right).bit_count()
        for left in first_hashes
        for right in second_hashes
    )


def visual_hash_distance(first: str, second: str) -> int:
    return visual_hash_distance_values(
        _visual_hash_values(first), _visual_hash_values(second)
    )


def visual_hash_bands(value: str) -> tuple[tuple[int, int], ...]:
    mask = (1 << _HASH_BAND_BITS) - 1
    return tuple(
        sorted(
            {
                (band, (fingerprint >> (band * _HASH_BAND_BITS)) & mask)
                for variant in value.split(":")
                for fingerprint in (int(variant, 16),)
                for band in range(_HASH_BANDS)
            }
        )
    )


def _regional_hash_bands(
    value: str, band_offset: int
) -> tuple[tuple[int, int], ...]:
    return tuple(
        sorted(
            {
                (
                    band_offset + band,
                    (fingerprint >> shift)
                    & ((1 << min(_REGION_HASH_BAND_BITS, _HASH_SIZE - shift)) - 1),
                )
                for variant in value.split(":")
                for fingerprint in (int(variant, 16),)
                for band, shift in enumerate(
                    range(0, _HASH_SIZE, _REGION_HASH_BAND_BITS)
                )
            }
        )
    )


def visual_region_bands(value: str) -> tuple[tuple[int, int], ...]:
    return _regional_hash_bands(value, _REGION_BUCKET_BAND_OFFSET)


def visual_full_frame_region_bands(
    value: str,
) -> tuple[tuple[int, int], ...]:
    return _regional_hash_bands(value, _FULL_REGION_BUCKET_BAND_OFFSET)


def visual_fingerprint_bands(
    value: str, region_hashes: list[str] | None = None
) -> set[tuple[int, int]]:
    buckets = (
        set(visual_hash_bands(value))
        | set(visual_full_frame_region_bands(value))
    )
    for fingerprint in region_hashes or []:
        buckets.update(visual_region_bands(fingerprint))
    return buckets


def visual_query_bands(
    value: str, region_hashes: list[str] | None = None
) -> set[tuple[int, int]]:
    buckets = set(visual_hash_bands(value)) | set(visual_region_bands(value))
    for fingerprint in region_hashes or []:
        buckets.update(visual_full_frame_region_bands(fingerprint))
    return buckets
