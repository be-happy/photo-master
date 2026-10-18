from datetime import datetime
from pathlib import Path
from typing import Any

from PIL import ExifTags, Image, ImageOps
from pillow_heif import register_heif_opener

register_heif_opener()

SUPPORTED_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".heic"}
_HASH_SIZE = 64
_HASH_BANDS = 4
_HASH_BAND_BITS = _HASH_SIZE // _HASH_BANDS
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
    degrees, minutes, seconds = (float(part) for part in value)
    coordinate = degrees + minutes / 60 + seconds / 3600
    return -coordinate if reference in {"S", "W"} else coordinate


def _metadata_text(value: Any) -> str | None:
    if not value:
        return None
    cleaned = str(value).replace("\x00", "").strip()
    return cleaned or None


def extract_metadata(path: Path) -> dict[str, Any]:
    with Image.open(path) as image:
        exif = image.getexif()
        exif_ifd = exif.get_ifd(ExifTags.IFD.Exif) if exif else {}
        gps_ifd = exif.get_ifd(ExifTags.IFD.GPSInfo) if exif else {}
        gps = {ExifTags.GPSTAGS.get(key, key): value for key, value in gps_ifd.items()}

        captured = exif_ifd.get(36867) or exif_ifd.get(36868)
        try:
            captured_at = datetime.strptime(captured, "%Y:%m:%d %H:%M:%S") if captured else None
        except (TypeError, ValueError):
            captured_at = None

        make = exif.get(271)
        model = exif.get(272)
        lens = exif_ifd.get(42036)
        return {
            "captured_at": captured_at,
            "camera_make": _metadata_text(make),
            "camera_model": _metadata_text(model),
            "lens_model": _metadata_text(lens),
            "width": image.width,
            "height": image.height,
            "latitude": _gps_coordinate(gps.get("GPSLatitude"), gps.get("GPSLatitudeRef")),
            "longitude": _gps_coordinate(gps.get("GPSLongitude"), gps.get("GPSLongitudeRef")),
        }


def create_thumbnail(source: Path, destination: Path, size: tuple[int, int] = (640, 640)) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    with Image.open(source) as image:
        image = ImageOps.exif_transpose(image)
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


def visual_fingerprint(path: Path) -> str:
    with Image.open(path) as source:
        image = ImageOps.exif_transpose(source).convert("L")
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


def visual_hash_distance(first: str, second: str) -> int:
    first_hashes = [int(value, 16) for value in first.split(":")]
    second_hashes = [int(value, 16) for value in second.split(":")]
    return min(
        (left ^ right).bit_count()
        for left in first_hashes
        for right in second_hashes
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
