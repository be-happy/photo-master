from datetime import datetime
from pathlib import Path
from typing import Any

from PIL import ExifTags, Image, ImageOps
from pillow_heif import register_heif_opener

register_heif_opener()

SUPPORTED_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".heic"}


def _gps_coordinate(value: Any, reference: str) -> float | None:
    if not value or not reference:
        return None
    degrees, minutes, seconds = (float(part) for part in value)
    coordinate = degrees + minutes / 60 + seconds / 3600
    return -coordinate if reference in {"S", "W"} else coordinate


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
            "camera_make": str(make).strip() if make else None,
            "camera_model": str(model).strip() if model else None,
            "lens_model": str(lens).strip() if lens else None,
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
