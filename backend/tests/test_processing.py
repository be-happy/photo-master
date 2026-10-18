from pathlib import Path

import pytest
from PIL import Image, ImageDraw

from app.processing import (
    SUPPORTED_EXTENSIONS,
    _gps_coordinate,
    create_thumbnail,
    extract_metadata,
    visual_fingerprint,
    visual_hash_bands,
    visual_hash_distance,
)


def _draw_visual_fixture(path: Path) -> None:
    image = Image.new("RGB", (320, 240), "#ddd8c8")
    draw = ImageDraw.Draw(image)
    draw.rectangle((18, 28, 124, 162), fill="#1c5a9a")
    draw.ellipse((153, 17, 283, 147), fill="#d2632d")
    draw.polygon(((31, 211), (175, 145), (221, 223)), fill="#345c35")
    draw.rectangle((235, 172, 301, 225), fill="#633c82")
    image.save(path)


def test_extract_metadata_reads_dimensions_and_empty_exif(tmp_path: Path) -> None:
    photo = tmp_path / "sample.png"
    Image.new("RGB", (1200, 800), "navy").save(photo)

    metadata = extract_metadata(photo)

    assert metadata["width"] == 1200
    assert metadata["height"] == 800
    assert metadata["captured_at"] is None
    assert metadata["camera_model"] is None


def test_extract_metadata_removes_null_bytes_from_camera_fields(tmp_path: Path) -> None:
    photo = tmp_path / "padded-exif.jpg"
    exif = Image.Exif()
    exif[271] = "SAMSUNG\x00\x00"
    exif[272] = "VLUU PL65/ SAMSUNG PL65\x00\x00\x00"
    Image.new("RGB", (64, 48), "navy").save(photo, exif=exif)

    metadata = extract_metadata(photo)

    assert metadata["camera_make"] == "SAMSUNG"
    assert metadata["camera_model"] == "VLUU PL65/ SAMSUNG PL65"
    assert all(
        "\x00" not in metadata[key]
        for key in ("camera_make", "camera_model")
        if metadata[key] is not None
    )


def test_create_thumbnail_resizes_and_writes_jpeg(tmp_path: Path) -> None:
    photo = tmp_path / "sample.png"
    preview = tmp_path / "previews" / "sample.jpg"
    Image.new("RGBA", (1200, 800), (255, 0, 0, 128)).save(photo)

    create_thumbnail(photo, preview)

    with Image.open(preview) as result:
        assert result.format == "JPEG"
        assert result.mode == "RGB"
        assert result.size == (640, 427)


def test_supported_extensions_cover_mvp_formats() -> None:
    assert SUPPORTED_EXTENSIONS == {".jpg", ".jpeg", ".png", ".webp", ".heic"}


def test_gps_coordinate_applies_southern_and_western_signs() -> None:
    assert _gps_coordinate((10, 30, 0), "N") == 10.5
    assert _gps_coordinate((10, 30, 0), "W") == -10.5
    assert _gps_coordinate(None, "N") is None


@pytest.mark.parametrize(
    "transform",
    [
        Image.Transpose.ROTATE_90,
        Image.Transpose.ROTATE_180,
        Image.Transpose.ROTATE_270,
        Image.Transpose.FLIP_LEFT_RIGHT,
        Image.Transpose.FLIP_TOP_BOTTOM,
    ],
)
def test_visual_fingerprint_is_rotation_flip_and_resize_tolerant(
    tmp_path: Path, transform: Image.Transpose
) -> None:
    original = tmp_path / "original.png"
    _draw_visual_fixture(original)
    with Image.open(original) as source:
        transformed = source.transpose(transform)
        transformed.thumbnail((180, 240), Image.Resampling.LANCZOS)
        transformed_path = tmp_path / "transformed.jpg"
        transformed.save(transformed_path, quality=78)

    original_hash = visual_fingerprint(original)
    transformed_hash = visual_fingerprint(transformed_path)

    assert visual_hash_distance(original_hash, transformed_hash) <= 3
    assert len(original_hash.split(":")) == 8
    assert len(visual_hash_bands(original_hash)) <= 32
    assert len({band for band, _ in visual_hash_bands(original_hash)}) == 4
