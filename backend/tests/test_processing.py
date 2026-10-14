from pathlib import Path

from PIL import Image

from app.processing import SUPPORTED_EXTENSIONS, _gps_coordinate, create_thumbnail, extract_metadata


def test_extract_metadata_reads_dimensions_and_empty_exif(tmp_path: Path) -> None:
    photo = tmp_path / "sample.png"
    Image.new("RGB", (1200, 800), "navy").save(photo)

    metadata = extract_metadata(photo)

    assert metadata["width"] == 1200
    assert metadata["height"] == 800
    assert metadata["captured_at"] is None
    assert metadata["camera_model"] is None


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
