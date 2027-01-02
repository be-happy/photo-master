import json
from datetime import datetime
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
from exifread.utils import Ratio
from PIL import Image, ImageDraw, ImageOps

from app import processing
from app.processing import (
    SUPPORTED_EXTENSIONS,
    _gps_coordinate,
    analyze_photo,
    create_thumbnail,
    extract_metadata,
    is_informative_video_frame,
    visual_fingerprint,
    visual_full_frame_region_bands,
    visual_analysis_fingerprints,
    visual_color_fingerprint,
    visual_color_similarity,
    visual_hash_bands,
    visual_hash_distance,
    visual_hash_distance_values,
    visual_hash_values,
    visual_region_bands,
    visual_region_fingerprint_bands,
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


def test_analyze_multipage_tiff_uses_first_page_and_preserves_original(
    tmp_path: Path,
) -> None:
    photo = tmp_path / "sample.tiff"
    preview = tmp_path / "previews" / "sample.jpg"
    first_page = Image.new("RGB", (80, 40), "red")
    second_page = Image.new("RGB", (80, 40), "blue")
    first_page.save(photo, save_all=True, append_images=[second_page])
    original_bytes = photo.read_bytes()

    metadata, visual_hash, color_hash, region_hashes = analyze_photo(photo, preview)

    assert metadata["width"] == 80
    assert metadata["height"] == 40
    assert visual_hash
    assert color_hash
    assert region_hashes
    assert photo.read_bytes() == original_bytes
    with Image.open(preview) as result:
        assert result.getpixel((0, 0))[0] > result.getpixel((0, 0))[2]


def test_supported_extensions_cover_mvp_formats() -> None:
    assert SUPPORTED_EXTENSIONS == {
        ".jpg",
        ".jpeg",
        ".png",
        ".webp",
        ".heic",
        ".tif",
        ".tiff",
        ".cr2",
        ".nef",
        ".mov",
        ".mp4",
        ".avi",
        ".mpg",
        ".wmv",
        ".m4v",
    }


def test_analyze_video_extracts_metadata_and_three_representative_frames(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "clip.mov"
    source.write_bytes(b"read-only video bytes")
    frame_paths = [tmp_path / f"frame-{index}.jpg" for index in range(3)]
    calls = []

    def fake_run(arguments, **_kwargs):
        calls.append(arguments)
        if arguments[0] == "ffprobe":
            return SimpleNamespace(
                stdout=json.dumps(
                    {
                        "format": {
                            "duration": "90.5",
                            "tags": {
                                "creation_time": "2024-01-02T03:04:05Z",
                                "make": "Camera Co",
                            },
                        },
                        "streams": [
                            {
                                "codec_type": "video",
                                "codec_name": "h264",
                                "width": 1920,
                                "height": 1080,
                                "tags": {"model": "Model X"},
                            }
                        ],
                    }
                )
            )
        Path(arguments[-1]).write_bytes(b"jpeg frame")
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(processing.subprocess, "run", fake_run)

    metadata = processing.analyze_video(source, frame_paths[0], frame_paths)

    assert metadata == {
        "width": 1920,
        "height": 1080,
        "captured_at": datetime(2024, 1, 2, 3, 4, 5),
        "camera_make": "Camera Co",
        "camera_model": "Model X",
        "lens_model": None,
        "latitude": None,
        "longitude": None,
        "video_duration_seconds": 90.5,
        "video_codec": "h264",
        "video_frame_count": 3,
    }
    assert all(path.read_bytes() == b"jpeg frame" for path in frame_paths)
    assert [call[call.index("-ss") + 1] for call in calls[1:]] == [
        "9.050",
        "45.250",
        "81.450",
    ]
    assert source.read_bytes() == b"read-only video bytes"


def test_analyze_video_extracts_seven_samples_reusing_three_visible_previews(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "clip.mov"
    source.write_bytes(b"read-only video bytes")
    sample_paths = [tmp_path / f"sample-{index}.jpg" for index in range(7)]
    preview_paths = [sample_paths[index] for index in (0, 3, 6)]
    calls = []

    def fake_run(arguments, **_kwargs):
        calls.append(arguments)
        if arguments[0] == "ffprobe":
            return SimpleNamespace(
                stdout=json.dumps(
                    {
                        "format": {"duration": "90"},
                        "streams": [
                            {
                                "codec_type": "video",
                                "codec_name": "h264",
                                "width": 1920,
                                "height": 1080,
                            }
                        ],
                    }
                )
            )
        Path(arguments[-1]).write_bytes(b"jpeg frame")
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(processing.subprocess, "run", fake_run)

    metadata = processing.analyze_video(
        source,
        preview_paths[0],
        preview_paths,
        fingerprint_destinations=sample_paths,
    )

    assert metadata["video_frame_count"] == 3
    assert all(path.is_file() for path in sample_paths)
    assert [call[call.index("-ss") + 1] for call in calls[1:]] == [
        "9.000",
        "21.000",
        "33.000",
        "45.000",
        "57.000",
        "69.000",
        "81.000",
    ]


def test_analyze_video_keeps_optional_sample_failure_out_of_preview_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "clip.mov"
    source.write_bytes(b"video")
    sample_paths = [tmp_path / f"sample-{index}.jpg" for index in range(7)]
    preview_paths = [sample_paths[index] for index in (0, 3, 6)]
    ffmpeg_calls = 0

    def fake_run(arguments, **_kwargs):
        nonlocal ffmpeg_calls
        if arguments[0] == "ffprobe":
            return SimpleNamespace(
                stdout=json.dumps(
                    {
                        "format": {"duration": "90"},
                        "streams": [{"codec_type": "video", "codec_name": "h264"}],
                    }
                )
            )
        ffmpeg_calls += 1
        if ffmpeg_calls == 2:
            raise processing.subprocess.CalledProcessError(1, arguments)
        Image.new("RGB", (64, 64), "black").save(arguments[-1], format="JPEG")
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(processing.subprocess, "run", fake_run)

    processing.analyze_video(
        source,
        preview_paths[0],
        preview_paths,
        fingerprint_destinations=sample_paths,
    )
    fingerprints = processing.storyboard_visual_fingerprints(sample_paths)

    assert not sample_paths[1].exists()
    assert fingerprints[1]["informative"] is False
    assert all(path.is_file() for path in preview_paths)


def test_video_frame_informativeness_rejects_blank_but_keeps_dark_detail(
    tmp_path: Path,
) -> None:
    black_path = tmp_path / "black.jpg"
    near_black_path = tmp_path / "near-black.jpg"
    dark_detail_path = tmp_path / "dark-detail.jpg"
    Image.new("RGB", (64, 64), "black").save(black_path)
    Image.new("RGB", (64, 64), (2, 1, 3)).save(near_black_path)
    dark_detail = Image.new("RGB", (320, 240), "#ddd8c8")
    draw = ImageDraw.Draw(dark_detail)
    draw.rectangle((18, 28, 124, 162), fill="#1c5a9a")
    draw.ellipse((153, 17, 283, 147), fill="#d2632d")
    draw.polygon(((31, 211), (175, 145), (221, 223)), fill="#345c35")
    dark_detail = Image.eval(dark_detail, lambda value: value // 4)
    dark_detail.save(dark_detail_path)

    assert not is_informative_video_frame(black_path)
    assert not is_informative_video_frame(near_black_path)
    assert is_informative_video_frame(dark_detail_path)


def test_analyze_video_removes_partial_storyboard_on_decode_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "broken.mp4"
    source.write_bytes(b"broken video")
    frame_paths = [tmp_path / f"frame-{index}.jpg" for index in range(3)]
    ffmpeg_calls = 0

    def fake_run(arguments, **_kwargs):
        nonlocal ffmpeg_calls
        if arguments[0] == "ffprobe":
            return SimpleNamespace(
                stdout=json.dumps(
                    {
                        "format": {"duration": "12"},
                        "streams": [
                            {
                                "codec_type": "video",
                                "codec_name": "mpeg4",
                                "width": 320,
                                "height": 240,
                            }
                        ],
                    }
                )
            )
        ffmpeg_calls += 1
        if ffmpeg_calls == 2:
            raise RuntimeError("frame decode failed")
        Path(arguments[-1]).write_bytes(b"partial frame")
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(processing.subprocess, "run", fake_run)

    with pytest.raises(RuntimeError, match="frame decode failed"):
        processing.analyze_video(source, frame_paths[0], frame_paths)

    assert all(not path.exists() for path in frame_paths)
    assert source.read_bytes() == b"broken video"


@pytest.mark.parametrize("extension", [".cr2", ".NEF"])
def test_analyze_raw_uses_embedded_jpeg_and_reads_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, extension: str
) -> None:
    raw_path = tmp_path / f"sample{extension}"
    raw_path.write_bytes(b"mock RAW bytes")
    embedded = BytesIO()
    Image.new("RGB", (80, 60), "navy").save(embedded, format="JPEG")

    class FakeRaw:
        sizes = SimpleNamespace(width=4000, height=3000)

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def extract_thumb(self):
            return SimpleNamespace(
                format=processing.rawpy.ThumbFormat.JPEG,
                data=embedded.getvalue(),
            )

        def postprocess(self, **_kwargs):
            raise AssertionError("Embedded preview should avoid RAW rendering")

    tags = {
        "Image Make": SimpleNamespace(values="Canon"),
        "Image Model": SimpleNamespace(values="Canon EOS 60D"),
        "EXIF DateTimeOriginal": SimpleNamespace(values="2011:10:22 12:30:00"),
        "EXIF LensModel": SimpleNamespace(values="EF-S 18-55mm"),
        "GPS GPSLatitude": SimpleNamespace(
            values=[Ratio(45, 1), Ratio(30, 1), Ratio(0, 1)]
        ),
        "GPS GPSLatitudeRef": SimpleNamespace(values="N"),
        "GPS GPSLongitude": SimpleNamespace(
            values=[Ratio(73, 1), Ratio(34, 1), Ratio(0, 1)]
        ),
        "GPS GPSLongitudeRef": SimpleNamespace(values="W"),
    }
    monkeypatch.setattr(processing.rawpy, "imread", lambda _path: FakeRaw())
    monkeypatch.setattr(processing.exifread, "process_file", lambda *_args, **_kwargs: tags)
    preview = tmp_path / "preview.jpg"

    metadata, visual_hash, color_hash, region_hashes = analyze_photo(raw_path, preview)

    assert metadata == {
        "captured_at": datetime(2011, 10, 22, 12, 30),
        "camera_make": "Canon",
        "camera_model": "Canon EOS 60D",
        "lens_model": "EF-S 18-55mm",
        "width": 4000,
        "height": 3000,
        "latitude": 45.5,
        "longitude": -(73 + 34 / 60),
    }
    assert len(visual_hash.split(":")) == 8
    assert len(color_hash) == 48
    assert region_hashes
    with Image.open(preview) as generated:
        assert generated.format == "JPEG"
        assert generated.size == (80, 60)


@pytest.mark.parametrize("extension", [".cr2", ".NEF"])
def test_analyze_raw_falls_back_to_half_size_render(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, extension: str
) -> None:
    raw_path = tmp_path / f"no-thumbnail{extension}"
    raw_path.write_bytes(b"mock RAW bytes")
    render_calls = []

    class FakeRaw:
        sizes = SimpleNamespace(width=4000, height=3000)
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def extract_thumb(self):
            raise processing.rawpy.LibRawNoThumbnailError("no embedded thumbnail")

        def postprocess(self, **kwargs):
            render_calls.append(kwargs)
            return np.full((120, 160, 3), 128, dtype=np.uint8)

    monkeypatch.setattr(processing.rawpy, "imread", lambda _path: FakeRaw())
    monkeypatch.setattr(processing.exifread, "process_file", lambda *_args, **_kwargs: {})
    preview = tmp_path / "rendered.jpg"

    metadata, visual_hash, color_hash, region_hashes = analyze_photo(raw_path, preview)

    assert metadata["camera_make"] is None
    assert metadata["camera_model"] is None
    assert metadata["lens_model"] is None
    assert metadata["captured_at"] is None
    assert render_calls == [
        {"half_size": True, "use_camera_wb": True, "output_bps": 8}
    ]
    assert len(visual_hash.split(":")) == 8
    assert len(color_hash) == 48
    assert region_hashes
    with Image.open(preview) as generated:
        assert generated.size == (160, 120)


def test_gps_coordinate_applies_southern_and_western_signs() -> None:
    assert _gps_coordinate((10, 30, 0), "N") == 10.5
    assert _gps_coordinate((10, 30, 0), "W") == -10.5
    assert _gps_coordinate(None, "N") is None
    assert _gps_coordinate((Ratio(10, 1), Ratio(30, 0), Ratio(0, 1)), "N") is None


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
    assert visual_color_similarity(
        visual_color_fingerprint(original),
        visual_color_fingerprint(transformed_path),
    ) >= 0.95


def test_visual_bucket_bands_preserve_distance_thresholds_without_region_cross_hits() -> None:
    original = "0000000000000000"
    within_regional_threshold = "0000008004002001"
    assert visual_hash_distance(original, within_regional_threshold) == 4
    assert set(visual_region_bands(original)) & set(
        visual_region_bands(within_regional_threshold)
    )
    assert set(visual_full_frame_region_bands(original)) & set(
        visual_full_frame_region_bands(within_regional_threshold)
    )
    assert not (
        set(visual_region_bands(original))
        & set(visual_full_frame_region_bands(within_regional_threshold))
    )

    over_threshold = "0010008004002001"
    assert visual_hash_distance(original, over_threshold) == 5
    assert not set(visual_region_bands(original)) & set(
        visual_region_bands(over_threshold)
    )


def test_visual_region_buckets_preserve_distinct_support_identity() -> None:
    regions = [
        "0000000000000000",
        "0000000000000001",
        "0000000000000000",
    ]

    buckets = visual_region_fingerprint_bands(regions)

    assert {region_index for region_index, _, _ in buckets} == {0, 1}
    assert len(buckets) == 10


def test_visual_hash_distance_values_matches_string_distance() -> None:
    first = ":".join(
        [
            "0000000000000000",
            "1111111111111111",
            "2222222222222222",
            "3333333333333333",
            "4444444444444444",
            "5555555555555555",
            "6666666666666666",
            "7777777777777777",
        ]
    )
    second = ":".join(
        [
            "0000000000000001",
            "1111111111111110",
            "2222222222222220",
            "3333333333333330",
            "4444444444444440",
            "5555555555555550",
            "6666666666666660",
            "7777777777777770",
        ]
    )

    assert visual_hash_distance_values(
        visual_hash_values(first), visual_hash_values(second)
    ) == visual_hash_distance(first, second)
    assert visual_hash_distance_values(
        visual_hash_values(first), visual_hash_values("0000000000000000")
    ) == visual_hash_distance(first, "0000000000000000")


def test_color_fingerprint_rejects_color_dissimilar_structural_lookalikes(
    tmp_path: Path,
) -> None:
    original = tmp_path / "original.png"
    recolored = tmp_path / "recolored.png"
    _draw_visual_fixture(original)
    with Image.open(original) as image:
        ImageOps.colorize(
            image.convert("L"),
            black="#4f0000",
            white="#00ffff",
        ).save(recolored)

    assert visual_hash_distance(
        visual_fingerprint(original), visual_fingerprint(recolored)
    ) <= 3
    assert visual_color_similarity(
        visual_color_fingerprint(original),
        visual_color_fingerprint(recolored),
    ) < 0.65


@pytest.mark.parametrize(
    ("width_fraction", "height_fraction"),
    [(0.55, 0.55), (0.75, 0.75), (0.70, 0.90)],
)
def test_visual_region_fingerprints_find_cropped_resized_rotated_copy(
    tmp_path: Path, width_fraction: float, height_fraction: float
) -> None:
    original = tmp_path / "original.png"
    _draw_visual_fixture(original)
    with Image.open(original) as source:
        crop_width = round(source.width * width_fraction)
        crop_height = round(source.height * height_fraction)
        left = (source.width - crop_width) // 2
        top = (source.height - crop_height) // 2
        crop = source.crop((left, top, left + crop_width, top + crop_height))
        crop = crop.transpose(Image.Transpose.ROTATE_90)
        crop.thumbnail((120, 180), Image.Resampling.LANCZOS)
        converted = tmp_path / f"crop-{width_fraction}-{height_fraction}.webp"
        crop.save(converted, format="WEBP", quality=72)

    original_regions = set(visual_analysis_fingerprints(original)[2])
    copy_hash = visual_fingerprint(converted)
    regional_distance = min(
        visual_hash_distance(copy_hash, region_hash)
        for region_hash in original_regions
    )

    assert regional_distance <= 6
