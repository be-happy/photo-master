from pathlib import Path
import random

from PIL import Image, ImageDraw

from app.visual_matching import images_are_geometric_matches


def _textured_image(seed: int = 17) -> Image.Image:
    randomizer = random.Random(seed)
    image = Image.new("RGB", (640, 480), "white")
    draw = ImageDraw.Draw(image)
    for _ in range(220):
        x = randomizer.randrange(8, 632)
        y = randomizer.randrange(8, 472)
        radius = randomizer.randrange(2, 10)
        color = tuple(randomizer.randrange(256) for _ in range(3))
        draw.ellipse((x - radius, y - radius, x + radius, y + radius), fill=color)
    for _ in range(30):
        x1 = randomizer.randrange(640)
        y1 = randomizer.randrange(480)
        x2 = randomizer.randrange(640)
        y2 = randomizer.randrange(480)
        draw.line((x1, y1, x2, y2), fill="black", width=2)
    return image


def test_geometric_matching_accepts_resized_rotated_crop(tmp_path: Path) -> None:
    original = _textured_image()
    original_path = tmp_path / "original.jpg"
    original.save(original_path, quality=95)

    transformed = original.crop((70, 40, 570, 440))
    transformed = transformed.transpose(Image.Transpose.ROTATE_90).resize((280, 350))
    transformed_path = tmp_path / "transformed.webp"
    transformed.save(transformed_path, format="WEBP", quality=75)

    assert images_are_geometric_matches(original_path, transformed_path)


def test_geometric_matching_rejects_different_images_with_one_shared_patch(
    tmp_path: Path,
) -> None:
    first = _textured_image(seed=17)
    second = Image.new("RGB", (640, 480), "#405b72")
    draw = ImageDraw.Draw(second)
    for y in range(0, 480, 32):
        draw.line((0, y, 640, 480 - y), fill="#e4a742", width=4)
    for x in range(0, 640, 48):
        draw.rectangle((x, 24, x + 24, 456), outline="#bb344f", width=3)
    second.paste(first.crop((20, 20, 180, 180)), (420, 280))
    first_path = tmp_path / "first.jpg"
    second_path = tmp_path / "second.jpg"
    first.save(first_path, quality=95)
    second.save(second_path, quality=95)

    assert not images_are_geometric_matches(first_path, second_path)


def test_geometric_matching_rejects_low_detail_images(tmp_path: Path) -> None:
    first_path = tmp_path / "first.jpg"
    second_path = tmp_path / "second.jpg"
    Image.new("RGB", (640, 480), "#555555").save(first_path)
    Image.new("RGB", (640, 480), "#666666").save(second_path)

    assert not images_are_geometric_matches(first_path, second_path)
