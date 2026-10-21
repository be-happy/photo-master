from functools import lru_cache
from pathlib import Path

import cv2
import numpy as np
from PIL import Image, ImageOps

from app.processing import _source_image_and_metadata

_MAX_IMAGE_SIZE = (1280, 1280)
_MIN_GOOD_MATCHES = 8
_MIN_INLIER_RATIO = 0.4
_MIN_INLIER_COVERAGE = 0.02
_RATIO_TEST_THRESHOLD = 0.75
_RANSAC_REPROJECTION_THRESHOLD = 4.0
_FEATURE_CACHE_SIZE = 24


def _extract_features(
    image: Image.Image, detector: cv2.SIFT
) -> tuple[tuple[int, int], tuple[cv2.KeyPoint, ...], np.ndarray | None]:
    oriented = ImageOps.exif_transpose(image)
    try:
        grayscale = oriented.convert("L")
        try:
            grayscale.thumbnail(_MAX_IMAGE_SIZE, Image.Resampling.LANCZOS)
            grayscale_pixels = np.asarray(grayscale, dtype=np.uint8)
            height, width = grayscale_pixels.shape
            keypoints, descriptors = detector.detectAndCompute(grayscale_pixels, None)
            return (width, height), keypoints, descriptors
        finally:
            grayscale.close()
    finally:
        if oriented is not image:
            oriented.close()


def _ratio_test_matches(
    matcher: cv2.BFMatcher,
    first: np.ndarray,
    second: np.ndarray,
) -> dict[int, int]:
    matches: dict[int, int] = {}
    for nearest in matcher.knnMatch(first, second, k=2):
        if len(nearest) == 2 and nearest[0].distance < (
            _RATIO_TEST_THRESHOLD * nearest[1].distance
        ):
            matches[nearest[0].queryIdx] = nearest[0].trainIdx
    return matches


def _inlier_coverage(points: np.ndarray, image_size: tuple[int, int]) -> float:
    hull = cv2.convexHull(points.astype(np.float32))
    width, height = image_size
    return cv2.contourArea(hull) / (width * height)


@lru_cache(maxsize=_FEATURE_CACHE_SIZE)
def _cached_file_features(
    path_text: str,
    file_size: int,
    modified_ns: int,
) -> tuple[tuple[int, int], tuple[cv2.KeyPoint, ...], np.ndarray | None]:
    path = Path(path_text)
    image, _ = _source_image_and_metadata(path)
    try:
        features = _extract_features(image, cv2.SIFT_create(nfeatures=2500))
    finally:
        image.close()
    final_stat = path.stat()
    if (final_stat.st_size, final_stat.st_mtime_ns) != (file_size, modified_ns):
        raise OSError(f"Catalog photo changed while verifying visual match: {path}")
    return features


def images_are_geometric_matches(first_path: Path, second_path: Path) -> bool:
    detector = cv2.SIFT_create(nfeatures=2500)
    first_image, _ = _source_image_and_metadata(first_path)
    try:
        first_size, first_keypoints, first_descriptors = _extract_features(
            first_image, detector
        )
    finally:
        first_image.close()
    second_stat = second_path.stat()
    second_size, second_keypoints, second_descriptors = _cached_file_features(
        str(second_path),
        second_stat.st_size,
        second_stat.st_mtime_ns,
    )

    if (
        first_descriptors is None
        or second_descriptors is None
        or len(first_descriptors) < _MIN_GOOD_MATCHES
        or len(second_descriptors) < _MIN_GOOD_MATCHES
    ):
        return False

    matcher = cv2.BFMatcher(cv2.NORM_L2)
    forward = _ratio_test_matches(matcher, first_descriptors, second_descriptors)
    reverse = _ratio_test_matches(matcher, second_descriptors, first_descriptors)
    mutual_matches = [
        (first_index, second_index)
        for first_index, second_index in forward.items()
        if reverse.get(second_index) == first_index
    ]
    if len(mutual_matches) < _MIN_GOOD_MATCHES:
        return False

    first_points = np.float32(
        [first_keypoints[first_index].pt for first_index, _ in mutual_matches]
    )
    second_points = np.float32(
        [second_keypoints[second_index].pt for _, second_index in mutual_matches]
    )
    _, inlier_mask = cv2.findHomography(
        first_points,
        second_points,
        cv2.RANSAC,
        _RANSAC_REPROJECTION_THRESHOLD,
    )
    if inlier_mask is None:
        return False

    inliers = inlier_mask.ravel().astype(bool)
    inlier_count = int(inliers.sum())
    if (
        inlier_count < _MIN_GOOD_MATCHES
        or inlier_count / len(mutual_matches) < _MIN_INLIER_RATIO
    ):
        return False

    return (
        _inlier_coverage(first_points[inliers], first_size)
        >= _MIN_INLIER_COVERAGE
        and _inlier_coverage(second_points[inliers], second_size)
        >= _MIN_INLIER_COVERAGE
    )
