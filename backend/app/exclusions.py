from fnmatch import fnmatchcase
from pathlib import PurePosixPath, PureWindowsPath


def _matches(path: str, pattern: str) -> bool:
    path_parts = PurePosixPath(path).parts
    pattern_parts = PurePosixPath(pattern).parts
    matched_positions = {0}
    for pattern_part in pattern_parts:
        if pattern_part == "**":
            matched_positions = set(range(min(matched_positions), len(path_parts) + 1))
        else:
            matched_positions = {
                index + 1
                for index in matched_positions
                if index < len(path_parts) and fnmatchcase(path_parts[index], pattern_part)
            }
        if not matched_positions:
            return False
    return len(path_parts) in matched_positions


def _matches_directory(path: str, pattern: str) -> bool:
    return _matches(path, pattern) or _matches(f"{path}/__excluded__", pattern)


def normalize_exclusion_patterns(patterns: list[str]) -> list[str]:
    if len(patterns) > 100:
        raise ValueError("Use no more than 100 exclusion patterns")

    normalized: list[str] = []
    for raw_pattern in patterns:
        pattern = raw_pattern.strip().replace("\\", "/")
        if not pattern or pattern.startswith("#"):
            continue
        if len(pattern) > 256:
            raise ValueError("Exclusion patterns must be 256 characters or fewer")
        if (
            pattern.startswith("/")
            or PureWindowsPath(pattern).drive
            or ".." in PurePosixPath(pattern).parts
        ):
            raise ValueError("Exclusion patterns must be relative and cannot contain '..'")
        normalized.append(pattern.rstrip("/"))
    return list(dict.fromkeys(normalized))


def is_excluded(relative_path: str, patterns: list[str], *, is_directory: bool = False) -> bool:
    relative_path = PurePosixPath(relative_path).as_posix()
    path_parts = PurePosixPath(relative_path).parts
    prefixes = [
        PurePosixPath(*path_parts[:index]).as_posix()
        for index in range(1, len(path_parts))
    ]
    if is_directory:
        prefixes.append(relative_path)
    for pattern in patterns:
        if _matches(relative_path, pattern) or (
            is_directory and _matches_directory(relative_path, pattern)
        ):
            return True
        if any(_matches_directory(prefix, pattern) for prefix in prefixes):
            return True
        if "/" not in pattern and any(fnmatchcase(part, pattern) for part in path_parts):
            return True
    return False
