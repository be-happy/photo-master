MAX_ERROR_MESSAGE_LENGTH = 2000
_TRUNCATION_SUFFIX = "... [truncated]"


def truncate_error_message(message: str | None) -> str | None:
    if message is None or len(message) <= MAX_ERROR_MESSAGE_LENGTH:
        return message
    return (
        message[: MAX_ERROR_MESSAGE_LENGTH - len(_TRUNCATION_SUFFIX)]
        + _TRUNCATION_SUFFIX
    )
