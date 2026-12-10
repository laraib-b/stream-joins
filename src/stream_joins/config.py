"""Configuration knobs for MESHJOIN / R-MESHJOIN."""

from __future__ import annotations

from dataclasses import dataclass
import os


@dataclass(frozen=True)
class JoinConfig:
    """Algorithm parameters.

    MESHJOIN uses stream chunk size ``w`` and disk pages per read ``b``.
    R-MESHJOIN adds ``l`` logical partitions of the disk buffer so that
    disk-buffer size can be tuned independently of |R|.
    """

    w: int = 50
    b: int = 5
    l: int = 1
    page_size: int = 100
    stream_buffer_limit: int = 1000

    def __post_init__(self) -> None:
        if self.w <= 0 or self.b <= 0 or self.l <= 0 or self.page_size <= 0:
            raise ValueError("w, b, l, and page_size must be > 0")
        if self.b % self.l != 0:
            raise ValueError("b must be divisible by l (logical partitions)")

    @property
    def b_p(self) -> int:
        """Pages per logical disk-buffer partition."""
        return self.b // self.l

    @classmethod
    def from_env(cls) -> "JoinConfig":
        return cls(
            w=int(os.getenv("JOIN_W", "50")),
            b=int(os.getenv("JOIN_B", "5")),
            l=int(os.getenv("JOIN_L", "1")),
            page_size=int(os.getenv("JOIN_PAGE_SIZE", "100")),
            stream_buffer_limit=int(os.getenv("JOIN_STREAM_BUFFER_LIMIT", "1000")),
        )
