"""The consumer side: `BufferClient` speaks to buffer-api, `BufferDataset` is a MuViT dataset over a buffer.

Local mode (spec v0.5 §5): the dataset pulls crop descriptors from the service and tensorises them itself with the
mia-snippets harness (`mia_harness.tensorize`), so no pixel crosses the service. torch and muvit are optional: with
them the dataset subclasses `muvit.data.MuViTDataset` and returns tensors, without them it returns numpy arrays.

This module and the package's `__init__` are the whole of `mia-buffers` on PyPI (`client/pyproject.toml`), so
they import nothing else of this repository.
"""

from __future__ import annotations

import os
import socket
import subprocess
import warnings
from collections import deque
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

import httpx

try:
    import torch
except ImportError:  # the planner environment has no torch; samples stay numpy
    torch = None

try:
    from mia_harness.tensorize import tensorize

    _harness_import_error: ImportError | None = None
except ImportError as error:  # the harness is in the mia-snippets checkout's environment; local mode needs it
    tensorize = None
    _harness_import_error = error

TENSORIZERS_ENV = "MIA_BUFFERS_TENSORIZERS"


class BufferNotApproved(RuntimeError):
    """buffer-api answered 409: the buffer refuses consumers, and the message says why. `buffer not approved`: the
    round is staged but not approved yet (spec §15); `buffer stopped`: its latest event is `stopped`, see
    its page; `buffer has no approved event`: a registration that never authorized it, re-run `mia-buffers register`
    (spec autonomous-gates §3)."""


class BufferEmpty(RuntimeError):
    """The service has nothing servable for this split yet (HTTP 204)."""


class BufferClient:
    """The §5 calls a consumer may make."""

    def __init__(self, url: str, buffer: str, *, timeout: float = 30.0):
        self.url, self.buffer, self.timeout = url.rstrip("/"), buffer, timeout
        self._pool: tuple[int, httpx.Client] | None = None  # (pid, its connections)

    @property
    def _http(self) -> httpx.Client:
        """This process's connections, opened on first use. A DataLoader worker gets its own: a forked one never
        shares its parent's sockets, and a spawned one is sent the client without any."""
        pid = os.getpid()
        if self._pool is None or self._pool[0] != pid:
            self._pool = (pid, httpx.Client(base_url=self.url, timeout=self.timeout))
        return self._pool[1]

    def __getstate__(self) -> dict:
        return {**self.__dict__, "_pool": None}

    def _get(self, path: str, split: str, **params: Any) -> httpx.Response:
        try:
            response = self._http.get(f"/buffers/{self.buffer}/{path}", params=params)
        except httpx.TransportError as error:
            raise type(error)(f"{error} (buffer-api at {self.url})", request=error.request) from None
        if response.status_code == 204:
            raise BufferEmpty(f"buffer {self.buffer} has nothing servable for split {split}")
        self._approved(response)
        response.raise_for_status()
        return response

    def _approved(self, response: httpx.Response) -> None:
        if response.status_code == 409:
            try:
                reason = str(response.json().get("error") or response.text[:200])
            except ValueError:  # not JSON: a proxy page
                reason = response.text[:200]
            raise BufferNotApproved(f"buffer {self.buffer} refused consumers (409 {reason})")

    def status(self) -> dict:
        return self._get("status", "").json()

    def register(self, split: str, mode: str = "local", name: str | None = None) -> str:
        info = {
            "name": name or f"{socket.gethostname()}:{os.getpid()}",
            "host": socket.gethostname(),
            "pid": os.getpid(),
            "split": split,
            "mode": mode,
        }
        response = self._http.post(f"/buffers/{self.buffer}/consumers", json=info)
        self._approved(response)
        response.raise_for_status()
        return str(response.json()["consumer_id"])

    def next(self, consumer: str, n: int, dims: list[str] | None = None) -> list[dict]:
        """`n` fresh train crops, of records of the dimensionalities `dims` names (all without it)."""
        return list(self._get("next", "train", consumer=consumer, n=n, **_named(dims)).json()["descriptors"])

    def split(
        self, consumer: str, name: str, start: int, n: int, dims: list[str] | None = None
    ) -> tuple[list[dict], int]:
        """A window of a split's frozen list and the list's length; with `dims`, of its rows of those
        dimensionalities."""
        window = {"from": start, "n": n, **_named(dims)}
        out = self._get(f"split/{name}", name, consumer=consumer, **window).json()
        return list(out["descriptors"]), int(out["size"])


def _named(dims: list[str] | None) -> dict[str, str]:
    """The `dims` query of a draw: the named dimensionalities, or no parameter for all of them."""
    return {"dims": ",".join(dims)} if dims else {}


class _Base:
    """Stand-in for muvit.data.MuViTDataset: same properties, same sanity check, no torch."""

    ndim: int
    levels: tuple[int, ...]
    n_channels: int

    def __len__(self) -> int:
        raise NotImplementedError

    def __getitem__(self, idx: int) -> dict:
        raise NotImplementedError

    @property
    def n_levels(self) -> int:
        return len(self.levels)

    def _sanity_check(self) -> None:
        if len(self) == 0:
            raise ValueError("Dataset is empty.")
        sample = self[0]
        img, bbox = sample["img"], sample["bbox"]
        if tuple(bbox.shape) != (self.n_levels, 2, self.ndim):
            raise ValueError(f"Expected bbox shape {(self.n_levels, 2, self.ndim)}, got {tuple(bbox.shape)}")
        if img.ndim != 2 + self.ndim or img.shape[0] != self.n_levels or img.shape[1] != self.n_channels:
            raise ValueError(
                f"Expected img (L={self.n_levels}, C={self.n_channels}) and {self.ndim} more axes, "
                f"got {tuple(img.shape)}"
            )


try:
    from muvit.data import MuViTDataset as Base
except ImportError:
    Base = _Base


def bundled_tensorizers() -> Path | None:
    """The tensorizers that came with the installed harness: a release from PyPI holds them beside its modules,
    a checkout's package does not."""
    try:
        import mia_harness
    except ImportError:
        return None
    home = Path(mia_harness.__file__).parent
    return home if (home / "tensorizers").is_dir() else None


def harness_commit(tensorizers: Path) -> str | None:
    """The harness commit this checkout is at: $MIA_HARNESS_COMMIT, else `git rev-parse HEAD` in `tensorizers`."""
    if commit := os.environ.get("MIA_HARNESS_COMMIT"):
        return commit
    try:
        run = subprocess.run(["git", "-C", str(tensorizers), "rev-parse", "HEAD"], capture_output=True, text=True)
    except OSError:
        return None
    return run.stdout.strip() or None if run.returncode == 0 else None


def collate(batch: list[dict]) -> dict:
    """`DataLoader(..., collate_fn=BufferDataset.collate)`: a buffer mixes datasets whose label layers differ (and
    whose meta keys differ), which torch's default_collate rejects. Stacks every key all samples share; `meta`
    stays a list of per-sample dicts; a label layer some dataset lacks is left out of the batch. Samples of
    different sizes do not stack: a buffer of several dimensionalities is read by one dataset for each."""
    shapes = sorted({tuple(sample["img"].shape) for sample in batch if hasattr(sample.get("img"), "shape")})
    if len(shapes) > 1:
        raise ValueError(
            f"a batch holds crops of sizes {shapes}: the buffer serves several dimensionalities; "
            'open one BufferDataset for each (dims=["3D"]) and batch them apart'
        )
    keys = sorted(set.intersection(*(set(sample) for sample in batch)) - {"meta"})
    out: dict = {key: _stack([sample[key] for sample in batch]) for key in keys}
    out["meta"] = [sample["meta"] for sample in batch]
    return out


def _stack(values: list) -> Any:
    if torch is not None and isinstance(values[0], torch.Tensor):
        return torch.stack(values)
    import numpy

    return numpy.stack(values)


class BufferDataset(Base):
    """Map-style dataset over one buffer and split; train streams fresh crops, val and test replay a frozen list.
    Every sample has the buffer's axes (`ndim` of them); `dims` names the dimensionalities whose records it
    draws, so that its samples have one size and stack."""

    ndim = 2
    collate = staticmethod(collate)  # DataLoader(..., collate_fn=BufferDataset.collate)

    def __init__(
        self,
        url: str,
        buffer: str,
        split: str = "train",
        n_samples: int | None = None,
        mode: Literal["local"] = "local",
        tensorizers: Path | str | None = None,
        prefetch: int = 64,
        timeout: float = 30.0,
        allow_recipe_mismatch: bool = False,
        dims: list[str] | None = None,
    ):
        if tensorize is None:
            raise ImportError(
                f"mia_harness is not importable ({_harness_import_error}); `pip install mia-buffers` installs it, "
                "a checkout runs under the mia-snippets harness environment"
            )
        tensorizers = tensorizers or os.environ.get(TENSORIZERS_ENV)
        released = tensorizers is None  # the tensorizers of the installed harness: a release, not a checkout
        tensorizers = tensorizers or bundled_tensorizers()
        if tensorizers is None:
            raise ValueError(
                f"this harness is a checkout and came without tensorizers: pass `tensorizers` (the mia-snippets "
                f"checkout) or set ${TENSORIZERS_ENV}"
            )
        self.client = BufferClient(url, buffer, timeout=timeout)
        self.split, self.mode, self.prefetch = split, mode, max(1, prefetch)
        self.dims = list(dims) if dims else None
        self.tensorizers = Path(tensorizers)
        self.config = self.client.status()["config"]
        self.ndim = len((self.config.get("tensorizer_params") or {}).get("axes", "yx"))  # the buffer's axes
        self._pinned_mismatch: str | None = None  # this checkout's commit when it differs from the buffer's pin
        if released and not (self.tensorizers / "tensorizers" / self.config["tensorizer"]).is_dir():
            raise RuntimeError(
                f"buffer {buffer} is read with the tensorizer {self.config['tensorizer']}, which the installed "
                "mia-harness does not hold: pip install -U mia-harness"
            )
        pinned = (self.config.get("recipe") or {}).get("harness_commit")
        actual = None if released else harness_commit(self.tensorizers)  # a release has no commit to compare
        if pinned and actual and pinned != actual:
            if not allow_recipe_mismatch:
                raise RuntimeError(
                    f"buffer {buffer} was staged with harness {pinned[:12]}, this checkout is {actual[:12]}; "
                    "pass allow_recipe_mismatch=True to use it anyway"
                )
            warnings.warn(
                f"buffer {buffer} was staged with harness {pinned[:12]}, this checkout is {actual[:12]}",
                RuntimeWarning,
                stacklevel=2,
            )
            self._pinned_mismatch = actual
        self._levels = tuple(int(level) for level in self.config["levels"])
        self._consumer: tuple[int, str] | None = None  # (pid, consumer_id): DataLoader workers register anew
        self._queue: deque[dict] = deque()
        self._page: dict[int, dict] = {}
        self._stored_channels: int | None = None
        self._size = n_samples
        if split != "train":
            self._size = self.client.split(self._consumer_id(), split, 0, 1, self.dims)[1]
        if self._size is None:
            raise ValueError("n_samples is required for the train split (a virtual epoch)")
        super().__init__()
        if not hasattr(Base, "_sanity_check") or Base is _Base:
            self._sanity_check()  # muvit's metaclass runs it on construction; mirror that without muvit

    @property
    def levels(self) -> tuple[int, ...]:
        return self._levels

    @property
    def n_channels(self) -> int:
        policy = self.config["channels"]
        if policy in (1, 3):
            return int(policy)
        if self._stored_channels is None:  # policy "all": the plan made every volume share one count
            self._stored_channels = int(self._tensorize(self._descriptor(0))["img"].shape[1])
        return self._stored_channels

    def _consumer_id(self) -> str:
        pid = os.getpid()
        if self._consumer is None or self._consumer[0] != pid:
            self._consumer = (pid, self.client.register(self.split, self.mode))
            self._queue.clear()
            self._page.clear()
        return self._consumer[1]

    def __len__(self) -> int:
        return int(self._size or 0)

    def _descriptor(self, idx: int) -> dict:
        consumer = self._consumer_id()
        if idx < 0 or idx >= len(self):  # train too: a plain `for` over the dataset ends at `len`, as a sampler does
            raise IndexError(f"{idx} is outside the {self.split} list of {len(self)}")
        try:
            if self.split == "train":
                if not self._queue:
                    self._queue.extend(self.client.next(consumer, self.prefetch, self.dims))
                return self._queue.popleft()
            if idx not in self._page:
                start = idx - idx % self.prefetch
                descriptors, _ = self.client.split(consumer, self.split, start, self.prefetch, self.dims)
                self._page = {start + i: d for i, d in enumerate(descriptors)}
            return self._page[idx]
        except BufferEmpty as error:
            raise RuntimeError(str(error)) from None

    def _tensorize(self, descriptor: dict) -> dict:
        params = {
            **self.config.get("tensorizer_params", {}),
            "channels": descriptor.get("channels"),
            "stats": descriptor.get("normalize"),
        }
        assert tensorize is not None
        return dict(
            tensorize(Path(descriptor["path"]), descriptor, self.tensorizers, self.config["tensorizer"], params)
        )

    def __getitem__(self, idx: int) -> dict:
        sample = self._tensorize(self._descriptor(idx))
        meta = sample.pop("meta", {})
        convert: Callable[[Any], Any] = torch.from_numpy if torch is not None else (lambda array: array)
        out: dict = {key: convert(value) for key, value in sample.items()}
        out["meta"] = _collatable(meta)
        if self._pinned_mismatch:
            out["meta"]["harness_commit"] = self._pinned_mismatch
        return out


def _collatable(value: Any) -> Any:
    """JSON-like meta without None (torch's default_collate rejects NoneType) and without foreign objects."""
    if isinstance(value, dict):
        return {k: _collatable(v) for k, v in value.items() if v is not None and _plain(v)}
    if isinstance(value, list):
        return [_collatable(v) for v in value if v is not None and _plain(v)]
    return value


def _plain(value: Any) -> bool:
    return isinstance(value, str | int | float | bool | list | dict)
