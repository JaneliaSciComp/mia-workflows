# mia-buffers

Training data from a MIA buffer. A buffer is a weighted pool of microscopy datasets, staged as multi-scale
OME-Zarr pyramids and served crop by crop; `BufferDataset` is a map-style PyTorch dataset over one.

```
pip install mia-buffers
```

```python
from torch.utils.data import DataLoader
from mia_buffers.client import BufferDataset

URL, BUFFER = "<service URL>", "<buffer version ID>"  # both are on the buffer's Serve step
train = BufferDataset(URL, BUFFER, "train", n_samples=4000)
validation = BufferDataset(URL, BUFFER, "val")

loader = DataLoader(train, batch_size=32, num_workers=8, collate_fn=BufferDataset.collate)
batch = next(iter(loader))
batch["img"].shape  # (batch, levels, channels, patch, patch)
batch["bbox"].shape  # (batch, levels, 2, 2), in nanometres
```

## What it needs

- **Python 3.12 or newer**, and PyTorch for tensors (without it the samples are numpy arrays). With
  [MuViT](https://github.com/weigertlab/muvit) installed the dataset is a `muvit.data.MuViTDataset`.
- **The service.** The machine reaches the buffer's service URL.
- **The staged storage.** The service hands out descriptions of crops, never pixels: the training process reads
  the staged pyramids itself, so it runs where the installation's staged storage is mounted under the same path.

## What it gives

- `train` draws weighted crops with replacement; `n_samples` is the length of a virtual epoch.
- `val` and `test` replay a frozen list, the same every epoch, and their length is the list's.
- A sample holds `img`, `bbox`, `pixel_size`, a `label/<name>` for each label layer of its dataset, and `meta`.
  `train.levels` and `train.n_channels` are what the model is built with.
- `collate_fn=BufferDataset.collate` is needed because datasets differ in their label layers: a batch keeps the
  keys every sample has, and `meta` as a list.
- Each DataLoader worker registers itself as a consumer of the buffer.
- A buffer of several dimensionalities gives samples of several sizes, which do not stack. Open one dataset for
  each: `BufferDataset(URL, BUFFER, "train", n_samples=4000, dims=["3D"])`.

The crops are read and turned into tensors by [`mia-harness`](https://pypi.org/project/mia-harness/), which
this package installs. A buffer made with a tensorizer newer than the installed one says so:
`pip install -U mia-harness`.
