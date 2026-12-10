# Performance

Time to first rows and peak memory, measured with `scripts/bench/startup.py` on a
release build.

| Measure | Meaning |
|---|---|
| First rows | From launch to the first drawn frame that shows the file's rows |
| Peak RSS | The process's resident high-water mark (`VmHWM`), from launch until 2 s after the first rows |
| Warm | The file is already in the page cache |
| Cold | The file is dropped from the page cache first (`posix_fadvise` `DONTNEED`) |

## Results

datui 0.4.0-dev, median of 5 runs (3 for remote files). Terminal 120×30 with
default settings. The terminal does not answer the background color query that
`theme.mode = "auto"` sends, and nothing waits for it.

| File | Cache | First rows | Peak RSS |
|---|---|---:|---:|
| Parquet, 1M rows (13 MiB) | warm | 9 ms | 69 MiB |
| Parquet, 1M rows (13 MiB) | cold | 12 ms | 69 MiB |
| CSV, 1M rows (55 MiB) | warm | 16 ms | 180 MiB |
| CSV, 1M rows (55 MiB) | cold | 17 ms | 179 MiB |
| Parquet, 10M rows (126 MiB) | warm | 9 ms | 69 MiB |
| Parquet, 10M rows (126 MiB) | cold | 10 ms | 69 MiB |
| CSV, 10M rows (559 MiB) | warm | 12 ms | 695 MiB |
| CSV, 10M rows (559 MiB) | cold | 14 ms | 696 MiB |
| Parquet, 30M rows (379 MiB) | warm | 9 ms | 70 MiB |
| Parquet, 30M rows (379 MiB) | cold | 13 ms | 69 MiB |
| CSV, 30M rows (1.66 GiB) | warm | 12 ms | 1.43 GiB |
| CSV, 30M rows (1.66 GiB) | cold | 14 ms | 1.38 GiB |
| [NYC yellow taxis, Jan 2025](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet) (HTTPS, 56 MiB Parquet) | remote | 638 ms | 86 MiB |
| [NOAA GHCN-D 2023 TMAX](https://registry.opendata.aws/noaa-ghcn/) (`s3://noaa-ghcn-pds/parquet/by_year/YEAR=2023/ELEMENT=TMAX/`, 9 files) | remote | 541 ms | 86 MiB |

- Only the rows on screen are read before the first frame, so time to first rows
  does not grow with the file.
- CSV peak RSS grows with the file, because counting rows for the footer reads
  the whole CSV within the 2 s after the first rows. A Parquet file stores its
  row count in its own footer.
- The HTTPS row includes downloading the file and answering the download
  question. The S3 row reads the footers and the first row group in place.
- Remote timings depend on the network and the server.

## Machine

| | |
|---|---|
| CPU | AMD Ryzen 7 9800X3D, 8 cores, 16 threads |
| Memory | 62 GiB |
| Disk | Samsung 990 PRO NVMe, btrfs with zstd compression |
| OS | Arch Linux, kernel 7.2.8 |
| Date | October 5, 2026 |

To repeat these measurements, see [Run benchmarks](../for-developers/benchmarks.md).
