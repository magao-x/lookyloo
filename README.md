# lookyloo

Use `lookyloo` to find observations in observer telemetry and convert the
matching XRIF archives to FITS. Pass the directory containing `rawimages`,
`telem`, and `logs` to `-X`. Repeat `-X` for additional data roots.

## Older archives

Add `--flat` when images are stored by camera and devices share the `telem/`
and `logs/` directories. If the observer files are `/data/telem/observers_*.bintel`,
pass `-X /data`.

For example, to process `camsci1` observations from semester 2024B using a
locally built converter in a sibling MagAOX checkout, run

```sh
lookyloo --flat -X /data -s 2024B -c camsci1 -D ./fits \
    --xrif2fits-cmd ../MagAOX/utils/xrif2fits/xrif2fits
```

| Input | Default | With `--flat` |
| --- | --- | --- |
| Camera images | `rawimages/camsci1/YYYY_MM_DD/*.xrif` | `rawimages/camsci1/*.xrif` |
| Observation spans | `telem/observers/YYYY_MM_DD/*.bintel` | `telem/observers_*.bintel` |
| Device telemetry | `telem/<device>/YYYY_MM_DD/*.bintel` | `telem/<device>_*.bintel` |
| Device logs | `logs/<device>/YYYY_MM_DD/*.binlog` | `logs/<device>_*.binlog` |

The layout applies to every data root in the run. `lookyloo` and
`lookyloo_watch` pass `--flat` to every converter invocation, including
retries. Omit `--xrif2fits-cmd` if the `xrif2fits` on your PATH already
supports `--flat`.

`lookyloo_spans --flat` lists observations from flat observer telemetry.
`lookyloo_bundle --flat` preserves the shared `telem/` and `logs/` directories
and the camera directories under `rawimages/`.
