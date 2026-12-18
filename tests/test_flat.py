"""Offline command tests for flat and dated MagAO-X archives."""

import datetime
import sys
from unittest.mock import Mock

import numpy as np
import pytest

from lookyloo import core
from lookyloo.commands import lookyloo, lookyloo_bundle, lookyloo_spans, lookyloo_watch


@pytest.mark.parametrize("flat", [False, True])
@pytest.mark.parametrize(
    "command", [lookyloo, lookyloo_watch, lookyloo_spans, lookyloo_bundle]
)
def test_layout(tmp_path, monkeypatch, capsys, flat, command):
    """Keep discovery, conversion and bundling in the selected layout."""
    root = tmp_path / "data"
    output = tmp_path / "output"
    inputs = {
        "telem/observers": "observers_20241119025500000000000.bintel",
        "telem/camsci1": "camsci1_20241119025500000000000.bintel",
        "logs/camsci1": "camsci1_20241119025500000000000.binlog",
        "rawimages/camsci1": "camsci1_20241119030000000000000.xrif",
    }
    selected = {}
    for device, name in inputs.items():
        device_dir = root / device
        flat_dir = device_dir if name.endswith(".xrif") else device_dir.parent
        dated_dir = device_dir / "2024_11_19"
        for folder in (flat_dir, dated_dir):
            path = folder / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
        selected[device] = (flat_dir if flat else dated_dir) / name

    # No metadata in an undated per-device subdirectory belongs to either layout.
    (root / "telem/observers/observers_20241119025600000000000.bintel").touch()

    begin = datetime.datetime(2024, 11, 19, 3, tzinfo=datetime.timezone.utc)
    end = begin + datetime.timedelta(seconds=5)
    read_events = Mock(
        return_value=[
            core.ObserverTelem(begin, "test@example.org", "Test", True, "Target"),
            core.ObserverTelem(end, "test@example.org", "Test", False, "Target"),
        ]
    )
    monkeypatch.setattr(core, "parse_logdump_for_observers", read_events)
    launch = Mock(return_value=Mock(returncode=0))
    monkeypatch.setattr(core.subprocess, "Popen", launch)

    argv = ["lookyloo", "-X", str(root)]
    if flat:
        argv.append("--flat")
    if command is not lookyloo_spans:
        argv.extend(["-D", str(output)])
    if command is not lookyloo_watch:
        argv.extend(["-s", "2024B"])
    else:
        argv.extend(["-L", str(tmp_path / "watch-logs")])
        monkeypatch.setattr(command, "get_current_semester", lambda: "2024B")
        # Stop the daemon at the end of its first poll.
        clock = Mock()
        clock.time.side_effect = [0, command.CHECK_INTERVAL_SEC, KeyboardInterrupt]
        monkeypatch.setattr(command, "time", clock)
    monkeypatch.setattr(sys, "argv", argv)

    if command is lookyloo_bundle:
        times = np.array([[[[1, int(begin.timestamp()), 0, 0, 0]]]])
        monkeypatch.setattr(core.fixr, "read_streamwriter_timings", lambda fh: times)
        logdump = Mock(
            return_value=b"file 2024-11-19T02:55:00.000000000Z 2024-11-19T03:00:05.000000000Z 305 3"
        )
        monkeypatch.setattr(core.subprocess, "check_output", logdump)

    if command is lookyloo_watch:
        with pytest.raises(KeyboardInterrupt):
            command.main()
    else:
        command.main()

    read_events.assert_called_once_with(selected["telem/observers"])
    if command is lookyloo_spans:
        assert "Target" in capsys.readouterr().out
    elif command is lookyloo_bundle:
        (bundle,) = output.glob("bundle_*")
        assert {p.relative_to(bundle) for p in bundle.rglob("*") if p.is_file()} == {
            p.relative_to(root) for p in selected.values()
        }
        assert {tuple(call.args[0][-2:]) for call in logdump.call_args_list} == {
            ("-F", str(p)) for p in selected.values() if p.suffix != ".xrif"
        }
    else:
        launch.assert_called_once()
        args = launch.call_args.args[0]
        assert args.count("--flat") == int(flat)
        assert args[args.index("-d") + 1] == str(selected["rawimages/camsci1"].parent)
        assert args[args.index("-t") + 1] == str(root / "telem")
        assert args[args.index("-l") + 1] == str(root / "logs")


def test_flat_retry(monkeypatch):
    """A failed conversion keeps --flat for its single retry without telemetry."""
    launch = Mock(return_value=Mock(returncode=2))
    monkeypatch.setattr(core.subprocess, "Popen", launch)
    core.launch_xrif2fits(["xrif2fits", "--flat"], ["-t", "telem"])
    assert [call.args[0] for call in launch.call_args_list] == [
        ["xrif2fits", "--flat", "-t", "telem"],
        ["xrif2fits", "--flat", "-N"],
    ]


def test_flat_time_filter(tmp_path):
    """Include at most one earlier archive on request and stop at the end time."""
    paths = []
    for hour in ("01", "02", "03", "04", "05"):
        path = tmp_path / f"cam_20241119{hour}0000000000000.xrif"
        path.touch()
        paths.append(path)
    begin = datetime.datetime(2024, 11, 19, 2, 30, tzinfo=datetime.timezone.utc)
    end = begin + datetime.timedelta(hours=2)
    for partial in (False, True):
        files = core.get_matching_paths(
            tmp_path, "cam", "xrif", begin, end, grab_one_before_start=partial, flat=True
        )
        expected = paths[1:4] if partial else paths[2:4]
        assert [f.path for f in files] == expected


def test_flat_observer_roots(tmp_path, monkeypatch):
    """Merge repeated observer records and ignore similarly named devices."""
    roots = [tmp_path / name for name in ("aoc", "mirror", "icc")]
    for root in roots:
        (root / "telem").mkdir(parents=True)
    for root in roots[:2]:
        (root / "telem/observers_20241119025500000000000.bintel").touch()
    (roots[-1] / "telem/observers_other_20241119025500000000000.bintel").touch()
    begin = datetime.datetime(2024, 11, 19, 3, tzinfo=datetime.timezone.utc)
    event = core.ObserverTelem(begin, "test@example.org", "Test", True, "Target")
    read_events = Mock(return_value=[event])
    monkeypatch.setattr(core, "parse_logdump_for_observers", read_events)
    assert core.get_observation_telems(roots, begin, begin, False, flat=True) == [event]
    assert read_events.call_count == 2


def test_flat_requires_observer_files(tmp_path):
    """Other telemetry files cannot stand in for observer records."""
    telem = tmp_path / "telem"
    (telem / "observers").mkdir(parents=True)
    (telem / "observers_other_20241119025500000000000.bintel").touch()
    (telem / "observers/observers_20241119025500000000000.bintel").touch()
    begin = datetime.datetime(2024, 11, 19, 3, tzinfo=datetime.timezone.utc)
    with pytest.raises(RuntimeError, match=r"telem/observers_\*\.bintel"):
        core.get_observation_telems([tmp_path], begin, begin, False, flat=True)
