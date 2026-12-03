"""Reject invalid settings before loading a model or creating scientific output."""

from importlib.metadata import version

import pytest

from nonlinear_phonon_calculation import __version__
from nonlinear_phonon_calculation.cli import main


def test_version_is_available_without_model_dependencies(capsys):
    with pytest.raises(SystemExit) as error:
        main(["--version"])
    assert error.value.code == 0
    assert capsys.readouterr().out.strip() == f"npc {__version__}"


def test_installed_package_version_matches_cli():
    assert version("nonlinear-phonon-calculation") == __version__


@pytest.mark.parametrize(
    "setting,value",
    [
        ("--mesh-n", "0"),
        ("--mesh-n", "-1"),
        ("--step", "0"),
        ("--step", "nan"),
        ("--step", "inf"),
        ("--convergence-step", "-0.005"),
        ("--gamma-degeneracy-thz", "nan"),
    ],
)
def test_invalid_harmonic_settings_leave_no_outputs(tmp_path, setting, value):
    output = tmp_path / "not-created"
    with pytest.raises(SystemExit) as error:
        main(
            [
                "stage1",
                "--structure", str(tmp_path / "missing.in"),
                "--checkpoint", str(tmp_path / "missing.pt"),
                "--source-root", str(tmp_path / "missing-source"),
                "--output-dir", str(output),
                setting, value,
            ]
        )
    assert error.value.code == 2
    assert not output.exists()


@pytest.mark.parametrize(
    "options",
    [["--shard-index", "1"], ["--shard-count", "0"], ["--top-channels", "0"]],
)
def test_reference_rejects_invalid_shards_before_data_access(tmp_path, options):
    output = tmp_path / "not-created"
    with pytest.raises(SystemExit) as error:
        main(
            [
                "stage2", "reference",
                "--mode-pairs-json", "missing-pairs.json",
                "--structure", "missing.in",
                "--checkpoint", "missing.pt",
                "--reference-results", "missing-results.json",
                "--output-dir", str(output),
                *options,
            ]
        )
    assert error.value.code == 2
    assert not output.exists()


def test_stage1_defaults_to_mat_pro_without_source_root(monkeypatch, tmp_path):
    from mlff_modepair_workflow import advanced_stage1

    def run(structure, checkpoint, source_root, model_name, output, **kwargs):
        assert source_root is None
        assert model_name == "mat-pro"
        assert (kwargs["mesh_n"], kwargs["step"], kwargs["convergence_step"]) == (6, 0.01, 0.005)
        return (output / "mode_pairs.selected.json",)

    monkeypatch.setattr(advanced_stage1, "run_advanced_stage1", run)
    assert main([
        "stage1", "--structure", str(tmp_path / "input.scf.inp"),
        "--checkpoint", str(tmp_path / "hyff.safetensors"),
        "--output-dir", str(tmp_path / "run"),
    ]) == 0


def test_hyff_rejects_swapped_weights_before_loading(tmp_path):
    from mlff_modepair_workflow.hyff_backend import hyff_identity

    path = tmp_path / "fake.safetensors"
    path.write_bytes(b"not approved weights")
    with pytest.raises(ValueError, match="checkpoint SHA256 mismatch"):
        hyff_identity("mat-pro", path, "cpu")
