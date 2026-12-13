import subprocess
from pathlib import Path


def validate():
    rendered = subprocess.check_output(["kubectl", "kustomize", "infra/k8s"])
    subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-i",
            "ghcr.io/yannh/kubeconform:v0.6.7",
            "-strict",
            "-summary",
            "-kubernetes-version",
            "1.31.0",
        ],
        input=rendered,
        check=True,
    )
    Path("reports").mkdir(exist_ok=True)
    Path("reports/kubernetes.yaml").write_bytes(rendered)


if __name__ == "__main__":
    validate()
