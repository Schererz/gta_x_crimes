"""Pico de memoria residente do proprio processo."""

import sys
from pathlib import Path

_STATUS_LINUX = Path("/proc/self/status")


def pico_memoria_mb() -> float:
    """Pico desde o inicio do processo, em MiB.

    Linux: VmHWM. `ru_maxrss` nao serve porque sobrevive ao exec e pode trazer o pico
    do processo pai. Windows: peak_wset.
    """
    if sys.platform == "win32":
        import psutil

        return psutil.Process().memory_info().peak_wset / 2**20
    if _STATUS_LINUX.exists():
        for linha in _STATUS_LINUX.read_text(encoding="ascii", errors="replace").splitlines():
            if linha.startswith("VmHWM:"):
                return int(linha.split()[1]) / 1024
        raise RuntimeError("VmHWM ausente em /proc/self/status")
    import resource  # macOS: ru_maxrss em bytes

    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**20
