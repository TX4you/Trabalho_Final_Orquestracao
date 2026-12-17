"""Clientes de dados (API pública BCB SGS e leitor de amostra OFFLINE)."""

from brasildata.clients.bcb_sgs import (
    BcbSgsAuthError,
    BcbSgsClient,
    BcbSgsError,
    BcbSgsPermanentError,
    BcbSgsTransientError,
    OfflineSampleBundle,
    OfflineSampleError,
    SeriesFetchResult,
    compute_file_sha256,
    load_offline_sample,
)

__all__ = [
    "BcbSgsAuthError",
    "BcbSgsClient",
    "BcbSgsError",
    "BcbSgsPermanentError",
    "BcbSgsTransientError",
    "OfflineSampleBundle",
    "OfflineSampleError",
    "SeriesFetchResult",
    "compute_file_sha256",
    "load_offline_sample",
]

