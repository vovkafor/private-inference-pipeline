from typing import Callable, Optional

from .providers import Failure, Provider
from .store import Claim, Store


def run_one(store: Store, local: Provider, external: Optional[Provider], lease: float,
            job_id: Optional[str] = None,
            checkpoint: Optional[Callable[[str, Claim], None]] = None) -> bool:
    claim = store.claim(lease, job_id)
    if claim is None:
        return False
    if checkpoint is not None:
        checkpoint("after_claim", claim)
    if not store.begin(claim):
        return True
    if checkpoint is not None:
        checkpoint("after_dispatch", claim)
    provider = local if claim.route == "local" else external
    if provider is None:
        store.finish(claim, code="provider_disabled")
        return True
    try:
        answer = provider.infer(claim)
    except Failure as exc:
        store.finish(claim, code=exc.code, retryable=exc.retryable,
                     uncertain=exc.uncertain, retry_after=exc.retry_after)
    else:
        if checkpoint is not None:
            checkpoint("before_commit", claim)
        committed = store.finish(claim, result=answer)
        if committed and checkpoint is not None:
            checkpoint("after_commit", claim)
    return True
