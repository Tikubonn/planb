
import time
import pytest
from planb import _CatchedErrors, _WorkerFutures, Request, _RequestAsKey
from concurrent.futures import ThreadPoolExecutor

def test_worker_futures ():
  
  def sample_func (sleep_seconds:int, **kwargs) -> "tuple[int, dict[str, typing.Any]]":
    time.sleep(sleep_seconds)
    return (sleep_seconds, kwargs)

  with ThreadPoolExecutor(max_workers=8) as executor:
    catched_errors = _CatchedErrors()
    worker_futures = _WorkerFutures(
      [
        Request(
          sample_func,
          (6,),
          {"a": 1, "b": 2, "c": 3}
        ),
        Request(
          sample_func,
          (3,),
          {"a": 1, "b": 2, "c": 3}
        ),
        Request(
          sample_func,
          (0,),
          {"a": 1, "b": 2, "c": 3}
        ),
      ],
      giveup_seconds=2,
      factor_func=bool,
      catched_errors=catched_errors,
      executor=executor
    )
    assert worker_futures.result() == ((0, {"a": 1, "b": 2, "c": 3}), True)
