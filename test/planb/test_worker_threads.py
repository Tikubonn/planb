
import time
import pytest
from planb import _CatchedErrors, _WorkerThreads, Request, _RequestAsKey

def test_worker_threads ():
  
  def sample_func (sleep_seconds:int, **kwargs) -> "tuple[int, dict[str, typing.Any]]":
    time.sleep(sleep_seconds)
    return (sleep_seconds, kwargs)

  catched_errors = _CatchedErrors()
  worker_threads = _WorkerThreads(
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
    catched_errors=catched_errors
  )
  assert worker_threads.result() == ((0, {"a": 1, "b": 2, "c": 3}), True)
  worker_threads.join()

def test_worker_threads_error ():

  exception = Exception()

  def sample_error_func ():
    nonlocal exception
    raise exception

  catched_errors = _CatchedErrors()
  worker_threads = _WorkerThreads(
    [
      Request(lambda: 123),
      Request(lambda: 123),
      Request(sample_error_func),
    ],
    giveup_seconds=2,
    factor_func=bool,
    catched_errors=catched_errors
  )
  assert worker_threads.result() == (123, True)
  worker_threads.join()
  assert catched_errors.inner_dict == {
    _RequestAsKey(sample_error_func, (), ()): [exception]
  }

def test_worker_threads_joinable ():
  catched_errors = _CatchedErrors()
  worker_threads = _WorkerThreads(
    [
      Request(time.sleep, (1,)),
      Request(time.sleep, (2,)),
      Request(time.sleep, (3,)),
    ],
    giveup_seconds=2,
    factor_func=bool,
    catched_errors=catched_errors
  )
  assert worker_threads.joinable() == False
  worker_threads.join()
  assert worker_threads.joinable() == True

def test_worker_threads_join ():
  catched_errors = _CatchedErrors()
  worker_threads = _WorkerThreads(
    [
      Request(time.sleep, (3,)),
      Request(time.sleep, (4,)),
      Request(time.sleep, (5,)),
    ],
    giveup_seconds=2,
    factor_func=bool,
    catched_errors=catched_errors
  )
  assert all((t.is_alive() for t in worker_threads.threads))
  worker_threads.join()
  assert all((not t.is_alive() for t in worker_threads.threads))
