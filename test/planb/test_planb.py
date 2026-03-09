
import time
import pytest
from planb import PlanB, Request, _RequestAsKey

def test_planb_exec ():

  def sample_func (sleep_seconds:int, **kwargs) -> "tuple[int, dict[str, typing.Any]]":
    time.sleep(sleep_seconds)
    return (sleep_seconds, kwargs)

  planb = PlanB()
  try:
    exec_result = planb.exec(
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
      giveup_seconds=2
    )
    assert exec_result == ((0, {"a": 1, "b": 2, "c": 3}), True)
  finally:
    planb.close()

def test_planb_exec_error ():

  exception = Exception()

  def sample_error_func ():
    nonlocal exception
    raise exception

  planb = PlanB()
  try:
    exec_result = planb.exec([
      Request(lambda: 123),
      Request(lambda: 123),
      Request(sample_error_func),
    ])
    assert exec_result == (123, True)
  finally:
    planb.close()
  assert planb.exceptions() == {
    _RequestAsKey(sample_error_func, (), ()): [exception]
  }
