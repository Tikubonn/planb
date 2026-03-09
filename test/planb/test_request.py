
import pytest
from planb import Request, _RequestAsKey

def test_request_as_key ():
  request = Request(
    lambda *args, **kwargs: (args, kwargs),
    args=(1, 2, 3),
    kwargs={"a": 1, "b": 2, "c": 3}
  )
  assert request.as_key() == _RequestAsKey(
    request.func,
    args=request.args,
    kwargs=(("a", 1), ("b", 2), ("c", 3))
  )
