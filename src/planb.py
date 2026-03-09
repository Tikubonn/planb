
import time
import logging
import traceback
from typing import NamedTuple, Callable, Hashable, Self, Any
from closeable import ICloseable, Closeable
from threading import Lock
from concurrent.futures import ThreadPoolExecutor

_LOGGER:logging.Logger = logging.getLogger(__name__)

class Request (NamedTuple):

  """ワーカースレッドに依頼する実行関数の情報がまとめられた名前付きタプルです。

  Notes
  -----
  本インスタンスは CatchedErrors オブジェクトのキーオブジェクトとしても使用されます。

  Attributes
  ----------
  id_ : int
    ある一定期間内での一意性が確保されている識別子です。
  func : Callable[[...], Any]
    実行される関数オブジェクトです。
  args : tuple[Any, ...]
    実行される関数に渡される引数です。
  kwargs : dict[str, Any]
    実行される関数に渡されるキーワード引数です。
  """

  func:Callable[[...], None]
  args:tuple[Any, ...]=()
  kwargs:dict[str, Any]={}

  def as_key (self) -> "planb._RequestAsKey":
    return _RequestAsKey(
      self.func,
      self.args,
      tuple(sorted(((k, v) for k, v in self.kwargs.items())))
    )

class _RequestAsKey (NamedTuple):

  func:Callable[[...], None]
  args:tuple[Any, ...]
  kwargs:tuple[tuple[str, Any], ...]

  def __hash__ (self) -> float:
    return hash((
      self.func if isinstance(self.func, Hashable) else None,
      tuple((a if isinstance(a, Hashable) else None for a in self.args)),
      tuple(((k, v if isinstance(v, Hashable) else None) for k, v in self.kwargs)),
    ))

class _RequestWithTime (NamedTuple):

  request:Request
  giveup_time:float

class _Response (NamedTuple):

  result:Any
  succeed:bool
  giveup_time:float

class _CatchedErrors:

  """ワーカースレッドで送出された例外を記録する機能を提供します。
  """

  def __init__ (self):
    self.inner_dict = {}
    self.lock = Lock()

  def add (self, request:Request, exception:Exception):

    """ワーカースレッドで送出された例外を記録します。

    Parameters
    ----------
    request : Request
      例外の発生源を識別するために利用される Request オブジェクトです。
    exception : Exception
      実際に送出された例外オブジェクトです。
    """

    with self.lock:
      request_as_key = request.as_key()
      self.inner_dict.setdefault(request_as_key, [])
      self.inner_dict[request_as_key].append(exception)

  def as_dict (self) -> dict[_RequestAsKey, list[Exception]]:

    """これまでに記録された例外情報を辞書形式で返します。

    Returns
    -------
    dict[_RequestAsKey, list[Exception]]
      これまでに記録された例外の記録です。
    """

    with self.lock:
      return self.inner_dict.copy()

class _WorkerFutures:

  """依頼された関数を実行する複数のワーカースレッド機能を提供します。
  """

  def _add_response (self, response:_Response):
    with self.lock:
      self.responses.append(response)
      self.responses.sort(key=lambda response: response.giveup_time)

  def _worker_main (self, request_with_time:_RequestWithTime):
    try:
      result = request_with_time.request.func(
        *request_with_time.request.args,
        **request_with_time.request.kwargs
      )
      response = _Response(
        result,
        True,
        request_with_time.giveup_time
      )
      self._add_response(response)

      _LOGGER.debug("Request succeed: {!r} -> {!r}".format(request_with_time, result)) #log

    except Exception as exception:
      response = _Response(
        None,
        False, 
        request_with_time.giveup_time
      )
      self._add_response(response)
      self.catched_errors.add(request_with_time.request, exception)

      traceback.print_exc()
      _LOGGER.debug("Request succeed: {!r} -> {!r}".format(request_with_time, exception)) #log

  def _futures_setup (
    self, 
    requests:list[Request], 
    giveup_seconds:float, 
    factor_func:Callable[[int], float],
    executor:ThreadPoolExecutor):
    cur_seconds = time.time()
    for i, request in enumerate(requests):
      request_with_time = _RequestWithTime(request, cur_seconds + factor_func(i) * giveup_seconds)
      future = executor.submit(self._worker_main, request_with_time)
      self.futures.append(future)

  def __init__ (
    self, 
    requests:list[Request], 
    giveup_seconds:float, 
    factor_func:Callable[[int], float], 
    catched_errors:_CatchedErrors,
    executor:ThreadPoolExecutor):

    """インスタンスの初期化を行います。

    Parameters
    ----------
    requests : list[Request]
      ワーカースレッドで実行させる実行関数の依頼リストです。
      これはリストの先頭に近ければ近いほど優先度が高くなります。
    giveup_seconds : float
    factor_func : Callable[[int], float]
      依頼毎の実行結果の採用秒数を決定する関数です。
      本関数は引数がリスト内の依頼の位置、返り値に giveup_seconds に対する係数が対応します。
    catched_errors : _CatchedErrors
      例外発生時にその記録を行う CatchedErrors オブジェクトです。
    """

    self.catched_errors = catched_errors
    self.lock = Lock()
    self.futures = []
    self.responses = []
    self._futures_setup(requests, giveup_seconds, factor_func, executor)

  def result (self, interval:float=0.001) -> tuple[Any, bool]:

    """ワーカースレッドから最善の結果を取得します。

    Parameters
    ----------
    interval : float
      最善の結果が見つからなかった場合に待機する秒数です。
      未指定ならば 0.001 秒が指定されます。

    Returns
    -------
    tuple[Any, bool]
      左から関数の実行結果・結果自体が存在するかを表す真偽値となります。
    """

    while True:
      with self.lock:
        cur_seconds = time.time()
        for response in self.responses:
          if response.succeed and response.giveup_time <= cur_seconds:
            return response.result, True
        if len(self.responses) == len(self.futures) and all((not r.succeed for r in self.responses)):
          return None, False
      time.sleep(interval)

class PlanB (ICloseable):

  def _on_close (self):
    self.executor.shutdown()

    _LOGGER.debug("Closed object: {!r}".format(self)) #log

  def __init__ (self, max_workers:int|None=None):

    """インスタンスの初期化を行います。

    Parameters
    ----------
    max_workers : int|None
      最大同時実行可能なスレッド数です。
      未指定ならば concurrent.futures.ThreadPoolWorker のデフォルト挙動に従います。
    """

    self.catched_errors = _CatchedErrors()
    self.executor = ThreadPoolExecutor(max_workers)
    self.closeable = Closeable(self._on_close)

  @property
  def closed (self) -> bool:
    return self.closeable.closed

  def close (self):
    self.closeable.close()

  def __enter__ (self) -> Self:
    return self

  def __exit__ (self, exc_type, exc_value, traceback):
    self.close()

  def exec (
    self, 
    requests:list[Request], 
    giveup_seconds:float=3.0, 
    factor_func:Callable[[int], float]=bool) -> tuple[Any, bool]:

    """依頼された関数を並行処理し、その中から最速・最善の結果を採用します。

    Parameters
    ----------
    requests : list[Request]
      ワーカースレッドで実行させる実行関数の依頼リストです。
      これはリストの先頭に近ければ近いほど優先度が高くなります。
    giveup_seconds : float
    factor_func : Callable[[int], float]
      依頼毎の実行結果の採用秒数を決定する関数です。
      本関数は引数がリスト内の依頼の位置、返り値に giveup_seconds に対する係数が対応します。

    Returns
    -------
    tuple[Any, bool]
      左から関数の実行結果・結果自体が存在するかを表す真偽値となります。
    """

    worker_futures = _WorkerFutures(
      requests,
      giveup_seconds=giveup_seconds,
      factor_func=factor_func,
      catched_errors=self.catched_errors,
      executor=self.executor
    )
    return worker_futures.result()

  def exceptions (self) -> dict[_RequestAsKey, Exception]:

    """これまでに記録された例外情報を辞書形式で返します。

    Returns
    -------
    dict[_RequestAsKey, list[Exception]]
      これまでに記録された例外の記録です。
    """

    return self.catched_errors.as_dict()
