
import time
import logging
import traceback
from typing import NamedTuple, Callable, Hashable, Self, Any
from closeable import ICloseable, Closeable
from threading import Thread, Lock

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

class _WorkerThreads:

  """依頼された関数を実行する複数のワーカースレッド機能を提供します。
  """

  def _add_response (self, response:_Response):
    with self.lock:
      self.responses.append(response)
      self.responses.sort(key=lambda response: response.giveup_time)

  def _thread_main (self, request_with_time:_RequestWithTime):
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

  def _thread_setup (
    self, 
    requests:list[Request], 
    giveup_seconds:float, 
    factor_func:Callable[[int], float]):
    cur_seconds = time.time()
    for i, request in enumerate(requests):
      request_with_time = _RequestWithTime(request, cur_seconds + factor_func(i) * giveup_seconds)
      thread = Thread(target=self._thread_main, args=(request_with_time,))
      thread.start()
      self.threads.add(thread)

  def __init__ (
    self, 
    requests:list[Request], 
    giveup_seconds:float, 
    factor_func:Callable[[int], float], 
    catched_errors:_CatchedErrors):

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
    self.threads = set()
    self.responses = []
    self._thread_setup(requests, giveup_seconds, factor_func)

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
        if len(self.responses) == len(self.threads) and all((not r.succeed for r in self.responses)):
          return None, False
      time.sleep(interval)

  def joinable (self) -> bool:

    """本インスタンスの全てのワーカースレッドが即座に join 可能であるかを判定します。

    Returns
    -------
    bool 
      本インスタンスの全てのワーカースレッドが即座に join 可能であるかを表す真偽値です。
    """

    with self.lock:
      return len(self.responses) == len(self.threads)

  def join (self):

    """本インスタンスの全てのワーカースレッドを join します。

    Notes
    -----
    全てのワーカースレッドの join が完了するまで本メソッドは待機します。
    """

    for thread in self.threads:
      thread.join()

class PlanB (ICloseable):

  def _on_close (self):
    self.should_loop = False
    self.thread.join()
    for worker_threads in self.worker_threads_set:
      worker_threads.join()

  def _thread_main (self):
    while self.should_loop:
      with self.lock:
        for worker_threads in list(self.worker_threads_set):
          if worker_threads.joinable():
            worker_threads.join()
            self.worker_threads_set.remove(worker_threads)
      time.sleep(self.cleanup_interval)

  def _thread_setup (self):
    self.thread = Thread(target=self._thread_main)
    self.thread.start()

  def __init__ (self, cleanup_interval:float=1.0):

    """インスタンスの初期化を行います。

    Parameters
    ----------
    cleanup_interval : float
      作成された _WorkerThreads インスタンスの解放を試みる試行間隔です。
      未指定ならば 1.0 秒が設定されます。
    """

    self.cleanup_interval = cleanup_interval
    self.catched_errors = _CatchedErrors()
    self.worker_threads_set = set()
    self.should_loop = True
    self.thread = None
    self.lock = Lock()
    self.closeable = Closeable(self._on_close)
    self._thread_setup()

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

    worker_threads = _WorkerThreads(
      requests,
      giveup_seconds=giveup_seconds,
      factor_func=factor_func,
      catched_errors=self.catched_errors
    )
    self.worker_threads_set.add(worker_threads)
    return worker_threads.result()

  def exceptions (self) -> dict[_RequestAsKey, Exception]:

    """これまでに記録された例外情報を辞書形式で返します。

    Returns
    -------
    dict[_RequestAsKey, list[Exception]]
      これまでに記録された例外の記録です。
    """

    return self.catched_errors.as_dict()
